// Package indexha keeps a pair of history store MySQL servers as one
// writable server and one replica of it, and changes which is which when
// the writable one is lost (#3888).
//
// Everything here is SQL over a connection: this package starts, stops and
// installs no server. What runs the two servers (a container runtime,
// Kubernetes) also restarts them, which a copy of one server onto the other
// (MySQL's CLONE) relies on.
//
// The pair's own record is one row, dbtrail_ha.role, which replicates like
// any other: a generation number and the server_uuid of the writable
// server. A server is the writable one when its own copy of that row names
// it. After a change, the server that takes over raises the generation, so
// that of two servers that both name themselves, the higher generation is
// the one to keep, and the other is copied over from it.
//
// Clients reach the pair through one address that only leads to the
// writable server (in the Helm chart, a Service whose readiness check asks
// the same row). The keeper reaches each server at an address of its own.
package indexha

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
)

const (
	// DefaultFailoverAfter is how long the writable server must be out of
	// reach, of the keeper and of its replica both, before the replica takes
	// its place.
	DefaultFailoverAfter = 20 * time.Second
	// DefaultInterval is the pause between two looks at the pair.
	DefaultInterval = 2 * time.Second

	probeTimeout = 3 * time.Second
	// keeperLock is held on a server, by the session that changes it, for
	// as long as the change takes: two keepers never change one server at
	// once, and a copy in progress is not interrupted by the other keeper.
	keeperLock = "dbtrail_ha_keeper"
	// replicaNetTimeout: a replica that hears nothing from its source for
	// this long (a heartbeat comes every two seconds) drops the connection
	// and reports it, which is the replica's own word that the source is
	// gone. MySQL's default is a minute.
	replicaNetTimeout = 10
)

// Config is what a Keeper needs.
type Config struct {
	// DSN is the history store's DSN: its user, password and connection
	// parameters are used for both servers, for replication and for copies.
	DSN string
	// Servers are the two servers' own addresses (host:port).
	Servers []string
	// FailoverAfter and Interval default to the constants above.
	FailoverAfter time.Duration
	Interval      time.Duration
	Logger        *slog.Logger
}

// Keeper watches the pair. Make one with New and call Run.
type Keeper struct {
	cfg      Config
	user     string
	password string
	dbs      [2]*sql.DB
	dsns     [2]string
	log      *slog.Logger

	mem memory

	mu        sync.Mutex
	current   string // "<uuid>/<generation>" of the writable server last seen
	watchers  []*watcher
	lastState string
}

// New checks the settings and opens (without connecting) a pool per server.
func New(cfg Config) (*Keeper, error) {
	if len(cfg.Servers) != 2 {
		return nil, fmt.Errorf("the history store pair needs exactly two addresses, got %d", len(cfg.Servers))
	}
	base, err := mysql.ParseDSN(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("invalid history store DSN: %w", err)
	}
	if cfg.FailoverAfter <= 0 {
		cfg.FailoverAfter = DefaultFailoverAfter
	}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}
	k := &Keeper{cfg: cfg, user: base.User, password: base.Passwd, log: cfg.Logger}
	if k.log == nil {
		k.log = slog.Default()
	}
	seen := map[string]bool{}
	for i, addr := range cfg.Servers {
		addr = strings.TrimSpace(addr)
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("history store address %q: want host:port", addr)
		}
		if seen[addr] {
			return nil, fmt.Errorf("history store address %q is named twice", addr)
		}
		seen[addr] = true
		c := base.Clone()
		c.Net, c.Addr, c.DBName = "tcp", addr, ""
		c.Timeout = probeTimeout
		k.dsns[i] = c.FormatDSN()
		db, err := config.Open(k.dsns[i])
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(4)
		db.SetMaxIdleConns(1)
		db.SetConnMaxLifetime(time.Minute)
		k.dbs[i] = db
		k.cfg.Servers[i] = addr
	}
	return k, nil
}

// Close closes the pools.
func (k *Keeper) Close() {
	for _, db := range k.dbs {
		if db != nil {
			db.Close()
		}
	}
}

// TakeoverAfter is the delay in use.
func (k *Keeper) TakeoverAfter() time.Duration { return k.cfg.FailoverAfter }

// Watch returns a channel that is closed when the writable server is no
// longer the one it is now (or, when none is known yet, the first one
// seen). A process that holds connections, locks and state made against
// that server should then stop and start again.
func (k *Keeper) Watch() <-chan struct{} {
	k.mu.Lock()
	defer k.mu.Unlock()
	w := &watcher{base: k.current, ch: make(chan struct{})}
	k.watchers = append(k.watchers, w)
	return w.ch
}

type watcher struct {
	base   string // "<uuid>/<generation>"
	ch     chan struct{}
	closed bool
}

// Run looks at the pair every Interval, and acts, until ctx ends.
func (k *Keeper) Run(ctx context.Context) {
	t := time.NewTicker(k.cfg.Interval)
	defer t.Stop()
	for {
		k.Once(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Once is one look and, at most, one change.
func (k *Keeper) Once(ctx context.Context) {
	var st [2]serverState
	var wg sync.WaitGroup
	for i := range st {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st[i] = k.observe(ctx, i)
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return
	}
	k.noteWritable(st)
	act := decide(st, &k.mem, time.Now(), k.cfg.FailoverAfter)
	k.logState(st, act)
	if act.kind == actNone || act.kind == actRefuse {
		return
	}
	if err := k.apply(ctx, act, st); err != nil && ctx.Err() == nil {
		k.log.Error("history store pair: the change did not complete; it is tried again", "change", act.kind.String(), "server", k.cfg.Servers[act.target], "error", k.scrub(err))
	}
}

// noteWritable remembers which server is the writable one and tells the
// watchers when it is another than the one they started with.
func (k *Keeper) noteWritable(st [2]serverState) {
	var id string
	n := 0
	for _, s := range st {
		if s.Reachable && s.claims() && !s.ReadOnly {
			id = fmt.Sprintf("%s/%d", s.UUID, s.Generation)
			n++
		}
	}
	if n != 1 {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.current != "" && k.current != id {
		k.log.Warn("history store pair: the writable server changed", "was", k.current, "now", id)
	}
	k.current = id
	for _, w := range k.watchers {
		switch {
		case w.base == "":
			w.base = id
		case w.base != id && !w.closed:
			w.closed = true
			close(w.ch)
		}
	}
}

func (k *Keeper) logState(st [2]serverState, act action) {
	line := fmt.Sprintf("%s | %s | %s %s", st[0].summary(), st[1].summary(), act.kind, act.why)
	k.mu.Lock()
	same := line == k.lastState
	k.lastState = line
	k.mu.Unlock()
	if same {
		return
	}
	lvl := slog.LevelInfo
	if act.kind == actRefuse {
		lvl = slog.LevelError
	}
	k.log.Log(context.Background(), lvl, "history store pair", k.cfg.Servers[0], st[0].summary(), k.cfg.Servers[1], st[1].summary(), "change", act.kind.String(), "why", act.why)
}

// scrub keeps the password out of an error's text.
func (k *Keeper) scrub(err error) string {
	s := config.ScrubDSNError(err, k.cfg.DSN, k.dsns[0], k.dsns[1])
	if k.password != "" {
		s = strings.ReplaceAll(s, k.password, "***")
	}
	return s
}

// serverState is what one look at one server found.
type serverState struct {
	Addr      string // the address the keeper was given for it
	Reachable bool
	Err       string
	UUID      string
	ReadOnly  bool // super_read_only
	Executed  string

	HasRole     bool
	Generation  uint64
	RolePrimary string
	// HasData: the server holds tables of someone's, outside MySQL's own
	// schemas and the pair's.
	HasData bool

	// Replication, as this server's replica side reports it.
	SourceHost  string
	SourcePort  int
	IOState     string // ON, CONNECTING, OFF, or "" when it replicates from nothing
	ApplierOn   bool
	NeedsReseed bool // an error that only a fresh copy of the source fixes
	// NetTimeout is replica_net_timeout, which a restart of the server
	// puts back to MySQL's minute.
	NetTimeout int
	ReplError  string
}

// claims: this server's own record says it is the writable one.
func (s serverState) claims() bool { return s.HasRole && s.RolePrimary == s.UUID }

func (s serverState) summary() string {
	if !s.Reachable {
		return "out of reach"
	}
	var b strings.Builder
	switch {
	case s.claims():
		fmt.Fprintf(&b, "writable server, generation %d", s.Generation)
	case s.HasRole:
		fmt.Fprintf(&b, "replica, generation %d", s.Generation)
	default:
		b.WriteString("not in a pair yet")
	}
	if s.ReadOnly {
		b.WriteString(", read-only")
	}
	if s.SourceHost != "" {
		fmt.Fprintf(&b, ", replicates from %s (connection %s", s.SourceHost, s.IOState)
		if !s.ApplierOn {
			b.WriteString(", not applying")
		}
		b.WriteString(")")
	}
	if s.ReplError != "" {
		fmt.Fprintf(&b, ", replication error: %s", s.ReplError)
	}
	return b.String()
}

func (k *Keeper) observe(ctx context.Context, i int) serverState {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	db := k.dbs[i]
	s := serverState{Addr: k.cfg.Servers[i]}
	fail := func(err error) serverState {
		return serverState{Addr: k.cfg.Servers[i], Err: k.scrub(err)}
	}
	var ro int
	if err := db.QueryRowContext(ctx, "SELECT @@server_uuid, @@global.super_read_only, @@global.gtid_executed, @@global.replica_net_timeout").Scan(&s.UUID, &ro, &s.Executed, &s.NetTimeout); err != nil {
		return fail(err)
	}
	s.ReadOnly = ro != 0
	err := db.QueryRowContext(ctx, "SELECT generation, primary_uuid FROM dbtrail_ha.role WHERE id = 1").Scan(&s.Generation, &s.RolePrimary)
	switch {
	case err == nil:
		s.HasRole = true
	case errors.Is(err, sql.ErrNoRows) || isMySQLErr(err, 1146, 1049):
	default:
		return fail(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.tables
		WHERE table_schema NOT IN ('mysql','sys','performance_schema','information_schema','dbtrail_ha'))`).Scan(&s.HasData); err != nil {
		return fail(err)
	}
	var ioErrno int
	var ioErr string
	err = db.QueryRowContext(ctx, `SELECT c.host, c.port, s.service_state, s.last_error_number, s.last_error_message
		FROM performance_schema.replication_connection_configuration c
		JOIN performance_schema.replication_connection_status s USING (channel_name)
		WHERE c.channel_name = ''`).Scan(&s.SourceHost, &s.SourcePort, &s.IOState, &ioErrno, &ioErr)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return fail(err)
	default:
		var applier string
		var applyErrno int
		var applyErr string
		if err := db.QueryRowContext(ctx, `SELECT a.service_state,
				COALESCE((SELECT MAX(last_error_number) FROM performance_schema.replication_applier_status_by_worker WHERE channel_name = ''), 0),
				COALESCE((SELECT MAX(last_error_message) FROM performance_schema.replication_applier_status_by_worker WHERE channel_name = '' AND last_error_number <> 0), '')
			FROM performance_schema.replication_applier_status a WHERE a.channel_name = ''`).Scan(&applier, &applyErrno, &applyErr); err != nil {
			return fail(err)
		}
		s.ApplierOn = applier == "ON"
		// 13114 (1236 before MySQL 8.0): the source no longer has the
		// changes this replica needs. An applier error: the two servers'
		// data differ. Neither heals by waiting.
		if ioErrno == 13114 || ioErrno == 1236 || (!s.ApplierOn && applyErrno != 0) {
			s.NeedsReseed = true
		}
		switch {
		case applyErrno != 0 && !s.ApplierOn:
			s.ReplError = applyErr
		case ioErrno != 0 && s.IOState != "ON":
			s.ReplError = ioErr
		}
	}
	s.Reachable = true
	return s
}

func isMySQLErr(err error, numbers ...uint16) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	for _, n := range numbers {
		if me.Number == n {
			return true
		}
	}
	return false
}

type actionKind int

const (
	actNone actionKind = iota
	// actRefuse: the pair is in a state the keeper will not touch.
	actRefuse
	// actBootstrap: neither server is in a pair; target becomes the
	// writable one, generation 1.
	actBootstrap
	// actOpen: target is the writable server and is read-only (it was
	// started again); writes are let in.
	actOpen
	// actAttach: target becomes (or goes back to being) the replica of
	// the other server: by replication when its data is a part of the
	// other's, by a full copy when it is not.
	actAttach
	// actPromote: target, the replica, becomes the writable server.
	actPromote
)

func (a actionKind) String() string {
	return [...]string{"none", "refuse", "start the pair", "open for writes", "make it the replica", "make it the writable server"}[a]
}

type action struct {
	kind   actionKind
	target int
	why    string
}

// memory is what decide keeps between looks.
type memory struct {
	// primaryDownSince: when the writable server was first out of reach
	// while its replica was not. Zero when that is not the case.
	primaryDownSince time.Time
}

// decide is the whole policy: what to do about what was seen. One change at
// a time; the next look decides the next one.
func decide(st [2]serverState, mem *memory, now time.Time, failoverAfter time.Duration) action {
	a, b := st[0], st[1]
	if !(a.Reachable != b.Reachable && replicaOf(st)) {
		mem.primaryDownSince = time.Time{}
	}
	switch {
	case !a.Reachable && !b.Reachable:
		return action{kind: actNone, why: "neither server answers"}
	case a.Reachable && b.Reachable:
		return decideBoth(st)
	}
	x := 0
	if b.Reachable {
		x = 1
	}
	s := st[x]
	switch {
	case s.claims():
		if s.ReadOnly {
			return action{kind: actOpen, target: x, why: "it is the writable server and was started again"}
		}
		return action{kind: actNone, why: "the replica is out of reach"}
	case s.HasRole:
		if mem.primaryDownSince.IsZero() {
			mem.primaryDownSince = now
		}
		if s.IOState == "ON" {
			// The keeper cannot reach the writable server and its replica
			// still hears it (it gives up after ten silent seconds): no
			// change on the keeper's word alone.
			return action{kind: actNone, why: "the writable server does not answer here, and its replica still hears it"}
		}
		if down := now.Sub(mem.primaryDownSince); down < failoverAfter {
			return action{kind: actNone, why: fmt.Sprintf("the writable server is out of reach for %s; the replica takes its place at %s", down.Round(time.Second), failoverAfter)}
		}
		return action{kind: actPromote, target: x, why: fmt.Sprintf("the writable server has been out of reach for %s", failoverAfter)}
	case s.HasData:
		// The history that was there before the pair: it does not wait for
		// a second server that may be long in coming.
		return action{kind: actBootstrap, target: x, why: "it holds the data, and the other server is not in reach"}
	default:
		// An empty server alone could be the new one of the two, up before
		// the one that holds the history.
		return action{kind: actNone, why: "an empty server does not start a pair alone"}
	}
}

// replicaOf reports whether the one reachable server is a replica (its
// record names the other server).
func replicaOf(st [2]serverState) bool {
	for _, s := range st {
		if s.Reachable {
			return s.HasRole && !s.claims()
		}
	}
	return false
}

func decideBoth(st [2]serverState) action {
	a, b := st[0], st[1]
	switch {
	case !a.HasRole && !b.HasRole:
		switch {
		case a.HasData && b.HasData:
			return action{kind: actRefuse, why: "both servers hold data and neither is in a pair: which one to keep is not the keeper's to choose. Empty the one to be the replica (a new volume), and it is copied from the other"}
		case b.HasData:
			return action{kind: actBootstrap, target: 1, why: "it holds the data"}
		}
		return action{kind: actBootstrap, target: 0, why: "neither server is in a pair"}
	case a.claims() && b.claims():
		// The one that took over later is kept. The other is made
		// read-only and then follows it: by replication if it wrote
		// nothing of its own meanwhile, by a full copy if it did.
		switch {
		case a.Generation > b.Generation:
			return action{kind: actAttach, target: 1, why: "both servers were writable; the other one took over later"}
		case b.Generation > a.Generation:
			return action{kind: actAttach, target: 0, why: "both servers were writable; the other one took over later"}
		}
		return action{kind: actRefuse, why: "both servers say they are the writable one, with the same generation: which one to keep is not the keeper's to choose"}
	case a.claims() || b.claims():
		p, r := 0, 1
		if b.claims() {
			p, r = 1, 0
		}
		if st[p].ReadOnly {
			return action{kind: actOpen, target: p, why: "it is the writable server and was started again"}
		}
		if !st[r].HasRole && st[r].HasData {
			return action{kind: actRefuse, why: "the other server holds data that was never this pair's; it is not copied over. Empty it (a new volume) to make it the replica"}
		}
		if replicating(st[r], st[p]) && st[r].ReadOnly {
			return action{kind: actNone, why: "in step"}
		}
		return action{kind: actAttach, target: r, why: "it does not follow the writable server"}
	}
	// Neither names itself. One survivor of a pair whose writable server
	// came back empty (a new volume) takes over.
	for i := range st {
		o := st[1-i]
		if st[i].HasRole && !o.HasRole && !o.HasData {
			return action{kind: actPromote, target: i, why: "the writable server came back empty"}
		}
	}
	return action{kind: actRefuse, why: "neither server is the writable one of this pair"}
}

// replicating: r follows p and nothing is wrong with it. A connection that
// is being made again counts: the replica retries by itself.
func replicating(r, p serverState) bool {
	return r.NetTimeout == replicaNetTimeout && r.SourceHost != "" && net.JoinHostPort(r.SourceHost, strconv.Itoa(r.SourcePort)) == p.Addr && r.ApplierOn && !r.NeedsReseed && (r.IOState == "ON" || r.IOState == "CONNECTING")
}
