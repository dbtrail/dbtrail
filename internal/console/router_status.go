package console

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"time"
)

// The numbers a port that runs as a process of its own shows about itself
// (#2084). Inside the daemon the Connect page shows who answered; a router
// has no page, so it answers SHOW ROUTER STATUS on its own port and exports
// the copy's snapshot time for whoever alerts on it.

// RouterStatus is what SHOW ROUTER STATUS answers on a connection to
// serverID: the copy's snapshot and its age, who answered this server's
// statements since this process started, and the pool of workers. Name and
// value pairs, in the order to show them. sql is the connection's SQL on the
// copy.
func (s *Server) RouterStatus(ctx context.Context, serverID string, sql *SQLOnCopy) [][2]string {
	out := [][2]string{{"server", serverID}}
	// Which account the port forwards with, or why it forwards nothing
	// (#3054): the rows the PostgreSQL port's status has under these names.
	out = append(out, s.forwardingRows(serverID)...)
	// The copy is an asynchronous replica here: its age is the number to
	// watch, first.
	at := time.Time{}
	if sql != nil {
		at = sql.snapshotTime(ctx)
	}
	if at.IsZero() {
		out = append(out, [2]string{"copy_snapshot", "unknown"}, [2]string{"copy_age_seconds", "unknown"})
	} else {
		out = append(out,
			[2]string{"copy_snapshot", at.UTC().Format(time.RFC3339)},
			[2]string{"copy_age_seconds", strconv.FormatInt(int64(time.Since(at).Seconds()), 10)})
	}
	// The server's lag limit (#2777), so a client that sees MySQL answer
	// with the copy available can tell why: "off" when there is none.
	limit := "off"
	if d := s.maxBehindSourceOf(serverID); d > 0 {
		limit = strconv.FormatInt(int64(d.Seconds()), 10)
	}
	out = append(out, [2]string{"max_behind_source_seconds", limit})
	// The connection's own last statement (#2369): the copy's age above is
	// the newest snapshot's, this is what the statement actually read.
	out = append(out, sql.lastAnswerStatus(ctx)...)
	tally := s.routing.snapshot()[serverID]
	out = append(out,
		[2]string{"counting_since", s.routing.since.UTC().Format(time.RFC3339)},
		[2]string{"statements_copy", strconv.FormatUint(tally.Copy, 10)},
		[2]string{"statements_mysql", strconv.FormatUint(tally.MySQL, 10)},
		[2]string{"statements_refused", strconv.FormatUint(tally.Refused, 10)})
	reasons := make([]string, 0, len(tally.Reasons))
	for r := range tally.Reasons {
		reasons = append(reasons, r)
	}
	slices.Sort(reasons)
	for _, r := range reasons {
		out = append(out, [2]string{"reason_" + r, strconv.FormatUint(tally.Reasons[r], 10)})
	}
	if runner := s.SQLSandbox(); runner != nil {
		memory, _ := s.sqlMemoryNow()
		out = append(out,
			[2]string{"pool_workers", strconv.Itoa(runner.MaxInFlight())},
			[2]string{"pool_running", strconv.Itoa(runner.Running())},
			[2]string{"pool_waiting", strconv.Itoa(runner.Waiting())},
			[2]string{"pool_threads_each", strconv.Itoa(s.sqlLimits.Threads)},
			[2]string{"pool_memory_each", memory},
			[2]string{"pool_worker_processes_started", strconv.FormatInt(runner.WorkersStarted(), 10)},
			[2]string{"pool_statements_per_worker", fmt.Sprint(runner.WorkerStatements())})
		if extra, n := runner.ExtraState(); extra > 0 {
			// How many more than pool_workers may start while the machine has
			// the memory for them (#3717).
			out = append(out,
				[2]string{"pool_workers_if_memory", strconv.Itoa(extra)},
				[2]string{"pool_if_memory_started", strconv.FormatUint(n.Started, 10)},
				[2]string{"pool_if_memory_no_room", strconv.FormatUint(n.NoRoom, 10)},
				[2]string{"pool_if_memory_unreadable", strconv.FormatUint(n.Unreadable, 10)})
		}
	}
	return out
}

// snapshotTime is CopyUpdatedAt without its warning: asked by a status
// statement, a copy with no snapshot is a value to show, not a fault.
func (q *SQLOnCopy) snapshotTime(ctx context.Context) time.Time {
	at, _ := q.snapshotTimeWhy(ctx)
	return at
}

// snapshotTimeWhy is snapshotTime with the error that kept it from being
// read; a copy that has no snapshot yet is a zero time and no error.
func (q *SQLOnCopy) snapshotTimeWhy(ctx context.Context) (time.Time, error) {
	if q == nil || q.s == nil || q.b == nil {
		return time.Time{}, nil
	}
	in, err := q.s.buildViewsInput(ctx, q.b, viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true})
	if err != nil {
		return time.Time{}, err
	}
	return in.BaselineSnapshot, nil
}

// CopySnapshots is when each registry server's copy was last snapshotted,
// by server id; a server with no copy this process can read is left out. It
// opens nothing: a server is resolved as a connection to it would resolve
// it.
func (s *Server) CopySnapshots(ctx context.Context) map[string]time.Time {
	at, _ := s.CopyStates(ctx)
	return at
}

// CopyStates is CopySnapshots with the servers whose copy is there and
// could not be read, by server id, each with why (#3585: a router that
// cannot read a server's copy would send that server's heavy reports to its
// source). A server that cannot be resolved, or has no SQL on the copy, is in
// neither: that is not this copy failing, and every router would fail it the
// same way. A server with no snapshot yet, its copy's folder not made yet
// included, is in neither either.
func (s *Server) CopyStates(ctx context.Context) (at map[string]time.Time, unreadable map[string]error) {
	out := map[string]time.Time{}
	unreadable = map[string]error{}
	for _, e := range s.cm.reg.List() {
		// A server left out for a fault reads, to whoever watches the
		// result, like one that never had a copy: the log tells them apart.
		b, err := s.cm.Resolve(ctx, e.ID)
		if err != nil {
			slog.Debug("copy snapshots: a server could not be resolved, so its copy's snapshot time is not known", "server", e.ID, "error", err)
			continue
		}
		q, why := s.sqlOnCopyFor(b, e.ID)
		if q == nil {
			slog.Debug("copy snapshots: a server has no SQL on the copy", "server", e.ID, "reason", why)
			continue
		}
		when, err := q.snapshotTimeWhy(ctx)
		if err != nil {
			slog.Debug("copy snapshots: a server's copy could not be read, so its snapshot time is not known", "server", e.ID, "error", err)
			// No snapshot and no archive yet, or a folder that is not there
			// yet: a server whose first copy was not taken. Nothing
			// published, nothing to read.
			if ctx.Err() == nil && !errors.Is(err, errNoViewSources) && !errors.Is(err, fs.ErrNotExist) {
				unreadable[e.ID] = err
			}
			continue
		}
		if !when.IsZero() {
			out[e.ID] = when
		}
	}
	return out, unreadable
}

// RouterNumbers is what a router tells whoever asks over HTTP (#2318): who
// answered each server's statements since this process started, and the pool
// of workers, which is one for the whole process. It is served where the
// metrics are, to whoever reaches that address, so it carries counts and
// times only: never an account's name or what a source answered a login.
type RouterNumbers struct {
	// CountingSince is when the counts started (this process's start), RFC
	// 3339 UTC.
	CountingSince string `json:"counting_since"`
	// Instance names this router process (ProcessInstance, #3585): random,
	// made when it starts. A reader that reaches the same router at two
	// addresses (a pod's IPv4 and IPv6, 127.0.0.1 and localhost) tells it
	// is one by this, and counts it once. Absent from an older router.
	Instance string `json:"instance,omitempty"`
	// Pool is absent when this process runs no SQL on the copy.
	Pool *RouterPoolNumbers `json:"pool,omitempty"`
	// StatementTable: this router keeps the per-statement table (#2360),
	// so each server carries Statements.
	StatementTable bool `json:"statement_table,omitempty"`
	// Servers is keyed by registry id; a server nothing was sent to and
	// nothing is known about has no entry. Never null.
	Servers map[string]RouterServerNumbers `json:"servers"`
}

// RouterPoolNumbers is the pool of SQL workers, shared by every server.
type RouterPoolNumbers struct {
	Workers                int    `json:"workers"`
	Running                int    `json:"running"`
	Waiting                int    `json:"waiting"`
	ThreadsEach            int    `json:"threads_each"`
	MemoryEach             string `json:"memory_each"`
	WorkerProcessesStarted int64  `json:"worker_processes_started"`
	StatementsPerWorker    int    `json:"statements_per_worker"`
	// CoresNote says the statements were given half the machine's cores and
	// how to give them all (#2531); empty when they have all they may use.
	CoresNote string `json:"cores_note,omitempty"`
	// IfMemory more than Workers may start while the machine has memory free
	// for them (#3717); the others are what they did since the router
	// started (sqlsandbox.ExtraCounts). Absent with none, and from an older
	// router.
	IfMemory           int    `json:"if_memory,omitempty"`
	IfMemoryStarted    uint64 `json:"if_memory_started,omitempty"`
	IfMemoryNoRoom     uint64 `json:"if_memory_no_room,omitempty"`
	IfMemoryUnreadable uint64 `json:"if_memory_unreadable,omitempty"`
}

// RouterServerNumbers is one server's decisions since CountingSince.
type RouterServerNumbers struct {
	Copy    uint64 `json:"copy"`
	MySQL   uint64 `json:"mysql"`
	Refused uint64 `json:"refused"`
	// Reasons uses the shim's RouteReason* vocabulary. Never null.
	Reasons map[string]uint64 `json:"reasons"`
	// CannotRoute: the last connection to this server could not route, so
	// the copy answers alone for it. Why is in this process's log, not here.
	CannotRoute bool `json:"cannot_route,omitempty"`
	// AccountRefused: the source turned away the login of the last
	// connection that tried one for this server, so its clients get error
	// 2006 while the counts go on rising (they count decisions). Which
	// account and what the source said are in this process's log.
	AccountRefused bool `json:"account_refused,omitempty"`
	// SessionUntracked: the source does not tell the port when a statement
	// changes a session setting, as the last connection that asked found.
	SessionUntracked bool `json:"session_untracked,omitempty"`
	// CopySnapshot is when this server's copy was last snapshotted, RFC
	// 3339 UTC; empty when not known. Filled by the caller, which reads it
	// on its own clock.
	CopySnapshot string `json:"copy_snapshot,omitempty"`
	// DataAsOf is the instant the data of the copy's last answer for this
	// server was indexed through (#2369), RFC 3339 UTC, and DataAgeSeconds
	// how far behind that was when it ran. Both absent when the last answer's
	// instant is not known, or the copy has answered nothing.
	DataAsOf       string `json:"data_as_of,omitempty"`
	DataAgeSeconds *int64 `json:"data_age_seconds,omitempty"`
	// DataAgeMaxSeconds is the worst such age since CountingSince, over the
	// answers whose instant is known; absent when none is.
	DataAgeMaxSeconds *int64 `json:"data_age_max_seconds,omitempty"`
	// SQLMode is how this server's statements answer now (#2546): "fresh"
	// (its newest captured changes over its snapshot) or "fast" (the
	// snapshot alone); SQLModeFrom where that comes from: "environment"
	// (BINTRAIL_SQL_TAILS=on or =off, every server), "saved" (its own
	// switch) or "default" (nothing saved: fresh). Absent from a router
	// older than the switch.
	SQLMode     string `json:"sql_mode,omitempty"`
	SQLModeFrom string `json:"sql_mode_from,omitempty"`
	// SQLModeWarming: fresh mode applies and is still catching up with
	// capture (Server.SQLModeWarming): no answer since it applied read every
	// table it asked for with the newest captured changes.
	SQLModeWarming bool `json:"sql_mode_warming,omitempty"`
	// DataAgeUnknown counts the copy's answers whose lag could not be told,
	// which DataAgeMaxSeconds cannot include: with any, the max is a floor.
	// DataAgeUnknownReason is the last one's reason.
	DataAgeUnknown       uint64 `json:"data_age_unknown,omitempty"`
	DataAgeUnknownReason string `json:"data_age_unknown_reason,omitempty"`
	// DataAgePending: the last answer's lag is not known yet, only because
	// the router has not placed its snapshot in the index yet (it does
	// every 30 seconds).
	DataAgePending bool `json:"data_age_pending,omitempty"`
	// BehindSourceSeconds is how far behind the source the data of the
	// copy's last answer for this server was (#2556), read like MySQL's
	// Seconds_Behind_Source: 0 when capture was caught up and the answer
	// read the newest indexed data. BehindSourceRan is when that answer
	// ran, RFC 3339 UTC. Both absent until known; BehindSourcePending says
	// it waits on the index, BehindSourceUnknownReason why it cannot be
	// told (the DataAgeUnknownReason vocabulary). Up to one minute after
	// capture stops it can still show only the copy's distance to the
	// newest indexed data; after that it grows with every answer.
	BehindSourceSeconds       *int64 `json:"behind_source_seconds,omitempty"`
	BehindSourceRan           string `json:"behind_source_ran,omitempty"`
	BehindSourcePending       bool   `json:"behind_source_pending,omitempty"`
	BehindSourceUnknownReason string `json:"behind_source_unknown_reason,omitempty"`
	// FreshWait is how this server's fresh-mode statements waited for the
	// source (#2645): present only while BINTRAIL_SQL_FRESH_WAIT is on and
	// the server is in fresh mode, absent from a router older than the
	// wait.
	FreshWait *RouterFreshWait `json:"fresh_wait,omitempty"`
	// Answers is what each side ("copy", "mysql") finished: counts and
	// times. Absent until a statement finishes.
	Answers map[string]RouteAnswers `json:"answers,omitempty"`
	// JoinOrders counts the copy's answers the client got for this server
	// (a result the port threw away and sent to MySQL is not one) for
	// statements whose join order was picked before they ran by the shape of
	// their FROM, a list of tables: "written", the order written, which was
	// connected already; "connected", the tables written again in a
	// connected order; "failed", picking it failed on an error and the
	// statement ran in the copy's own order. Absent until one is.
	JoinOrders map[string]uint64 `json:"join_orders,omitempty"`
	// HeavyOlderOnCopy counts the copy's answers the client got for this
	// server on a routed connection with older data, by kind:
	// "tails_not_ready", answered from the snapshot alone, with a warning,
	// because a table it read cannot have its recent changes laid over it
	// now (#3215). The PostgreSQL router's field of the same name. Absent
	// until one is.
	HeavyOlderOnCopy map[string]uint64 `json:"heavy_older_on_copy,omitempty"`
	// Unrouted is what the copy finished on connections that do not route
	// (Engine Routing off, or a server that cannot route): nothing was
	// decided for them, so they are in none of the counts above. Errors are
	// the statements the client got an error for. Absent until one finishes.
	Unrouted *RouteAnswers `json:"unrouted,omitempty"`
	// Statements is the per-statement table (#2360), present only when
	// StatementTable is: unlike the rest of this document, its rows name
	// tables and columns (never a value, which is blanked).
	Statements *RouterStatementTable `json:"statements,omitempty"`
}

// RouterNumbers reads the counts and the pool. It opens nothing and lists no
// folder: the copies' snapshot times are the caller's to add.
func (s *Server) RouterNumbers() RouterNumbers {
	out := RouterNumbers{
		CountingSince:  s.routing.since.UTC().Format(time.RFC3339),
		Instance:       ProcessInstance(),
		StatementTable: s.routing.statementsOn,
		Servers:        map[string]RouterServerNumbers{},
	}
	snap, tables := s.routing.snapshotWithStatements()
	for id, t := range snap {
		reasons := t.Reasons
		if reasons == nil {
			reasons = map[string]uint64{}
		}
		n := RouterServerNumbers{Copy: t.Copy, MySQL: t.MySQL, Refused: t.Refused, Reasons: reasons,
			CannotRoute: t.Unavailable != "", AccountRefused: t.AccountRefused != "", SessionUntracked: t.SessionUntracked != ""}
		n.SQLMode, n.SQLModeFrom = s.SQLModeOf(id)
		n.SQLModeWarming = n.SQLMode == "fresh" && s.SQLModeWarming(id)
		if ages := s.copyAges.now(id); ages.known || ages.anyMax || ages.unknown > 0 || ages.pending {
			// Rounded up: a lag is never said smaller than it was.
			secs := func(d time.Duration) *int64 { v := int64(math.Ceil(d.Seconds())); return &v }
			n.DataAgeUnknown, n.DataAgeUnknownReason, n.DataAgePending = ages.unknown, ages.unknownWhy, ages.pending
			if ages.known {
				n.DataAsOf, n.DataAgeSeconds = ages.asOf.UTC().Format(time.RFC3339), secs(ages.age)
			}
			if ages.anyMax {
				n.DataAgeMaxSeconds = secs(ages.worst)
			}
			n.BehindSourcePending, n.BehindSourceUnknownReason = ages.behindPending, ages.behindWhy
			if ages.behindKnown {
				n.BehindSourceSeconds, n.BehindSourceRan = secs(ages.behind), ages.behindRan.UTC().Format(time.RFC3339)
			}
		}
		n.Answers = t.Answers
		n.JoinOrders = t.JoinOrders
		n.HeavyOlderOnCopy = t.HeavyOlderOnCopy
		if s.routing.statementsOn {
			n.Statements = tables[id]
			if n.Statements == nil {
				n.Statements = &RouterStatementTable{Rows: []RouterStatementRow{}, Limit: StatementTableLimit}
			}
			for i := range n.Statements.Rows {
				if r := &n.Statements.Rows[i]; r.Side == "copy" {
					r.Fresh = s.copyAges.shapeNow(id, r.Statement)
				}
			}
		}
		out.Servers[id] = n
	}
	// What the copy answered with nothing to route, for servers above and
	// for those that only ever answered that way.
	for id, a := range s.routing.aloneSnapshot() {
		n, ok := out.Servers[id]
		if !ok {
			n = RouterServerNumbers{Reasons: map[string]uint64{}}
		}
		n.Unrouted = &a
		out.Servers[id] = n
	}
	// A server in fresh mode is listed before its first statement: that it
	// is fresh is what the operator who switched it looks for. With every
	// server fresh (BINTRAIL_SQL_TAILS=on), one the copy answered without a
	// routing decision (routing off, a <server>@copy connection) is listed
	// too, so its warm-up is read, not assumed.
	listed := s.fresh.ids()
	if !tailsOff() {
		listed = s.copyAges.answered()
	} else if s.cm != nil && s.cm.reg != nil {
		// And one with a choice saved that is not fresh now (Fast saved, or
		// every server fast by the setting): listed so its mode comes with
		// where it is from, not as an unlisted server's default.
		for _, e := range s.cm.reg.List() {
			if e.SQLFreshSaved() && !slices.Contains(listed, e.ID) {
				listed = append(listed, e.ID)
			}
		}
	}
	for _, id := range listed {
		if _, ok := out.Servers[id]; !ok {
			out.Servers[id] = RouterServerNumbers{Reasons: map[string]uint64{}}
		}
	}
	// Every server listed says its mode, however it got here. One the copy
	// only ever answered with nothing to route is listed by the loop over
	// those answers, which knows no mode: left empty, the caller reads it as
	// a server this process does not list, fast by default, which is wrong
	// for a fresh server and for one with Fast saved (#2682).
	for id, n := range out.Servers {
		if n.SQLMode == "" {
			n.SQLMode, n.SQLModeFrom = s.SQLModeOf(id)
			n.SQLModeWarming = n.SQLMode == "fresh" && s.SQLModeWarming(id)
			out.Servers[id] = n
		}
	}
	// The wait for the source (#2645), for every server it applies to now
	// and every one that waited since (its counts stay after a switch).
	if s.freshWait > 0 && s.sourcePos != nil {
		waits := s.freshWaits.snapshot()
		now := time.Now()
		for id := range waits {
			if _, ok := out.Servers[id]; !ok {
				n := RouterServerNumbers{Reasons: map[string]uint64{}}
				n.SQLMode, n.SQLModeFrom = s.SQLModeOf(id)
				out.Servers[id] = n
			}
		}
		for id, n := range out.Servers {
			w, ok := waits[id]
			if !ok && n.SQLMode != "fresh" {
				continue
			}
			if !ok {
				w = &freshWaitServer{skipped: map[string]uint64{}}
			}
			fw := w.numbers(s.freshWait, now)
			n.FreshWait = &fw
			out.Servers[id] = n
		}
	}
	if runner := s.SQLSandbox(); runner != nil {
		memory, _ := s.sqlMemoryNow()
		out.Pool = &RouterPoolNumbers{
			Workers: runner.MaxInFlight(), Running: runner.Running(), Waiting: runner.Waiting(),
			ThreadsEach: s.sqlLimits.Threads, MemoryEach: memory,
			WorkerProcessesStarted: runner.WorkersStarted(), StatementsPerWorker: runner.WorkerStatements(),
			CoresNote: s.sqlPoolCoresNote,
		}
		extra, n := runner.ExtraState()
		out.Pool.IfMemory, out.Pool.IfMemoryStarted, out.Pool.IfMemoryNoRoom, out.Pool.IfMemoryUnreadable = extra, n.Started, n.NoRoom, n.Unreadable
	}
	return out
}

// RouterStatusVersion is the shape of RouterStatusDoc. A reader that meets a
// higher one shows what it understands and says the rest is newer.
const RouterStatusVersion = 1

// RouterStatusDoc is a router's numbers as one JSON document (#2318), for
// the web interface of the capture process to show: the router never talks
// to that process, so it is asked. Everything in it is a count, a time, a
// yes or no, or a setting; see RouterNumbers for what is kept out and why.
type RouterStatusDoc struct {
	Version int `json:"version"`
	// Listen is the MySQL port's address as configured.
	Listen        string  `json:"listen"`
	ReadOnly      bool    `json:"read_only"`
	CostThreshold float64 `json:"cost_threshold"`
	ScanRows      int64   `json:"scan_rows"`
	// CopySnapshotsReadAt is when the copies' snapshot times were read,
	// RFC 3339 UTC; absent before the first reading. They are read every
	// 30 seconds: a time much older than that means the reading stopped,
	// and the snapshot times are then the last ones known, not the
	// current ones.
	CopySnapshotsReadAt string `json:"copy_snapshots_read_at,omitempty"`
	// CopiesUnreadable is the servers, by registry id, whose copy has a
	// snapshot and could not be read at the last reading (#3585), sorted;
	// absent when none. Why is in the router's log. One alone does not make
	// the router not ready (/readyz): only every copy unreadable does.
	CopiesUnreadable []string `json:"copies_unreadable,omitempty"`
	// Fresh says BINTRAIL_SQL_TAILS=on puts every server in fresh mode: the
	// port lays each table's newest captured changes over its snapshot.
	// False says it does not, and each server's sql_mode is then its own.
	// Absent from a router older than the switch.
	Fresh *bool `json:"fresh,omitempty"`
	// SQLModeForced is "fresh" or "fast" when BINTRAIL_SQL_TAILS decides for
	// every server, absent when each server's choice applies. A router that
	// does not send it and lists a server with no saved choice as fast is
	// older than fresh being the default.
	SQLModeForced string `json:"sql_mode_forced,omitempty"`
	// SQLModeForcedFrom says where BINTRAIL_SQL_TAILS came from when it
	// decides, as cli.Origin words it: a line of the option file, an env
	// file, the environment (#2671).
	SQLModeForcedFrom string `json:"sql_mode_forced_from,omitempty"`
	// FreshByDefault says a server with no saved choice is fresh on this
	// router. Absent from an older one, where it is fast.
	FreshByDefault bool `json:"fresh_by_default,omitempty"`
	// PerServerMode says this router reads each server's own fresh-mode
	// switch (#2546) and gives every server in Servers its sql_mode. Absent
	// from an older router, which answers every server in one mode whatever
	// was saved: a reader must not infer support from the entries, since a
	// router that lists no server yet looks the same either way.
	PerServerMode bool `json:"per_server_mode,omitempty"`
	RouterNumbers
}
