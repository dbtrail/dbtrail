package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
)

// sourceLogScopes is console.SourceLogScopeReader (#3547): whether a
// server's source writes every change to its binary log, read with the
// capture's account (it has REPLICATION CLIENT) and kept for a while.
//
// Its own read, not the capture status's: that one reads the binary log
// filters only beside the GTID sets of a capture in GTID mode
// (headFromState), and an empty index's warning is asked about on captures
// in position mode too, in a router that has no capture status at all.
// readBinlogFilters is the same function.
//
// It is asked from a statement's views callback, inside a worker of the
// port, so no statement may wait on it past its own time, and statements
// over a source that does not answer must not queue behind each other: one
// read per server runs at a time, on a context of its own (not the asking
// statement's) bounded by windowProbeTimeout, and its answer is always kept,
// a failure too; a statement waits for it at most until its own context
// ends, then goes on with the warning (not known).
//
// Locks: mu guards by and every slot's fields. It is never held across a
// read or a wait.
type sourceLogScopes struct {
	sourceOf func(console.ServerEntry) (dsn, flavor string, ssl config.SSL)
	read     func(ctx context.Context, dsn string, ssl config.SSL) (bool, string)
	now      func() time.Time
	ttl      time.Duration

	mu sync.Mutex
	by map[string]*sourceLogScope
}

type sourceLogScope struct {
	key string
	at  time.Time
	ok  bool
	why string
	// flight is closed when the read in flight for flightKey has kept its
	// answer; nil when none runs.
	flight    chan struct{}
	flightKey string
}

// sourceLogScopeTTL is how long an answer is kept, a failed read's too: a
// binlog-do-db or binlog-ignore-db changes only with a restart of the
// source, and a source that cannot be read is asked again at most this
// often.
const sourceLogScopeTTL = 30 * time.Second

// newSourceLogScopes reads e's source from sourceOf; nil reads each entry's
// own (SourceDSN, SourceFlavor, SourceSSL), as the router's entries carry it.
func newSourceLogScopes(sourceOf func(console.ServerEntry) (string, string, config.SSL)) *sourceLogScopes {
	if sourceOf == nil {
		sourceOf = entrySource
	}
	return &sourceLogScopes{sourceOf: sourceOf, read: readSourceLogScope, now: time.Now, ttl: sourceLogScopeTTL,
		by: map[string]*sourceLogScope{}}
}

// entrySource is an entry's own source: what the router's entries carry.
func entrySource(e console.ServerEntry) (string, string, config.SSL) {
	return e.SourceDSN, e.SourceFlavor(), e.SourceSSL()
}

// sourceLogScopeKey is what a kept answer is about: the source's DSN and
// its TLS, so an edit of either reads again.
func sourceLogScopeKey(dsn string, ssl config.SSL) string {
	return dsn + "\x00" + fmt.Sprintf("%+v", ssl)
}

// SourceLogsEverything implements console.SourceLogScopeReader.
func (p *sourceLogScopes) SourceLogsEverything(ctx context.Context, e console.ServerEntry) (bool, string) {
	if e.IsPostgres() {
		return false, "not a MySQL source"
	}
	dsn, flavor, ssl := p.sourceOf(e)
	switch {
	case dsn == "":
		return false, "this server has no source to ask"
	case flavor == console.FlavorMariaDB:
		return false, "a MariaDB source's binary log is not checked for this"
	}
	key := sourceLogScopeKey(dsn, ssl)
	p.mu.Lock()
	slot := p.by[e.ID]
	if slot == nil {
		slot = &sourceLogScope{}
		p.by[e.ID] = slot
	}
	now := p.now()
	if slot.key == key && !slot.at.IsZero() && now.Sub(slot.at) < p.ttl && !slot.at.After(now) {
		ok, why := slot.ok, slot.why
		p.mu.Unlock()
		return ok, why
	}
	wait := slot.flight
	if wait == nil || slot.flightKey != key {
		wait = make(chan struct{})
		slot.flight, slot.flightKey = wait, key
		go p.readInto(context.WithoutCancel(ctx), slot, wait, key, dsn, ssl, now)
	}
	p.mu.Unlock()
	select {
	case <-wait:
	case <-ctx.Done():
		// The read goes on and keeps its answer for the next statement.
		return false, "the statement's time ran out while the source was asked whether it logs every change"
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if slot.key != key {
		return false, "the source changed while it was asked whether it logs every change"
	}
	return slot.ok, slot.why
}

// readInto runs one read of slot's source and keeps its answer, whatever it
// is, unless a read for another source took the slot meanwhile; then closes
// done. A panic is an answer like a failed read: this process may be the
// capture too.
func (p *sourceLogScopes) readInto(ctx context.Context, slot *sourceLogScope, done chan struct{}, key, dsn string, ssl config.SSL, began time.Time) {
	ok, why := false, ""
	func() {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("console: the read of whether a source logs every change panicked", "panic", r, "stack", string(debug.Stack()))
				ok, why = false, "the read of the source failed"
			}
		}()
		rctx, cancel := context.WithTimeout(ctx, windowProbeTimeout)
		defer cancel()
		ok, why = p.read(rctx, dsn, ssl)
	}()
	p.mu.Lock()
	if slot.flight == done {
		slot.key, slot.at, slot.ok, slot.why = key, began, ok, why
		slot.flight = nil
	}
	p.mu.Unlock()
	close(done)
}

// readSourceLogScope connects to the source and reads its scope, the
// connection bounded like the read (sourceLogScopeDSN).
func readSourceLogScope(ctx context.Context, dsn string, ssl config.SSL) (bool, string) {
	db, err := connectSource(sourceLogScopeDSN(dsn), ssl)
	if err != nil {
		return false, "the source could not be reached to read its binary log filters"
	}
	defer db.Close()
	return sourceLogScopeOf(ctx, db)
}

// sourceLogScopeDSN is sourceProbeDSN with the connect timeout bounded by
// windowProbeTimeout too: without it, a source that drops packets holds the
// read for the driver's 10 s, past the bound every waiting statement has.
func sourceLogScopeDSN(dsn string) string {
	d := sourceProbeDSN(dsn)
	cfg, err := mysql.ParseDSN(d)
	if err != nil {
		return d
	}
	if cfg.Timeout == 0 || cfg.Timeout > windowProbeTimeout {
		cfg.Timeout = windowProbeTimeout
	}
	return cfg.FormatDSN()
}

// sourceLogScopeOf reads, over db, whether the server writes every change
// to its binary log: no binlog-do-db or binlog-ignore-db
// (readBinlogFilters), and, when it is a replica, log_replica_updates on
// (without it, what it applies from its own source never reaches its binary
// log while its data changes). Any read that fails is "not known".
func sourceLogScopeOf(ctx context.Context, db *sql.DB) (bool, string) {
	if logsAll, why := readBinlogFilters(ctx, db); !logsAll {
		return false, why
	}
	replica, err := isReplica(ctx, db)
	if err != nil {
		return false, "whether the source is a replica could not be read"
	}
	if !replica {
		return true, ""
	}
	var on sql.NullInt64
	err = db.QueryRowContext(ctx, "SELECT @@GLOBAL.log_replica_updates").Scan(&on)
	if err != nil {
		// Before 8.0.26 the variable has its older name.
		err = db.QueryRowContext(ctx, "SELECT @@GLOBAL.log_slave_updates").Scan(&on)
	}
	switch {
	case err != nil:
		return false, "the source is a replica, and whether it writes what it replicates to its binary log could not be read"
	case !on.Valid || on.Int64 != 1:
		return false, "the source is a replica that does not write what it replicates to its binary log (log_replica_updates=OFF)"
	}
	return true, ""
}

// isReplica reports whether the server replicates from a source: SHOW
// REPLICA STATUS (SHOW SLAVE STATUS before 8.0.22) returns a row.
func isReplica(ctx context.Context, db *sql.DB) (bool, error) {
	var lastErr error
	for _, stmt := range []string{"SHOW REPLICA STATUS", "SHOW SLAVE STATUS"} {
		rows, err := db.QueryContext(ctx, stmt)
		if err != nil {
			lastErr = err
			continue
		}
		has := rows.Next()
		err = errors.Join(rows.Err(), rows.Close())
		if err != nil {
			return false, err
		}
		return has, nil
	}
	return false, lastErr
}
