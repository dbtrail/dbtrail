package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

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
// Locks: mu guards by; each server's slot has its own mu, held across its
// read so one read per server runs at a time and the statements that ask
// meanwhile take its answer. mu is never held while a slot's is taken, so
// the two are never held in the other order.
type sourceLogScopes struct {
	sourceOf func(console.ServerEntry) (dsn, flavor string, ssl config.SSL)
	read     func(ctx context.Context, dsn string, ssl config.SSL) (bool, string)
	now      func() time.Time
	ttl      time.Duration

	mu sync.Mutex
	by map[string]*sourceLogScope
}

type sourceLogScope struct {
	mu  sync.Mutex
	key string
	at  time.Time
	ok  bool
	why string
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
		sourceOf = func(e console.ServerEntry) (string, string, config.SSL) {
			return e.SourceDSN, e.SourceFlavor(), e.SourceSSL()
		}
	}
	return &sourceLogScopes{sourceOf: sourceOf, read: readSourceLogScope, now: time.Now, ttl: sourceLogScopeTTL,
		by: map[string]*sourceLogScope{}}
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
	key := dsn + "\x00" + fmt.Sprintf("%+v", ssl)
	p.mu.Lock()
	slot := p.by[e.ID]
	if slot == nil {
		slot = &sourceLogScope{}
		p.by[e.ID] = slot
	}
	p.mu.Unlock()
	slot.mu.Lock()
	defer slot.mu.Unlock()
	now := p.now()
	if slot.key == key && !slot.at.IsZero() && now.Sub(slot.at) < p.ttl && !slot.at.After(now) {
		return slot.ok, slot.why
	}
	rctx, cancel := context.WithTimeout(ctx, windowProbeTimeout)
	ok, why := p.read(rctx, dsn, ssl)
	cancel()
	if ctx.Err() != nil {
		// The statement ended while the source was read: not an answer
		// about the source, and not kept.
		return false, "the statement ended while the source was read"
	}
	slot.key, slot.at, slot.ok, slot.why = key, now, ok, why
	return ok, why
}

// readSourceLogScope connects to the source and reads its scope.
func readSourceLogScope(ctx context.Context, dsn string, ssl config.SSL) (bool, string) {
	db, err := connectSource(sourceProbeDSN(dsn), ssl)
	if err != nil {
		return false, "the source could not be reached to read its binary log filters"
	}
	defer db.Close()
	return sourceLogScopeOf(ctx, db)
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
