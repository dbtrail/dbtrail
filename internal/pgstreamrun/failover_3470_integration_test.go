//go:build integration

package pgstreamrun_test

import (
	"context"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

// A capture moves from a primary to the standby that is promoted, on the copy
// of its slot that standby keeps: every row the new primary has is in the
// index once, no row it does not have is there, and no loss is recorded.
func TestIntegrationPGFailover_3470(t *testing.T) {
	primary, standby := os.Getenv("BINTRAIL_TEST_PG_PRIMARY_DSN"), os.Getenv("BINTRAIL_TEST_PG_STANDBY_DSN")
	if primary == "" || standby == "" {
		t.Skip("skipping: BINTRAIL_TEST_PG_PRIMARY_DSN and BINTRAIL_TEST_PG_STANDBY_DSN not set (scripts/start-pg-failover-pair.sh)")
	}
	r := newResumeRigOn(t, primary, "failover3470", 50)
	s, err := pgx.Connect(r.ctx, standby)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(context.Background()) })
	onStandby := func(stmt string) string {
		t.Helper()
		var out string
		if err := s.QueryRow(r.ctx, stmt).Scan(&out); err != nil && err != pgx.ErrNoRows {
			t.Fatalf("%s: %v", stmt, err)
		}
		return out
	}
	lsnOn := func(stmt string) pglogrepl.LSN {
		t.Helper()
		lsn, err := pglogrepl.ParseLSN(onStandby(stmt))
		if err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
		return lsn
	}

	stop, ended := r.startRun()
	id := 0
	next := func() int { id++; r.insert(id); return id }
	r.waitSavedAt(next())

	// The standby's copy is one that outlives a promotion once it is not
	// temporary, which takes the slot to move on the primary.
	copied := "SELECT coalesce((SELECT (synced AND NOT temporary)::text FROM pg_replication_slots WHERE slot_name = '" + r.slot + "'), 'false')"
	waitFor(t, 90*time.Second, func() bool {
		r.exec("SELECT pg_log_standby_snapshot()")
		r.waitSavedAt(next())
		return onStandby(copied) == "true"
	}, "the standby keeps a copy of the slot")

	if _, err := s.Exec(r.ctx, "ALTER SYSTEM SET sync_replication_slots = off"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(r.ctx, "SELECT pg_reload_conf()"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool {
		return onStandby("SELECT count(*)::text FROM pg_stat_activity WHERE backend_type = 'slotsync worker'") == "0"
	}, "the standby stops synchronizing slots")

	// More is captured and saved, and the copy does not follow: it stands
	// before the saved position, as it does when the primary goes away
	// between two synchronizations.
	for range 20 {
		next()
	}
	saved := r.waitSavedAt(id)
	copyAt := lsnOn("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '" + r.slot + "'")
	if uint64(copyAt) >= saved {
		t.Fatalf("the copy stands at %s, not before the saved position %s: this is not the case to test", copyAt, pglogrepl.LSN(saved))
	}

	// The standby stops receiving. Rows committed from here on are on no
	// other server: PostgreSQL must not send them, and the index must not
	// hold them.
	if _, err := s.Exec(r.ctx, "ALTER SYSTEM SET primary_conninfo = ''"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(r.ctx, "SELECT pg_reload_conf()"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool { return onStandby("SELECT count(*)::text FROM pg_stat_wal_receiver") == "0" }, "the standby stops receiving")
	survivors := id
	for range 20 {
		next()
	}
	time.Sleep(3 * time.Second)
	if n := r.rows(); n != survivors {
		t.Errorf("the index holds %d rows, want the %d the standby has: capture is ahead of it", n, survivors)
	}
	select {
	case err := <-ended:
		t.Fatalf("the capture ended while the standby is away, with %v", err)
	default:
	}
	var sentThrough uint64
	var caughtUp string
	if err := r.index.QueryRow("SELECT coalesce(pg_sent_through_lsn, 0), coalesce(caught_up_at, 'none') FROM stream_state WHERE id = 1").Scan(&sentThrough, &caughtUp); err != nil {
		t.Fatal(err)
	}
	var flushed uint64
	if err := r.pg.QueryRow(r.ctx, "SELECT pg_current_wal_flush_lsn() - '0/0'::pg_lsn").Scan(&flushed); err != nil {
		t.Fatal(err)
	}
	t.Logf("standby away: sent through %d, the primary's end is %d, caught up at %s", sentThrough, flushed, caughtUp)
	if sentThrough >= flushed {
		t.Errorf("sent through %d, not before the primary's end %d: capture would show as caught up", sentThrough, flushed)
	}
	stop()

	if got := onStandby("SELECT pg_promote(true, 30)::text"); got != "true" {
		t.Fatalf("pg_promote: %s", got)
	}
	_ = r.pg.Close(r.ctx)
	if r.pg, err = pgx.Connect(r.ctx, standby); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.pg.Close(context.Background()) })
	r.cfg.QueryDSN, r.cfg.ReplDSN = standby, replDSN(standby)
	// The new primary waits for no standby: it has none, and the old one's
	// slot is not here.
	r.exec("ALTER SYSTEM SET synchronized_standby_slots = ''")
	r.exec("SELECT pg_reload_conf()")

	// Before the capture is back, and after.
	id = survivors
	for range 10 {
		next()
	}
	stop = r.start()
	r.noLoss("attached to the copy of the slot")
	for range 10 {
		next()
	}
	r.waitSavedAt(id)
	stop()
	r.noLoss("after the failover")
	stop = r.start()
	r.waitSavedAt(next())
	stop()
	r.noLoss("after a restart on the new primary")

	var want []string
	rows, err := r.pg.Query(r.ctx, "SELECT id::text FROM "+r.tbl)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		want = append(want, v+":1")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(want)
	got := r.copies()
	if len(want) != id || got != strings.Join(want, " ") {
		t.Errorf("the new primary has %d rows, the index holds\n%s\nwant each once:\n%s", len(want), got, strings.Join(want, " "))
	}
}
