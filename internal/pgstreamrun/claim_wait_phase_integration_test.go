//go:build integration

package pgstreamrun_test

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
	"github.com/dbtrail/dbtrail/internal/streamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A run that starts while another run's start cleanup holds the capture
// owner row says it waits (the phase the console shows as WAITING FOR
// EARLIER WRITES), clears it once it claimed, and then captures as usual:
// the change the first run saved is not indexed again.
func TestOne_PublishesTheWaitForAnotherRunsStartCleanup(t *testing.T) {
	pgDSN := testutil.SkipIfNoPostgres(t)
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	idx, dbName := testutil.CreateTestDB(t)

	const (
		slot = "bintrail_pgsr_claimwait"
		pub  = "bintrail_pgsr_claimwait_pub"
		tbl  = "pgsr_claimwait_t"
	)
	pg, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pg.Close(context.Background()) })
	dropAll := func() {
		bg := context.Background()
		for range 100 {
			_, _ = pg.Exec(bg, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active", slot)
			var n int
			if err := pg.QueryRow(bg, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&n); err != nil || n == 0 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		_, _ = pg.Exec(bg, "DROP PUBLICATION IF EXISTS "+pub)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+tbl)
	}
	dropAll()
	t.Cleanup(dropAll)
	for _, q := range []string{
		"CREATE TABLE " + tbl + " (id int PRIMARY KEY)",
		"ALTER TABLE " + tbl + " REPLICA IDENTITY FULL",
		"CREATE PUBLICATION " + pub + " FOR TABLE " + tbl,
	} {
		if _, err := pg.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rowsOf := func() map[string]int {
		rs, err := idx.Query(`SELECT pk_values, COUNT(*) FROM binlog_events WHERE table_name = ? GROUP BY pk_values`, tbl)
		if err != nil {
			t.Fatal(err)
		}
		defer rs.Close()
		out := map[string]int{}
		for rs.Next() {
			var pk string
			var n int
			if err := rs.Scan(&pk, &n); err != nil {
				t.Fatal(err)
			}
			out[pk] = n
		}
		return out
	}
	config := func(hooks *pgstreamrun.Hooks) pgstreamrun.Config {
		return pgstreamrun.Config{
			IndexDSN: testutil.BaseDSN() + "/" + dbName, ReplDSN: replDSN(pgDSN), QueryDSN: pgDSN,
			SlotName: slot, Publication: pub, ServerID: 3360, Tables: "public." + tbl,
			BatchSize: 100, Checkpoint: 100 * time.Millisecond, Hooks: hooks,
		}
	}

	// Run 1 indexes a change and saves its position.
	connected1 := make(chan struct{})
	var once1 sync.Once
	ctx1, cancel1 := context.WithCancel(ctx)
	done1 := make(chan error, 1)
	go func() {
		done1 <- pgstreamrun.One(ctx1, config(&pgstreamrun.Hooks{OnSourceConnected: func() { once1.Do(func() { close(connected1) }) }}))
	}()
	select {
	case <-connected1:
	case err := <-done1:
		t.Fatalf("run 1 ended before replication started: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("run 1 never started replication")
	}
	if _, err := pg.Exec(ctx, "INSERT INTO "+tbl+" VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool {
		var n sql.NullInt64
		_ = idx.QueryRow(`SELECT events_indexed FROM stream_state WHERE id = 1`).Scan(&n)
		return n.Int64 >= 1 && rowsOf()["1"] == 1
	}, "run 1 to index and save the first change")
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("run 1: %v", err)
	}

	// Another run's start cleanup holds the owner row.
	hold, err := idx.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hold.Rollback() })
	var owner string
	if err := hold.QueryRow(`SELECT owner FROM capture_owner WHERE id = 1 FOR UPDATE`).Scan(&owner); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var phases []string
	phasesNow := func() string {
		mu.Lock()
		defer mu.Unlock()
		return strings.Join(phases, ",")
	}
	connected2 := make(chan struct{})
	var once2 sync.Once
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		done2 <- pgstreamrun.One(ctx2, config(&pgstreamrun.Hooks{
			OnPhase:           func(p string) { mu.Lock(); phases = append(phases, p); mu.Unlock() },
			OnSourceConnected: func() { once2.Do(func() { close(connected2) }) },
		}))
	}()
	waitForWhileRunning(t, 20*time.Second, done2, func() bool { return phasesNow() != "" }, "run 2 to say it waits")
	if got := phasesNow(); got != streamrun.PhaseResumeCleanupWaiting {
		t.Fatalf("run 2's phases while the owner row is held: %q, want %q", got, streamrun.PhaseResumeCleanupWaiting)
	}
	select {
	case <-connected2:
		t.Fatal("run 2 reached the source while the owner row was held")
	default:
	}
	if err := hold.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-connected2:
	case err := <-done2:
		t.Fatalf("run 2 ended before replication started: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("run 2 never started replication once the owner row was free")
	}
	if got, want := phasesNow(), streamrun.PhaseResumeCleanupWaiting+","; got != want {
		t.Errorf("run 2's phases once it claimed: %q, want %q (the wait, then cleared)", got, want)
	}
	if _, err := pg.Exec(ctx, "INSERT INTO "+tbl+" VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	waitForWhileRunning(t, 20*time.Second, done2, func() bool { return rowsOf()["2"] >= 1 }, "run 2 to index the new change")
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("run 2: %v", err)
	}
	if got := rowsOf(); len(got) != 2 || got["1"] != 1 || got["2"] != 1 {
		t.Errorf("the index holds %v, want each change once", got)
	}
}
