//go:build integration

package pgcapture_test

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A source that answers is never taken for a dead one, whatever it is doing:
// each case lasts well past the limit, and the change made after it arrives on
// the same connection.
func TestDeadPeer_healthySource_3468(t *testing.T) {
	dsn := testutil.SkipIfNoPostgres(t)
	const after = 2 * time.Second
	for _, tc := range []struct {
		name  string
		extra string
		busy  func(t *testing.T, r *stopRig)
	}{
		{"quiet", "", func(*testing.T, *stopRig) { time.Sleep(4 * after) }},
		{"quiet, wal_sender_timeout 0", "&wal_sender_timeout=0", func(*testing.T, *stopRig) { time.Sleep(4 * after) }},
		{"a transaction open longer than the limit", "", func(t *testing.T, r *stopRig) {
			tx, err := r.setup.Begin(r.ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(r.ctx, "INSERT INTO "+r.tbl+" VALUES (1000, 'x')"); err != nil {
				t.Fatal(err)
			}
			time.Sleep(4 * after)
			if err := tx.Commit(r.ctx); err != nil {
				t.Fatal(err)
			}
		}},
		// Nothing is sent to capture while PostgreSQL decodes it: the table is
		// not in the publication.
		{"decoding a large transaction", "&wal_sender_timeout=0", func(t *testing.T, r *stopRig) {
			other := r.tbl + "_big"
			if _, err := r.setup.Exec(r.ctx, "CREATE TABLE "+other+" (id bigint PRIMARY KEY, v text)"); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = r.setup.Exec(r.ctx, "DROP TABLE IF EXISTS "+other) })
			if _, err := r.setup.Exec(r.ctx, "INSERT INTO "+other+" SELECT g, repeat('x', 50) FROM generate_series(1, 1500000) g"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer pgcapture.SetDeadPeerAfterForTest(after)()
			r := newStopRig(t, dsn, "deadpeer", true, tc.extra, 500*time.Millisecond)
			tc.busy(t, r)
			r.insert(1)
			waitFor(t, 60*time.Second, func() bool {
				select {
				case err := <-r.runErr:
					t.Fatalf("capture ended: %v", err)
				default:
				}
				r.mu.Lock()
				defer r.mu.Unlock()
				return r.rows > 0 && len(r.commits) > 0
			}, "the change made after it")
			r.cancel()
			if err := <-r.runErr; err != nil {
				t.Errorf("capture returned %v", err)
			}
		})
	}
}

// OnAttached is told about the slot, and reads the index: a network error of
// its own ends the run and is not the source being down.
func TestOnAttached_3468(t *testing.T) {
	dsn := testutil.SkipIfNoPostgres(t)
	ctx := context.Background()
	setup, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	const slot, pub = "bintrail_attached_3468", "bintrail_attached_3468_pub"
	drop := func() {
		_, _ = setup.Exec(ctx, "DROP PUBLICATION IF EXISTS "+pub)
		_, _ = setup.Exec(ctx, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", slot)
	}
	drop()
	t.Cleanup(func() { drop(); setup.Close(ctx) })
	if _, err := setup.Exec(ctx, "CREATE PUBLICATION "+pub+" FOR ALL TABLES"); err != nil {
		t.Fatal(err)
	}
	var first uint64
	for i, wantCreated := range []bool{true, false} {
		runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		started := false
		err := pgcapture.New(pgcapture.Config{
			ReplDSN: replDSN(dsn), QueryDSN: dsn, SlotName: slot, Publication: pub,
			OnStarted: func() { started = true },
			OnAttached: func(from uint64, created bool) error {
				if created != wantCreated || from == 0 || (i > 0 && from != first) {
					t.Errorf("run %d: from %d, created %v; want created %v and the slot's own position (%d)", i, from, created, wantCreated, first)
				}
				first = from
				return fmt.Errorf("index: %w", syscall.ECONNREFUSED)
			},
		}).Run(runCtx, make(chan event.Event))
		cancel()
		if !errors.Is(err, syscall.ECONNREFUSED) || pgcapture.IsSourceUnreachable(err) {
			t.Errorf("run %d ended with %v, want OnAttached's error and not an unreachable source", i, err)
		}
		if started {
			t.Errorf("run %d: OnStarted was called after OnAttached failed", i)
		}
		waitFor(t, 15*time.Second, func() bool {
			var active bool
			_ = setup.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active)
			return !active
		}, "slot inactive")
	}
}
