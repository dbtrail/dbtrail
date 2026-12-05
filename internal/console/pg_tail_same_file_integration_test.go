//go:build integration

package console

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// A table nobody writes (a lookup table, loaded once by a full read) is
// carried forward by every snapshot update: its new snapshot links the very
// same file. A full read's file keeps its own floor (runCutFloor leaves a
// file with a read position alone), so every new snapshot has the same floor
// as the one before, and a tail read from that floor is exactly what a build
// over the new snapshot would read. It must stand for the new snapshot on the
// first look, with no build: a build leaves the table with no tail until it
// ends, and under load that was minutes, every five minutes, for every such
// table.
func TestIntegrationPGTail_sameFileCarriedKeepsItsTail(t *testing.T) {
	ctx := context.Background()
	fullRead := func(md map[string]string) {
		md[baseline.MetaKeyPGAnchorLSN] = strconv.FormatUint(pgTailFloor+0x10, 10)
	}
	// rig is a full-read lookup table with its tail, and a busy table whose
	// changes move the capture past the read position.
	rig := func(t *testing.T) (*pgTailRig, views.BaselineTable) {
		t.Helper()
		r := newPGTailRig(t)
		static := r.table(fullRead, [2]string{"1", "gold"}, [2]string{"2", "silver"})
		busy := r.table(nil, [2]string{"a", "1"})
		r.update(busy.Table, "a", "1", "2", 0x610, 20*time.Minute)
		r.checkpoint(0x610)
		testutil.MustExec(t, r.db, "UPDATE stream_state SET pg_sent_through_lsn = 1553, pg_sent_through_at = last_checkpoint WHERE id = 1") // 0x611
		if got, want := r.state(ctx, static), []string{"1=gold", "2=silver"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("before the updates: %v, want %v", got, want)
		}
		if r.entry3084(r.k, static) == nil {
			t.Fatal("no tail before the updates")
		}
		return r, static
	}
	newest := func(t *testing.T, r *pgTailRig) uint64 {
		t.Helper()
		var id uint64
		if err := r.db.QueryRow("SELECT MAX(event_id) FROM binlog_events").Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	// firstLook is a statement's first refresh over tbl: whether it has a
	// tail, and the tail it reads.
	firstLook := func(t *testing.T, r *pgTailRig, tbl views.BaselineTable) (bool, tailTable) {
		t.Helper()
		got, err := r.k.refresh(ctx, []views.BaselineTable{tbl})
		if err != nil {
			t.Fatal(err)
		}
		_, ok := got[tailKey(tbl.Schema, tbl.Table)]
		return ok, r.entry3084(r.k, tbl)
	}

	for _, rec := range []struct {
		name   string
		write  bool
		reach  bool
		reason string
	}{
		{"no record of the update's end", false, false, "an update that recorded nothing"},
		{"a record with no event id", true, false, "an update under writes: a change past its point"},
		{"a record with an event id", true, true, "an update that took every change"},
	} {
		t.Run("the same file carried three times, "+rec.name, func(t *testing.T) {
			r, static := rig(t)
			kept := r.entry3084(r.k, static)
			prev := static
			for i := 1; i <= 3; i++ {
				at := r.at.Add(time.Duration(i) * time.Minute)
				carried := r.carried3084(prev, at)
				if rec.write {
					var reach uint64
					if rec.reach {
						reach = newest(t, r)
					}
					writePGRunCut3084(t, filepath.Join(r.root, reconstruct.SnapshotDirName(at)), at, 0x611, reach, "public."+static.Table)
				}
				ok, tail := firstLook(t, r, carried)
				if !ok {
					t.Fatalf("update %d (%s): the first look has no tail: it is built again from nothing", i, rec.reason)
				}
				if tail != kept {
					t.Fatalf("update %d (%s): the tail was replaced", i, rec.reason)
				}
				if got, want := r.state(ctx, carried), []string{"1=gold", "2=silver"}; !reflect.DeepEqual(got, want) {
					t.Fatalf("update %d: reads %v, want %v", i, got, want)
				}
				prev = carried
			}
		})
	}

	// Another file at the same floor (written again, same shape, other
	// rows) is not the same rows: no tail stands for it on its first look,
	// as before.
	t.Run("another file at the same floor does not stand", func(t *testing.T) {
		r, static := rig(t)
		at := r.at.Add(time.Minute)
		other := r.rewritten(static, at, pgTailFloor, fullRead, [2]string{"1", "bronze"})
		if ok, _ := firstLook(t, r, other); ok {
			t.Fatal("a tail read over another file stands for this one")
		}
		r.k.settle()
		if got, want := r.state(ctx, other), []string{"1=bronze"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("after its build: %v, want %v", got, want)
		}
	})

	// The file the tail was read over is gone (its snapshot folder removed):
	// nothing says the new one is it, so the tail is built again, as before.
	t.Run("the earlier file gone: built again", func(t *testing.T) {
		r, static := rig(t)
		at := r.at.Add(time.Minute)
		carried := r.carried3084(static, at)
		if err := os.Remove(static.Path); err != nil {
			t.Fatal(err)
		}
		if ok, _ := firstLook(t, r, carried); ok {
			t.Fatal("a tail stands for a file its own file can no longer be compared with")
		}
	})
}

