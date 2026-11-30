//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// public.kv is (a text, b text, v text, PRIMARY KEY (b, a)): a key of two
// columns declared in another order than the table's. The index names its
// key by the table's order ("a|b"), and so must every check of it.
const kvOID = pgOID + 2

var kvRel = baseline.PGRelation{OID: kvOID, Columns: []baseline.PGColumn{
	{Name: "a", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 1},
	{Name: "b", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 2},
	{Name: "v", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 3},
}, PrimaryKey: []string{"b", "a"}}

// kvRig is chainRig for public.kv: two folders fed the same snapshot and
// updates, deltas on and off.
type kvRig struct {
	t       *testing.T
	f       *pgFixture
	on, off string
	taken   time.Time
}

func newKVRig(t *testing.T) *kvRig {
	t.Helper()
	f := newPGFixture(t)
	rel := &metadata.PGRelationSchema{OID: kvOID, Schema: "public", Table: "kv", SeenLSN: 0x320, SeenAt: f.base}
	for i, c := range kvRel.Columns {
		rel.Columns = append(rel.Columns, metadata.PGRelationColumn{Name: c.Name, Ordinal: i + 1, IsPK: c.Name != "v", TypeOID: c.TypeOID, TypeMod: c.TypeMod})
	}
	if _, err := metadata.WritePGSnapshot(context.Background(), f.db, rel); err != nil {
		t.Fatal(err)
	}
	r := &kvRig{t: t, f: f, on: t.TempDir(), off: t.TempDir(), taken: f.at(10 * time.Minute)}
	for _, root := range []string{r.on, r.off} {
		r.baseline(root)
	}
	f.other(0x600, 12*time.Minute)
	return r
}

func (r *kvRig) baseline(root string) {
	r.t.Helper()
	enc, err := kvRel.Encode()
	if err != nil {
		r.t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeySnapshotTimestamp: r.taken.Format(time.RFC3339),
		baseline.MetaKeyLSN:               fmt.Sprint(0x500),
		baseline.MetaKeyPGRelation:        enc,
		baseline.MetaKeyRenderGUCs:        baseline.RenderGUCsPinned,
		baseline.MetaKeyLockMode:          baseline.LockStampPGRepeatableRead,
		baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
		baseline.MetaKeyPGDeltaSince:      r.taken.Add(-time.Minute).Format(time.RFC3339),
	}
	w, err := baseline.NewWriter(r.file(root, r.taken), []baseline.Column{{Name: "a", RawText: true}, {Name: "b", RawText: true}, {Name: "v", RawText: true}},
		baseline.WriterConfig{Compression: "none", RowGroupSize: 100, Metadata: md})
	if err != nil {
		r.t.Fatal(err)
	}
	for i := 1; i <= 20; i++ {
		// b runs against a, so the two orders of the key name other rows.
		if err := w.WriteRow([]string{fmt.Sprint(i), fmt.Sprint(21 - i), fmt.Sprintf("v%d", i)}, []bool{false, false, false}); err != nil {
			r.t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		r.t.Fatal(err)
	}
}

func (r *kvRig) file(root string, at time.Time) string {
	return filepath.Join(root, reconstruct.SnapshotDirName(at), "public", "kv.parquet")
}

// event writes a change of row (a, b); v nil is a delete.
func (r *kvRig) event(lsn uint64, d time.Duration, typ uint8, a, b string, v *string) {
	r.t.Helper()
	var after []byte
	if v != nil {
		after, _ = json.Marshal(map[string]string{"a": a, "b": b, "v": *v})
	}
	before, _ := json.Marshal(map[string]string{"a": a, "b": b, "v": "x"})
	if typ == 1 {
		before = nil
	}
	testutil.InsertEvent(r.t, r.f.db, lsnString(lsn), lsn, lsn, r.f.at(d).Format("2006-01-02 15:04:05"), nil,
		"public", "kv", typ, pgdelta.KeyOf([]string{a, b}), nil, before, after)
	r.f.checkpoint(lsn)
}

func (r *kvRig) run(root string, at time.Time, deltas bool) *reconstruct.TableReport {
	r.t.Helper()
	reconstruct.SetPGTableDeltas(r.t, deltas)
	reps, err := reconstruct.ReconstructTables(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: r.f.dsn, BaselineSrc: root, Tables: []string{"public.kv"}, At: at, OutputDir: root,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1, ChainStartFloor: r.f.base,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return reps[0]
}

// update runs the update at at in both folders and fails unless the table
// reads alike in both, one row per key. It returns the report with deltas on
// and the table.
func (r *kvRig) update(at time.Time) (*reconstruct.TableReport, map[string]string) {
	r.t.Helper()
	r.run(r.off, at, false)
	rep := r.run(r.on, at, true)
	got, want := r.state(r.on, at), r.state(r.off, at)
	if !sameRows(got, want) {
		r.t.Fatalf("at %s the table reads %v, and a rewrite gives %v", at.Format("15:04"), got, want)
	}
	return rep, got
}

// pairs is how many pairs sit beside the table file at at.
func (r *kvRig) pairs(root string, at time.Time) int {
	r.t.Helper()
	return len(r.chain(root, at).Pairs)
}

func (r *kvRig) chain(root string, at time.Time) pgdelta.Chain {
	r.t.Helper()
	entries, err := os.ReadDir(filepath.Dir(r.file(root, at)))
	if err != nil {
		r.t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	chain, err := pgdelta.ChainOf("kv", names)
	if err != nil {
		r.t.Fatal(err)
	}
	return chain
}

// state is the table as the snapshot at at leaves it, keyed "a|b"; a key
// read twice fails the test.
func (r *kvRig) state(root string, at time.Time) map[string]string {
	r.t.Helper()
	base := r.file(root, at)
	var dead, rows []string
	for _, p := range r.chain(root, at).Pairs {
		dead, rows = append(dead, filepath.Join(filepath.Dir(base), p.Dead)), append(rows, filepath.Join(filepath.Dir(base), p.New))
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		r.t.Fatal(err)
	}
	defer duck.Close()
	rs, err := duck.Query("SELECT a, b, v FROM (" + pgdelta.StateSQL(base, dead, rows) + ")")
	if err != nil {
		r.t.Fatal(err)
	}
	defer rs.Close()
	got := map[string]string{}
	for rs.Next() {
		var a, b, v string
		if err := rs.Scan(&a, &b, &v); err != nil {
			r.t.Fatal(err)
		}
		k := pgdelta.KeyOf([]string{a, b})
		if _, twice := got[k]; twice {
			r.t.Fatalf("at %s key %q is in the table twice", at.Format("15:04"), k)
		}
		got[k] = v
	}
	if err := rs.Err(); err != nil {
		r.t.Fatal(err)
	}
	return got
}

// A key of two columns declared as (b, a): every fault the check is for,
// through real updates, ends in the table written row by row with one row
// per key and a warning; a chain with none is folded by the engine with no
// warning.
func TestReconstructTables_PGPairFoldFaultsKeyDeclaredOutOfOrder(t *testing.T) {
	for _, tc := range []struct {
		name    string
		del     bool
		earlier bool
		healthy bool
	}{
		{name: "change in this pair"}, {name: "delete in this pair", del: true},
		{name: "change in an earlier pair", earlier: true}, {name: "delete in an earlier pair", del: true, earlier: true},
		{name: "no fault", healthy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
			folds := reconstruct.CountPGFoldsByEngine(t, true)
			r := newKVRig(t)
			// Row (2, 19), and its key the other way round (19|2) names no
			// row: a check that built the key in the declared order would
			// find nothing.
			change := func(lsn uint64, d time.Duration) {
				if tc.del {
					r.event(lsn, d, 3, "2", "19", nil)
				} else {
					r.event(lsn, d, 2, "2", "19", s("changed"))
				}
			}
			at1, at2 := r.f.at(14*time.Minute), r.f.at(18*time.Minute)
			if tc.earlier {
				change(0x700, 12*time.Minute)
				r.run(r.off, at1, false)
				reconstruct.LosePGPositionOnce(t, "2|19")
				// Published unchecked but marked checked: only the fold's
				// and the slow path's own checks are left to find it.
				reconstruct.SkipPGPairCheckKeepMark(t)
				r.run(r.on, at1, true)
				reconstruct.WithoutPGPairCheckOff(t)
				if r.pairs(r.on, at1) != 1 {
					t.Fatalf("%d pairs after the first update; want the one that missed a row", r.pairs(r.on, at1))
				}
			} else {
				r.event(0x700, 12*time.Minute, 2, "1", "20", s("one"))
				if rep, _ := r.update(at1); r.pairs(r.on, at1) != 1 || rep.CarriedForward {
					t.Fatalf("%d pairs after the first update; want 1", r.pairs(r.on, at1))
				}
				change(0x800, 15*time.Minute)
				if !tc.healthy {
					reconstruct.LosePGPositionOnce(t, "2|19")
				}
			}
			r.event(0x810, 16*time.Minute, 2, "3", "18", s("three"))
			logs := dupLogs(t)
			rep, got := r.update(at2)
			n, err := baseline.TableFileRows(r.file(r.on, at2))
			if err != nil {
				t.Fatal(err)
			}
			if p := r.pairs(r.on, at2); p != 0 || len(rep.Files) != 1 || n != int64(len(got)) {
				t.Fatalf("%d pairs, files %v, %d rows for %d keys; want the table written in full, one row per key", p, rep.Files, n, len(got))
			}
			v, there := got["2|19"]
			if tc.del == there || (!tc.del && v != "changed") || got["3|18"] != "three" {
				t.Fatalf("2|19=%q (there %v), 3|18=%q", v, there, got["3|18"])
			}
			line := logs.String()
			if tc.healthy {
				// The rig's capture stops before the run's point, which is
				// said on every run; no other warning.
				for _, l := range strings.Split(line, "\n") {
					if strings.Contains(l, "level=WARN") && !strings.Contains(l, "capture is behind the requested point") {
						t.Fatalf("a warning on a chain with no fault: %s", l)
					}
				}
				if *folds != 1 {
					t.Fatalf("%d folds by the engine; want 1", *folds)
				}
				return
			}
			want := "duplicate_keys=1"
			if tc.del {
				want = "deleted_keys_kept=1"
			}
			if *folds != 0 || !strings.Contains(line, "the fold is thrown away and the table is written row by row instead") ||
				!strings.Contains(line, "table=kv") || !strings.Contains(line, want) {
				t.Fatalf("%d folds by the engine; want none and a warning with %s:\n%s", *folds, want, line)
			}
		})
	}
}

// A chain beside public.kv's file from a build before the check of each
// pair, sound, is checked once when it is read, with the key built in the
// table's order (a, b) though it is declared (b, a): carried as it is at the
// updates after, checked once, and no warning.
func TestReconstructTables_PGUnmarkedChainKeyDeclaredOutOfOrder(t *testing.T) {
	checks := reconstruct.CountPGChainChecks(t)
	r := newKVRig(t)
	r.event(0x700, 12*time.Minute, 2, "2", "19", s("changed"))
	reconstruct.WithoutPGPairCheck(t)
	at1 := r.f.at(14 * time.Minute)
	if _, got := r.update(at1); r.pairs(r.on, at1) != 1 || got["2|19"] != "changed" {
		t.Fatalf("%d pairs, 2|19=%q; want the unmarked pair", r.pairs(r.on, at1), got["2|19"])
	}
	reconstruct.WithoutPGPairCheckOff(t)
	logs := dupLogs(t)
	for _, at := range []time.Time{r.f.at(16 * time.Minute), r.f.at(18 * time.Minute)} {
		rep, _ := r.update(at)
		if !rep.CarriedForward || r.pairs(r.on, at) != 1 {
			t.Fatalf("carried %v, %d pairs; want the file and its pair carried", rep.CarriedForward, r.pairs(r.on, at))
		}
	}
	if *checks != 1 {
		t.Fatalf("the unmarked chain was checked %d times; want once", *checks)
	}
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "level=WARN") && !strings.Contains(l, "capture is behind the requested point") ||
			strings.Contains(l, "level=ERROR") {
			t.Fatalf("a warning on a sound chain: %s", l)
		}
	}
}
