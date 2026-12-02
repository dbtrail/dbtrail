//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A PostgreSQL table with no primary key in an update (#3420). Its changes
// name no row, so they cannot be laid over its file. It used to refuse the
// whole update: no table of the server was published. It is now published
// as its file was, said so in its report, and the other tables are brought
// up to date.
//
// The cases, each a subtest:
//   - no write since capture began (the index has no shape of it), and with
//     writes (the index's shape has no key);
//   - two such tables in one update;
//   - beside a table with changes, which is published with them;
//   - a table that lost its key: the index's shape has none, or its key
//     changed inside the window (refused, as any key change is);
//   - a name with capitals and spaces, in a schema other than public;
//   - where the file cannot be published as it is (carrying off, a file that
//     records no bound of its own): refused as before;
//   - a file whose key names a column it does not have: refused as before,
//     when its footer is read.

// pgNoKeyOID numbers the test tables after the fixture's own.
const pgNoKeyOID = pgOID + 100

// pgNoKeyTable is one table of the test: where it is, its OID, and the key
// its file records (nil: none).
type pgNoKeyTable struct {
	schema, table string
	oid           uint32
	key           []string
}

func (n pgNoKeyTable) name() string { return n.schema + "." + n.table }

// file writes n's file into root's snapshot at at, holding rows (id,
// status), with floor as its LSN and since ("" = none) as its bound.
func (n pgNoKeyTable) file(t *testing.T, root string, at time.Time, floor uint64, since string, rows ...[2]string) string {
	t.Helper()
	rel, err := baseline.PGRelation{OID: n.oid, Columns: pgOrdersRel.Columns, PrimaryKey: n.key}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeySnapshotTimestamp: at.Format(time.RFC3339),
		baseline.MetaKeyLSN:               fmt.Sprint(floor),
		baseline.MetaKeyPGRelation:        rel,
		baseline.MetaKeyRenderGUCs:        baseline.RenderGUCsPinned,
		baseline.MetaKeyLockMode:          baseline.LockStampPGRepeatableRead,
		baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
	}
	if since != "" {
		md[baseline.MetaKeyPGDeltaSince] = since
	}
	path := filepath.Join(root, reconstruct.SnapshotDirName(at), n.schema, n.table+".parquet")
	w, err := baseline.NewWriter(path, []baseline.Column{{Name: "id", RawText: true}, {Name: "status", RawText: true}},
		baseline.WriterConfig{Compression: "none", RowGroupSize: 100, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := w.WriteRow([]string{r[0], r[1]}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// shape records n's shape as the stream saw it at lsn, keyed by id or not.
func (n pgNoKeyTable) shape(t *testing.T, f *pgFixture, lsn uint64, keyed bool) {
	t.Helper()
	rel := &metadata.PGRelationSchema{OID: n.oid, Schema: n.schema, Table: n.table, SeenLSN: lsn, SeenAt: f.base}
	for i, c := range pgOrdersRel.Columns {
		rel.Columns = append(rel.Columns, metadata.PGRelationColumn{Name: c.Name, Ordinal: i + 1, IsPK: keyed && c.Name == "id", TypeOID: c.TypeOID, TypeMod: c.TypeMod})
	}
	if _, err := metadata.WritePGSnapshot(context.Background(), f.db, rel); err != nil {
		t.Fatalf("WritePGSnapshot: %v", err)
	}
}

// insert writes an INSERT of n committed at lsn the way capture stores a
// change of a table with no key: no key values.
func (n pgNoKeyTable) insert(t *testing.T, f *pgFixture, lsn uint64, d time.Duration, id, status string) {
	t.Helper()
	img, _ := json.Marshal(map[string]string{"id": id, "status": status})
	testutil.InsertEvent(t, f.db, lsnString(lsn), lsn, lsn, f.at(d).Format("2006-01-02 15:04:05"), nil,
		n.schema, n.table, 1, "", nil, nil, img)
}

// pgFileRows reads a snapshot file's rows, id to status.
func pgFileRows(t *testing.T, path string) map[string]string {
	t.Helper()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	rs, err := duck.Query(`SELECT id, status FROM parquet_scan('` + strings.ReplaceAll(path, "'", "''") + `')`)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	defer rs.Close()
	got := map[string]string{}
	for rs.Next() {
		var id, st string
		if err := rs.Scan(&id, &st); err != nil {
			t.Fatal(err)
		}
		got[id] = st
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

// pgNoKeyRun folds root to at for orders and tables, with carrying on unless
// noCarry.
func pgNoKeyRun(f *pgFixture, root string, at time.Time, noCarry bool, tables ...pgNoKeyTable) ([]*reconstruct.TableReport, error) {
	names := []string{"public.orders"}
	for _, n := range tables {
		names = append(names, n.name())
	}
	return reconstruct.ReconstructTables(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: root, Tables: names, At: at, OutputDir: root,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: !noCarry, Parallelism: 1,
	})
}

// pgReport is the report of schema.table among reps.
func pgReport(t *testing.T, reps []*reconstruct.TableReport, schema, table string) *reconstruct.TableReport {
	t.Helper()
	for _, r := range reps {
		if r != nil && r.Schema == schema && r.Table == table {
			return r
		}
	}
	t.Fatalf("no report for %s.%s", schema, table)
	return nil
}

func TestReconstructTables_PGNoKeyTable_3420(t *testing.T) {
	const floor = 0x500
	since := func(f *pgFixture) string { return f.at(9 * time.Minute).UTC().Format(time.RFC3339) }
	rows := [][2]string{{"1", "kept"}, {"2", "kept too"}}

	// setup is one update's start: orders and the given tables read in full
	// at 10 minutes, a change of orders at 12, the checkpoint past it. It
	// returns the snapshot's root.
	setup := func(t *testing.T, f *pgFixture, tables ...pgNoKeyTable) string {
		t.Helper()
		root := t.TempDir()
		f.baseline(root, f.at(10*time.Minute), floor, since(f), [2]string{"1", "paid"}, [2]string{"5", "keep"})
		for _, n := range tables {
			n.file(t, root, f.at(10*time.Minute), floor, since(f), rows...)
		}
		f.event(0x600, 12*time.Minute, 2, "1", s("shipped"))
		return root
	}
	// published checks the update went through: orders brought up to date,
	// and each table published as its file was, the report saying why.
	published := func(t *testing.T, f *pgFixture, root string, at time.Time, reps []*reconstruct.TableReport, tables ...pgNoKeyTable) {
		t.Helper()
		ordersFile := filepath.Join(root, reconstruct.SnapshotDirName(at), "public", "orders.parquet")
		if got := pgFileRows(t, ordersFile); !sameRows(got, map[string]string{"1": "shipped", "5": "keep"}) {
			t.Fatalf("orders: %v; want its change laid over it", got)
		}
		if r := pgReport(t, reps, "public", "orders"); r.CarriedForward || r.NotCovered != "" {
			t.Fatalf("orders: carried %v, not covered %q; want it brought up to date", r.CarriedForward, r.NotCovered)
		}
		for _, n := range tables {
			r := pgReport(t, reps, n.schema, n.table)
			if !r.CarriedForward || !r.PG || r.NotCovered != reconstruct.PGNoKeyNotCovered {
				t.Fatalf("%s: carried %v pg %v not covered %q; want it published as its file was, said so", n.name(), r.CarriedForward, r.PG, r.NotCovered)
			}
			path := filepath.Join(root, reconstruct.SnapshotDirName(at), n.schema, n.table+".parquet")
			if got := pgFileRows(t, path); !sameRows(got, map[string]string{"1": "kept", "2": "kept too"}) {
				t.Fatalf("%s: %v; want the rows of its file", n.name(), got)
			}
		}
		// And the report of the update says it, in the words a person reads.
		var names []string
		for _, r := range reps {
			names = append(names, r.Schema+"."+r.Table)
		}
		for _, o := range reconstruct.RefreshOutcomes(names, reps, nil) {
			for _, n := range tables {
				if o.Table == n.name() {
					want := "published as the last update left it, not brought up to date: " + reconstruct.PGNoKeyNotCovered
					if o.Verdict != reconstruct.RefreshVerdictNotCovered || o.Detail != want {
						t.Fatalf("%s: outcome %q %q; want %q %q", n.name(), o.Verdict, o.Detail, reconstruct.RefreshVerdictNotCovered, want)
					}
					t.Logf("%s: %s: %s", o.Table, o.Verdict, o.Detail)
				}
			}
		}
	}

	nokey := pgNoKeyTable{"public", "nokey", pgNoKeyOID, nil}

	t.Run("no write since capture began", func(t *testing.T) {
		f := newPGFixture(t)
		root := setup(t, f, nokey)
		f.checkpoint(0x700)
		at := f.at(20 * time.Minute)
		reps, err := pgNoKeyRun(f, root, at, false, nokey)
		if err != nil {
			t.Fatalf("the update: %v", err)
		}
		published(t, f, root, at, reps, nokey)
	})

	t.Run("with writes", func(t *testing.T) {
		f := newPGFixture(t)
		root := setup(t, f, nokey)
		nokey.shape(t, f, 0x320, false)
		nokey.insert(t, f, 0x650, 13*time.Minute, "3", "new")
		f.checkpoint(0x700)
		at := f.at(20 * time.Minute)
		reps, err := pgNoKeyRun(f, root, at, false, nokey)
		if err != nil {
			t.Fatalf("the update: %v", err)
		}
		published(t, f, root, at, reps, nokey)
	})

	t.Run("two tables with no key", func(t *testing.T) {
		f := newPGFixture(t)
		other := pgNoKeyTable{"public", "nokey_two", pgNoKeyOID + 1, nil}
		root := setup(t, f, nokey, other)
		other.shape(t, f, 0x320, false)
		other.insert(t, f, 0x650, 13*time.Minute, "3", "new")
		f.checkpoint(0x700)
		at := f.at(20 * time.Minute)
		reps, err := pgNoKeyRun(f, root, at, false, nokey, other)
		if err != nil {
			t.Fatalf("the update: %v", err)
		}
		published(t, f, root, at, reps, nokey, other)
	})

	t.Run("capitals and spaces, schema other than public", func(t *testing.T) {
		f := newPGFixture(t)
		odd := pgNoKeyTable{"Sales Dept", "No Key", pgNoKeyOID + 2, nil}
		// The same name in lower case, with a key and no change: another
		// table, which keeps its own way.
		lower := pgNoKeyTable{"sales dept", "no key", pgNoKeyOID + 3, []string{"id"}}
		root := setup(t, f, odd, lower)
		odd.shape(t, f, 0x320, false)
		odd.insert(t, f, 0x650, 13*time.Minute, "3", "new")
		lower.shape(t, f, 0x330, true)
		f.checkpoint(0x700)
		at := f.at(20 * time.Minute)
		reps, err := pgNoKeyRun(f, root, at, false, odd, lower)
		if err != nil {
			t.Fatalf("the update: %v", err)
		}
		published(t, f, root, at, reps, odd)
		if r := pgReport(t, reps, lower.schema, lower.table); r.NotCovered != "" {
			t.Fatalf("%s, which has a key: not covered %q; want none", lower.name(), r.NotCovered)
		}
	})

	t.Run("lost its key: the index records the table without one", func(t *testing.T) {
		f := newPGFixture(t)
		lost := pgNoKeyTable{"public", "lost_key", pgNoKeyOID + 4, []string{"id"}}
		root := setup(t, f, lost)
		// The stream described it first after ALTER TABLE ... DROP
		// CONSTRAINT: past the file's floor, with no key.
		lost.shape(t, f, 0x550, false)
		lost.insert(t, f, 0x650, 13*time.Minute, "3", "new")
		f.checkpoint(0x700)
		at := f.at(20 * time.Minute)
		reps, err := pgNoKeyRun(f, root, at, false, lost)
		if err != nil {
			t.Fatalf("the update: %v", err)
		}
		published(t, f, root, at, reps, lost)
	})

	t.Run("lost its key inside the window: refused as any key change", func(t *testing.T) {
		f := newPGFixture(t)
		lost := pgNoKeyTable{"public", "lost_key", pgNoKeyOID + 4, []string{"id"}}
		root := setup(t, f, lost)
		lost.shape(t, f, 0x320, true)
		lost.shape(t, f, 0x550, false)
		lost.insert(t, f, 0x650, 13*time.Minute, "3", "new")
		f.checkpoint(0x700)
		_, err := pgNoKeyRun(f, root, f.at(20*time.Minute), false, lost)
		if err == nil || !strings.Contains(err.Error(), "primary key changed") {
			t.Fatalf("the update: %v; want the refusal of a key that changed", err)
		}
	})

	// Where the file cannot be published as it is, the table is refused, as
	// before: by each of the two ways a table with no key arrives.
	for _, c := range []struct {
		name    string
		noCarry bool
		since   string
		writes  bool
		want    string
	}{
		{"carrying off, no write", true, "x", false, "not found in"},
		{"carrying off, with writes", true, "x", true, "has no primary key in the loaded snapshot"},
		{"a file with no bound, no write", false, "", false, "not found in"},
		{"a file with no bound, with writes", false, "", true, "has no primary key in the loaded snapshot"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newPGFixture(t)
			root := t.TempDir()
			bound := since(f)
			if c.since == "" {
				bound = ""
			}
			f.baseline(root, f.at(10*time.Minute), floor, since(f), [2]string{"1", "paid"})
			nokey.file(t, root, f.at(10*time.Minute), floor, bound, rows...)
			if c.writes {
				nokey.shape(t, f, 0x320, false)
				nokey.insert(t, f, 0x650, 13*time.Minute, "3", "new")
			}
			f.event(0x600, 12*time.Minute, 2, "1", s("shipped"))
			f.checkpoint(0x700)
			_, err := pgNoKeyRun(f, root, f.at(20*time.Minute), c.noCarry, nokey)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("the update: %v; want the refusal %q", err, c.want)
			}
		})
	}

	// The other ways a file gives no shape (no columns, a key naming a column
	// it does not have) are refused when its footer is read, before the exit
	// a table with no key takes: so the test of that exit for an empty key is
	// a belt, which no file that reaches it can tell from its absence.
	t.Run("a file whose key names a column it does not have", func(t *testing.T) {
		f := newPGFixture(t)
		odd := pgNoKeyTable{"public", "bad_key", pgNoKeyOID + 5, []string{"missing"}}
		root := setup(t, f, odd)
		f.checkpoint(0x700)
		reps, err := pgNoKeyRun(f, root, f.at(20*time.Minute), false, odd)
		if err == nil {
			t.Fatalf("the update went through (%d reports); want the table refused", len(reps))
		}
		if !strings.Contains(err.Error(), "is not a stored column") {
			t.Fatalf("the update: %v; want the refusal of the footer's key", err)
		}
	})
}
