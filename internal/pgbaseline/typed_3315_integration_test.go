//go:build integration

package pgbaseline_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/pgbaseline"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

const (
	typedSlot   = "bintrail_pgbaseline_it_typed_3315"
	typedPub    = "bintrail_pgbaseline_it_pub_typed_3315"
	typedTbl    = "pgbaseline_it_typed_3315"
	typedTblBC  = "pgbaseline_it_typed_bc_3315"
	typedTblNoK = "pgbaseline_it_typed_nokey_3315"
	typedTbl24  = "pgbaseline_it_typed_24h_3315"
	typedTblFar = "pgbaseline_it_typed_far_3315"
	typedTblBig = "pgbaseline_it_typed_bigkey"
	typedTblIT  = "pgbaseline_it_typed_intkey_text"
)

// A snapshot stores a table's whole numbers, oid, date, uuid and numeric
// columns as their type (#3315), and its views read exactly what they read
// from the same table written as text: the same columns, the same types,
// the same rows. A table holding a value its type does not store with the
// same text (a date before the common era) is written as text, and so is a
// table with no primary key, and every table with BINTRAIL_PG_TYPED_COPY=0.
func TestPGBaseline_TypedColumns(t *testing.T) {
	baseDSN := testutil.SkipIfNoPostgres(t)
	ctx := context.Background()
	setup, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { setup.Close(context.Background()) })
	dropAll := func() {
		bg := context.Background()
		_, _ = setup.Exec(bg, "DROP PUBLICATION IF EXISTS "+typedPub)
		for _, tbl := range []string{typedTbl, typedTblBC, typedTblNoK, typedTbl24, typedTblFar, typedTblBig, typedTblIT} {
			_, _ = setup.Exec(bg, "DROP TABLE IF EXISTS "+tbl)
		}
		_, _ = setup.Exec(bg, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", typedSlot)
	}
	dropAll()
	t.Cleanup(dropAll)
	exec := func(q string) {
		t.Helper()
		if _, err := setup.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`CREATE TABLE ` + typedTbl + ` (id bigint, k text, a int2, b int4, c int8, o oid, d date, u uuid,
		n numeric(12,2), n0 numeric(15,0), w numeric(38,4), p numeric(2,2), nf numeric, "select" int4, "Mixed Case" date, t text,
		bo boolean, ts timestamp, ts3 timestamp(3), tz timestamptz, tm time, f float8, f4 float4, iv interval, ch char(5),
		PRIMARY KEY (k, id))`)
	exec(`INSERT INTO ` + typedTbl + ` VALUES
		(1, 'a|b', 0, 0, 0, 0, '1970-01-01', '00000000-0000-0000-0000-000000000000', 0, 0, 0, 0.5, 1.5, 0, '2024-02-29', 'plain',
			true, '2024-01-02 03:04:05', '2024-01-02 03:04:05.123', '2024-01-02 03:04:05+00', '00:00:00', 1, 1, '1 year 2 mons 3 days 04:05:06', 'ab'),
		(2, 'back\slash', 32767, 2147483647, 9223372036854775807, 4294967295, '9999-12-31', 'FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF', 9999999999.99, 999999999999999, 1234567890123456789012345678901234.5678, 0.99, 1e20, 7, '10000-01-01', 'x',
			false, '10000-01-01 00:00:00', '2024-01-02 03:04:05.1', '2024-01-02 03:04:05.5+05:30', '23:59:59.999999', 1e20, 0.1, '-1 years 3 days', 'abcde'),
		(3, '', -32768, -2147483648, -9223372036854775808, 16384, '0001-01-01', '12345678-9abc-def0-1234-56789abcdef0', -9999999999.99, -15, -0.0001, -0.01, -0.5, -7, 'infinity', '',
			true, '0001-01-01 00:00:00', '1999-12-31 23:59:59.999', '1880-01-01 00:00:00+00', '12:34:56.5', '-0', '-0', '00:00:00', ''),
		(4, 'n', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
		(5, 'inf', 1, 1, 1, 1, 'infinity', 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', 0.05, 1, 1.5, 0.01, 'NaN', 1, '-infinity', 'y',
			false, 'infinity', 'infinity', 'infinity', '01:02:03', 'NaN', 'Infinity', '1 day', 'x'),
		(6, 'ninf', -1, -1, -1, 2, '-infinity', 'aaaaaaaa-bbbb-cccc-dddd-000000000000', -0.05, -1, 0, -0.01, 0, -1, '5874897-12-31', 'z',
			true, '-infinity', '-infinity', '-infinity', '12:34:56.000001', 'Infinity', 'NaN', '-00:00:01', 'y')`)
	exec(`CREATE TABLE ` + typedTblBC + ` (id int PRIMARY KEY, d date, b int4)`)
	exec(`INSERT INTO ` + typedTblBC + ` VALUES (1, '2024-01-01', 1), (2, '0044-03-15 BC', 2)`)
	exec(`CREATE TABLE ` + typedTblNoK + ` (a int4, d date)`)
	exec(`ALTER TABLE ` + typedTblNoK + ` REPLICA IDENTITY FULL`)
	exec(`INSERT INTO ` + typedTblNoK + ` VALUES (1, '2024-01-01')`)
	// 24:00:00 is a time of day PostgreSQL holds and the copy does not
	// read; a timestamp past 294247-01-10 is one PostgreSQL holds and the
	// copy's engine does not. Both tables are written as text.
	exec(`CREATE TABLE ` + typedTbl24 + ` (id int PRIMARY KEY, tm time, bo boolean)`)
	exec(`INSERT INTO ` + typedTbl24 + ` VALUES (1, '12:00:00', true), (2, '24:00:00', false)`)
	exec(`CREATE TABLE ` + typedTblFar + ` (id int PRIMARY KEY, ts timestamp, tz timestamptz)`)
	exec(`INSERT INTO ` + typedTblFar + ` VALUES (1, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00'), (2, '294276-12-31 23:59:59', '2024-01-01 00:00:00+00')`)
	// A bigint key alone, its extremes and zero among its values.
	exec(`CREATE TABLE ` + typedTblBig + ` (id bigint PRIMARY KEY, v text)`)
	exec(`INSERT INTO ` + typedTblBig + ` VALUES (-9223372036854775808, 'min'), (0, 'zero'), (1, 'one'), (9223372036854775807, 'max')`)
	// A key of an integer then text, the text holding | and \.
	exec(`CREATE TABLE ` + typedTblIT + ` (id int, k text, v text, PRIMARY KEY (id, k))`)
	exec(`INSERT INTO ` + typedTblIT + ` VALUES (-2147483648, 'a|b', 'min'), (0, '', 'zero'), (1, 'back\slash', 'one'), (1, 'a|b', 'one again'), (2147483647, 'x', 'max')`)
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, %s, %s, %s, %s, %s, %s", typedPub, typedTbl, typedTblBC, typedTblNoK, typedTbl24, typedTblFar, typedTblBig, typedTblIT))

	run := func(off bool) string {
		t.Helper()
		if off {
			t.Setenv(baseline.PGTypedDisableEnv, "0")
		} else {
			t.Setenv(baseline.PGTypedDisableEnv, "")
		}
		out := t.TempDir()
		if _, err := pgbaseline.Run(ctx, pgbaseline.Config{
			QueryDSN: baseDSN, ReplDSN: replDSN(baseDSN), SlotName: typedSlot, Publication: typedPub,
			OutputDir: out, Compression: "zstd", Parallelism: 2, RowGroupSize: 2,
		}); err != nil {
			t.Fatalf("pgbaseline.Run (typed off %v): %v", off, err)
		}
		return singleSnapshotDir(t, out)
	}
	typedDir, textDir := run(false), run(true)

	path := func(dir, tbl string) string { return filepath.Join(dir, "public", tbl+".parquet") }
	enc := readParquetMetadata(t, path(typedDir, typedTbl))[baseline.MetaKeyPGTypedColumns]
	got, err := baseline.ParsePGTypedColumns(enc)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"id": "BIGINT", "a": "SMALLINT", "b": "INTEGER", "c": "BIGINT", "o": "UINTEGER", "d": "DATE", "u": "UUID",
		"n": "DECIMAL(12,2)", "n0": "DECIMAL(15,0)", "w": "DECIMAL(38,4)", "select": "INTEGER", "Mixed Case": "DATE",
		"bo": "BOOLEAN", "ts": "TIMESTAMP", "ts3": "TIMESTAMP", "tz": "TIMESTAMPTZ", "tm": "TIME"}
	if !reflect.DeepEqual(got.Columns, want) {
		t.Fatalf("stored typed: %v, want %v", got.Columns, want)
	}
	// Of the key (k text, id bigint), id is stored as a number and listed
	// under "key" (a list of version 3); k stays text.
	if !reflect.DeepEqual(got.Key, []string{"id"}) || !strings.HasPrefix(enc, `{"v":3,`) {
		t.Fatalf("the snapshot's list does not name its key column: %s", enc)
	}
	// Each table whose key is stored typed: the file holds the key as a
	// number, its list agrees with the table's shape, and the footer scan
	// the views read it through takes it.
	for tbl, want := range map[string]string{typedTbl: "BIGINT", typedTblBig: "BIGINT", typedTblIT: "INTEGER"} {
		p := path(typedDir, tbl)
		md := readParquetMetadata(t, p)
		l, err := baseline.ParsePGTypedColumns(md[baseline.MetaKeyPGTypedColumns])
		if err != nil || !reflect.DeepEqual(l.Key, []string{"id"}) {
			t.Fatalf("%s: the list %q reads as %+v, %v", tbl, md[baseline.MetaKeyPGTypedColumns], l, err)
		}
		rel, ok, err := baseline.ParsePGRelation(md[baseline.MetaKeyPGRelation])
		if err != nil || !ok {
			t.Fatalf("%s: shape %v %v", tbl, ok, err)
		}
		if err := baseline.CheckPGTypedColumns(rel, l); err != nil {
			t.Fatalf("%s: %v", tbl, err)
		}
		footers, err := baseline.TableFootersFor(ctx, []string{p})
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range footers {
			if f.PGTypedUnusable != "" || f.PGStored["id"] != want {
				t.Fatalf("%s: the footer scan: unusable %q, stored %v", tbl, f.PGTypedUnusable, f.PGStored)
			}
		}
		db, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		var typ string
		err = db.QueryRow("SELECT typeof(id) FROM read_parquet('" + p + "') LIMIT 1").Scan(&typ)
		db.Close()
		if err != nil || typ != want {
			t.Fatalf("%s: the file holds id as %s (%v)", tbl, typ, err)
		}
	}
	// With typed columns off the key is text too.
	if v, ok := readParquetMetadata(t, path(textDir, typedTblBig))[baseline.MetaKeyPGTypedColumns]; ok {
		t.Errorf("typed columns off: the bigint key table stores %s", v)
	}
	for _, p := range []string{path(typedDir, typedTblBC), path(typedDir, typedTblNoK), path(typedDir, typedTbl24), path(typedDir, typedTblFar), path(textDir, typedTbl), path(textDir, typedTblBC)} {
		if v, ok := readParquetMetadata(t, p)[baseline.MetaKeyPGTypedColumns]; ok {
			t.Errorf("%s stores columns typed (%s), want every column as text", p, v)
		}
	}

	// The views of both snapshots, as the copy writes them for its own
	// session: the same columns, types and rows.
	for _, tbl := range []string{typedTbl, typedTblBC, typedTblNoK, typedTbl24, typedTblFar, typedTblBig, typedTblIT} {
		var shapes, rows [2][]string
		for i, dir := range []string{textDir, typedDir} {
			p := path(dir, tbl)
			footers, err := baseline.TableFootersFor(ctx, []string{p})
			if err != nil {
				t.Fatal(err)
			}
			in := views.Input{
				GeneratedAt: time.Now(), Version: "test", BaselineSource: dir,
				Baselines: []views.BaselineTable{{Schema: "public", Table: tbl, Path: p, Rel: "public/" + tbl + ".parquet"}},
			}
			in.ApplyFooters(footers)
			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			sqlText := views.Generate(in)
			if _, err := db.Exec(sqlText); err != nil {
				t.Fatalf("%s: %v\n%s", tbl, err, sqlText)
			}
			// A NaN and a date before the common era fail the read of the
			// column that holds them, in both: those columns are left out.
			skip := map[string]bool{"nf": tbl == typedTbl, "d": tbl == typedTblBC, "tm": tbl == typedTbl24, "ts": tbl == typedTblFar}
			shapes[i], rows[i] = describeAndRead(t, db, tbl, skip)
			if tbl == typedTblBC {
				if _, err := db.Query(`SELECT d FROM public."` + tbl + `"`); err == nil || !strings.Contains(err.Error(), "before the common era") {
					t.Errorf("%s: reading a date before the common era: %v", tbl, err)
				}
			}
		}
		if !reflect.DeepEqual(shapes[0], shapes[1]) {
			t.Errorf("%s: the view's columns differ:\ntext  %v\ntyped %v", tbl, shapes[0], shapes[1])
		}
		if !reflect.DeepEqual(rows[0], rows[1]) {
			t.Errorf("%s: the view's rows differ:\ntext  %v\ntyped %v", tbl, rows[0], rows[1])
		}
	}
}

// describeAndRead is the view's columns with their types, and its rows,
// each value as its Go value and type, sorted, but the columns of skip.
func describeAndRead(t *testing.T, db *sql.DB, tbl string, skip map[string]bool) (shape, out []string) {
	t.Helper()
	q := `public."` + tbl + `"`
	rs, err := db.Query(`SELECT column_name, column_type FROM (DESCRIBE ` + q + `)`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rs.Next() {
		var n, ty string
		if err := rs.Scan(&n, &ty); err != nil {
			t.Fatal(err)
		}
		shape = append(shape, n+" "+ty)
		if !skip[n] {
			names = append(names, `"`+strings.ReplaceAll(n, `"`, `""`)+`"`)
		}
	}
	rs.Close()
	rows, err := db.Query(`SELECT ` + strings.Join(names, ", ") + ` FROM ` + q)
	if err != nil {
		t.Fatalf("%s: %v", tbl, err)
	}
	defer rows.Close()
	for rows.Next() {
		vals := make([]any, len(names))
		ptrs := make([]any, len(names))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%#v", vals))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", tbl, err)
	}
	sort.Strings(out)
	return shape, out
}
