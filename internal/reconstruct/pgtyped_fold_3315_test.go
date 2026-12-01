package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The table of the typed-fold tests (#3315): a key, a column of each type a
// snapshot stores typed, and one that stays text.
var foldRel = baseline.PGRelation{OID: 33151, PrimaryKey: []string{"id"}, Columns: []baseline.PGColumn{
	{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
	{Name: "b", TypeOID: 16, TypeMod: -1, Type: "boolean", Ordinal: 2},
	{Name: "ts", TypeOID: 1114, TypeMod: -1, Type: "timestamp without time zone", Ordinal: 3},
	{Name: "tz", TypeOID: 1184, TypeMod: -1, Type: "timestamp with time zone", Ordinal: 4},
	{Name: "tm", TypeOID: 1083, TypeMod: -1, Type: "time without time zone", Ordinal: 5},
	{Name: "n", TypeOID: 1700, TypeMod: (12<<16 | 2) + 4, Type: "numeric(12,2)", Ordinal: 6},
	{Name: "d", TypeOID: 1082, TypeMod: -1, Type: "date", Ordinal: 7},
	{Name: "t", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 8},
}}

var foldCols = []string{"id", "b", "ts", "tz", "tm", "n", "d", "t"}

// foldNull is a NULL in a row of these tests.
const foldNull = "\x00NULL"

func foldRows() [][]string {
	return [][]string{
		{"1", "t", "2024-01-02 03:04:05.5", "2024-01-02 03:04:05+00", "12:00:00", "1.50", "2024-02-29", "a|b"},
		{"2", "f", "infinity", "-infinity", "00:00:00", "-0.05", "infinity", ""},
		{"3", foldNull, foldNull, foldNull, foldNull, foldNull, foldNull, foldNull},
		{"4", "t", "0001-01-01 00:00:00", "1880-01-01 00:00:00+00", "23:59:59.999999", "9999999999.99", "0001-01-01", `back\slash`},
		{"5", "f", "294247-01-10 04:00:54.775806", "1969-12-31 23:59:59.999999+00", "06:00:00.12", "0.00", "10000-01-01", "x"},
	}
}

func foldSplit(r []string) ([]string, []bool) {
	v := make([]string, len(r))
	n := make([]bool, len(r))
	for i, s := range r {
		if s == foldNull {
			n[i] = true
		} else {
			v[i] = s
		}
	}
	return v, n
}

// foldFooter is the footer the snapshot writes, plus md.
func foldFooter(t *testing.T, md map[string]string) map[string]string {
	t.Helper()
	shape, err := foldRel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{
		baseline.MetaKeySnapshotTimestamp: "2026-10-17T00:00:00Z",
		baseline.MetaKeyLSN:               strconv.FormatUint(0x500, 10),
		baseline.MetaKeyPGRelation:        shape,
		baseline.MetaKeyRenderGUCs:        baseline.RenderGUCsPinned,
		baseline.MetaKeyLockMode:          baseline.LockStampPGRepeatableRead,
		baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
	}
	for k, v := range md {
		out[k] = v
	}
	return out
}

// writeFoldBaseOld writes the table's file at path as a snapshot of the
// versions before integer keys were stored typed wrote it: the columns
// that version stored typed, the key id as text, under a list of version 2.
func writeFoldBaseOld(t *testing.T, path string, rows [][]string) {
	t.Helper()
	cols := baseline.PGTypedColumns(foldRel)
	delete(cols, "id")
	enc, err := baseline.EncodePGTypedList(cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(enc, `{"v":2,`) {
		t.Fatalf("the old list is written as %s", enc)
	}
	w, err := baseline.NewPGWriter(path, foldCols, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 2,
		Metadata: foldFooter(t, map[string]string{baseline.MetaKeyPGTypedColumns: enc})})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		v, n := foldSplit(r)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeFoldBase writes the table's file at path, every column as text or,
// typed, the columns a snapshot of this version stores typed, its integer
// key among them, with their footer key.
func writeFoldBase(t *testing.T, path string, typed bool, rows [][]string) {
	t.Helper()
	var w interface {
		WriteRow([]string, []bool) error
		Close() error
	}
	var err error
	if typed {
		cols := baseline.PGTypedColumns(foldRel)
		enc, eerr := baseline.EncodePGTypedFor(foldRel.PrimaryKey, cols)
		if eerr != nil {
			t.Fatal(eerr)
		}
		w, err = baseline.NewPGWriter(path, foldCols, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 2,
			Metadata: foldFooter(t, map[string]string{baseline.MetaKeyPGTypedColumns: enc})})
	} else {
		w, err = baseline.NewWriter(path, rawTextColumns(foldCols), baseline.WriterConfig{Compression: "none", RowGroupSize: 2, Metadata: foldFooter(t, nil)})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		v, n := foldSplit(r)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeFoldPair writes pair seq beside base: each change a key and its row,
// nil for a deleted key.
func writeFoldPair(t *testing.T, duck *sql.DB, base string, seq int, changes map[string][]string) (dead, rows string) {
	t.Helper()
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	at, err := pgdelta.BasePositionsOf(context.Background(), duck, base, []string{"id"}, keys)
	if err != nil {
		t.Fatal(err)
	}
	prev := ""
	if seq > 0 {
		prev = fmt.Sprintf("run-%d", seq-1)
	}
	dead, rows, _, err = pgdelta.WritePair(pgdelta.PairInput{
		BasePath: base, Seq: seq, Base: "base-1", Run: fmt.Sprintf("run-%d", seq), PrevRun: prev,
		Columns: foldCols, KeyColumns: []string{"id"}, Positions: at,
		Changes: func(yield func(pgdelta.Change) error) error {
			for _, k := range keys {
				c := pgdelta.Change{Key: k, Delete: changes[k] == nil}
				if !c.Delete {
					c.Values, c.Nulls = foldSplit(changes[k])
				}
				if err := yield(c); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("WritePair %d: %v", seq, err)
	}
	return dead, rows
}

// foldText is every row of the file at path, by its row number, each column
// as PostgreSQL's text, as every reader of text reads it.
func foldText(t *testing.T, duck *sql.DB, q string) []string {
	t.Helper()
	rows, err := duck.Query(q)
	if err != nil {
		t.Fatalf("%v\n%s", err, q)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(cols))
		for i, c := range cols {
			parts[i] = c + "=" + fmt.Sprint(vals[i])
		}
		sort.Strings(parts)
		out = append(out, strings.Join(parts, " "))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func fileText(t *testing.T, duck *sql.DB, path string) []string {
	t.Helper()
	return foldText(t, duck, "SELECT file_row_number AS bintrail_row, "+baseline.PGAllTextSQL("", "file_row_number")+
		" FROM read_parquet('"+path+"', file_row_number=true) ORDER BY file_row_number")
}

// fileSet is fileText without the row numbers, sorted.
func fileSet(t *testing.T, duck *sql.DB, path string) []string {
	t.Helper()
	out := foldText(t, duck, "SELECT "+baseline.PGAllTextSQL("")+" FROM read_parquet('"+path+"')")
	sort.Strings(out)
	return out
}

// stateSet is the rows a base and its chain leave, as text, sorted.
func stateSet(t *testing.T, duck *sql.DB, q string) []string {
	t.Helper()
	out := foldText(t, duck, q)
	sort.Strings(out)
	return out
}

func footerKey(t *testing.T, duck *sql.DB, path, key string) (string, bool) {
	t.Helper()
	var v sql.NullString
	err := duck.QueryRow("SELECT decode(value) FROM parquet_kv_metadata('" + path + "') WHERE decode(key) = '" + key + "'").Scan(&v)
	if err == sql.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	return v.String, true
}

var foldChanges = []map[string][]string{
	{"1": {"1", "f", "2000-01-01 00:00:00", "2000-01-01 00:00:00+00", "11:11:11", "2.50", "2000-01-01", "changed"},
		"2":  nil,
		"9":  {"9", "t", "infinity", "infinity", "01:02:03.000001", "-1.00", "-infinity", "new"},
		"10": {"10", foldNull, "1999-12-31 23:59:59.999", foldNull, foldNull, foldNull, foldNull, "nulls"}},
	{"9": nil, "4": {"4", "f", "2024-01-02 03:04:05", "2024-01-02 03:04:05.123+00", "00:00:00.5", "3.00", "2024-01-01", "again"}},
}

// The heart of the second slice of #3315: a fold writes a table typed, as a
// snapshot would, whether its base was text or typed. Folding a text base
// and a typed base with the same chain gives the same rows, at the same row
// numbers, as the text the chain leaves; the next pair, written on the
// folded file, names its rows right, and so does its key index.
func TestPGFoldWritesTyped(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	duck.SetMaxOpenConns(1)
	// A host whose zone is not UTC: the text of a timestamptz must not move.
	if _, err := duck.Exec("SET TimeZone = 'America/Bogota'"); err != nil {
		t.Fatal(err)
	}
	// The footer a fold writes: the snapshot's own, as a fold is given it.
	md := foldFooter(t, map[string]string{"k": "v"})
	// The base a fold starts from: text, typed as a snapshot of this
	// version writes it, or typed as one of the versions before (its key
	// as text, a list of version 2).
	const baseText, baseNew, baseOld = 0, 1, 2
	fold := func(kind int) (folded string, expect []string) {
		dir := t.TempDir()
		base := filepath.Join(dir, "public", "orders.parquet")
		if kind == baseOld {
			writeFoldBaseOld(t, base, foldRows())
		} else {
			writeFoldBase(t, base, kind == baseNew, foldRows())
		}
		var dead, rows []string
		for seq, c := range foldChanges {
			d, r := writeFoldPair(t, duck, base, seq, c)
			dead, rows = append(dead, d), append(rows, r)
		}
		expect = stateSet(t, duck, pgdelta.TextStateSQL(base, dead, rows))
		folded, total, err := pgFoldPairIntoFile(ctx, duck, base, dead, rows, ordersKey, filepath.Join(dir, "next", "public", "orders.parquet"), md)
		if err != nil {
			t.Fatalf("base %d: %v", kind, err)
		}
		if total != int64(len(expect)) {
			t.Fatalf("base %d: %d rows, want %d", kind, total, len(expect))
		}
		return folded, expect
	}
	fromText, expect := fold(baseText)
	fromTyped, expectTyped := fold(baseNew)
	// A base of a version before this one folds as well, into a file of
	// this version: its key typed, under a list of version 3.
	fromOld, expectOld := fold(baseOld)
	if !reflect.DeepEqual(expect, expectTyped) || !reflect.DeepEqual(expect, expectOld) {
		t.Fatalf("the chains leave other text:\n%s\n%s\n%s", strings.Join(expect, "\n"), strings.Join(expectTyped, "\n"), strings.Join(expectOld, "\n"))
	}
	for name, p := range map[string]string{"text base": fromText, "typed base": fromTyped, "base of a version before": fromOld} {
		requireRereadable(t, name, p, foldTypedList)
		if got, _ := footerKey(t, duck, p, "k"); got != "v" {
			t.Errorf("%s: the footer lost a key: %q", name, got)
		}
		var b, tz, tx string
		if err := duck.QueryRow("SELECT typeof(b), typeof(tz), typeof(t) FROM read_parquet('" + p + "') LIMIT 1").Scan(&b, &tz, &tx); err != nil || b != "BOOLEAN" || tz != "TIMESTAMP WITH TIME ZONE" || tx != "VARCHAR" {
			t.Errorf("%s: the fold holds b %s, tz %s, t %s (%v)", name, b, tz, tx, err)
		}
		var id string
		if err := duck.QueryRow("SELECT typeof(id) FROM read_parquet('" + p + "') LIMIT 1").Scan(&id); err != nil || id != "INTEGER" {
			t.Errorf("%s: the fold holds the key id as %s (%v)", name, id, err)
		}
		if got := fileSet(t, duck, p); !reflect.DeepEqual(got, expect) {
			t.Errorf("%s: the folded file reads otherwise than the chain left it:\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(expect, "\n"))
		}
	}

	// The same fold with typed columns off: text, at the same row numbers.
	t.Setenv(baseline.PGTypedDisableEnv, "0")
	asText, _ := fold(baseNew)
	t.Setenv(baseline.PGTypedDisableEnv, "")
	if _, ok := footerKey(t, duck, asText, baseline.MetaKeyPGTypedColumns); ok {
		t.Fatalf("BINTRAIL_PG_TYPED_COPY=0: the fold stores columns typed")
	}
	requireRereadable(t, "typed columns off", asText, "")
	if got := fileSet(t, duck, asText); !reflect.DeepEqual(got, expect) {
		t.Fatalf("the text fold reads otherwise:\n%s", strings.Join(got, "\n"))
	}

	// After the fold: the key index over the typed file finds every key at
	// the row the file holds it at, which a read of its key columns finds.
	// (The order a fold writes its rows in is the engine's, typed or not:
	// row numbers are the file's own, and each pair is written on the file
	// it is beside.)
	keys := []string{"1", "3", "4", "5", "10"}
	textAt := map[string]int64{}
	for _, line := range fileText(t, duck, fromTyped) {
		var row int64
		var id string
		for _, f := range strings.Split(line, " ") {
			if v, ok := strings.CutPrefix(f, "bintrail_row={"); ok {
				row, _ = strconv.ParseInt(v, 10, 64)
			}
			if v, ok := strings.CutPrefix(f, "id={"); ok {
				id = v
			}
		}
		for _, k := range keys {
			if id == k {
				textAt[k] = row
			}
		}
	}
	noIndexAt, err := pgdelta.BasePositionsOf(ctx, duck, fromTyped, []string{"id"}, keys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgdelta.BuildKeyIndex(ctx, fromTyped, []string{"id"}, duckdbutil.Tuning{}); err != nil {
		t.Fatalf("key index over the typed fold: %v", err)
	}
	before := pgdelta.KeyIndexLookups()
	indexAt, err := pgdelta.BasePositionsOf(ctx, duck, fromTyped, []string{"id"}, keys)
	if err != nil {
		t.Fatal(err)
	}
	if pgdelta.KeyIndexLookups() == before {
		t.Fatal("the key index over the typed fold was not used")
	}
	if !reflect.DeepEqual(textAt, noIndexAt) || !reflect.DeepEqual(textAt, indexAt) || len(textAt) != len(keys) {
		t.Fatalf("positions: in the file %v, by its key columns %v, by its index %v", textAt, noIndexAt, indexAt)
	}

	// The next pair, written on each folded file: its .pgdead names the
	// same rows of both, and the two read alike.
	next := map[string][]string{"3": nil, "5": {"5", "t", "2030-01-01 00:00:00", "2030-01-01 00:00:00+00", "13:00:00", "5.55", "2030-01-01", "next"},
		"11": {"11", "f", foldNull, foldNull, "02:00:00", foldNull, foldNull, "eleven"}}
	var after [2][]string
	for i, p := range []string{asText, fromTyped} {
		dir := t.TempDir()
		base := filepath.Join(dir, "public", "orders.parquet")
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(base), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(base, data, 0o644); err != nil {
			t.Fatal(err)
		}
		d, r := writeFoldPair(t, duck, base, 0, next)
		deadRows, err := pgdelta.ReadDead(ctx, duck, d)
		if err != nil {
			t.Fatal(err)
		}
		// The rows it takes away are the keys it names, in this file.
		var deadKeys []string
		for _, row := range deadRows {
			var id string
			if err := duck.QueryRow("SELECT "+baseline.PGTextSQL("id")+" FROM read_parquet('"+base+"', file_row_number=true) WHERE file_row_number = ?", row).Scan(&id); err != nil {
				t.Fatal(err)
			}
			deadKeys = append(deadKeys, id)
		}
		sort.Strings(deadKeys)
		after[i] = append([]string{fmt.Sprint(deadKeys)}, foldText(t, duck, pgdelta.TextStateSQL(base, []string{d}, []string{r}))...)
		sort.Strings(after[i][1:])
	}
	if !reflect.DeepEqual(after[0], after[1]) || after[0][0] != "[3 5]" {
		t.Fatalf("a pair over the folded files:\ntext  %v\ntyped %v", after[0], after[1])
	}
}

// A chain that leaves a value no typed column holds with the same text (the
// time 24:00:00, a timestamp before the common era) is folded as text, as a
// snapshot of that table would be written; its rows are the chain's.
func TestPGFoldOfAnUntypableValueIsText(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	md := map[string]string{baseline.MetaKeyPGRelation: foldFooter(t, nil)[baseline.MetaKeyPGRelation]}
	for name, row := range map[string][]string{
		"24:00:00": {"1", "t", "2024-01-02 03:04:05", "2024-01-02 03:04:05+00", "24:00:00", "1.00", "2024-01-01", "x"},
		"BC":       {"1", "t", "0044-03-15 00:00:00 BC", "2024-01-02 03:04:05+00", "01:00:00", "1.00", "2024-01-01", "x"},
		"past":     {"1", "t", "294276-12-31 23:59:59", "2024-01-02 03:04:05+00", "01:00:00", "1.00", "2024-01-01", "x"},
	} {
		dir := t.TempDir()
		base := filepath.Join(dir, "public", "orders.parquet")
		writeFoldBase(t, base, true, foldRows())
		d, r := writeFoldPair(t, duck, base, 0, map[string][]string{"1": row})
		expect := stateSet(t, duck, pgdelta.TextStateSQL(base, []string{d}, []string{r}))
		folded, _, err := pgFoldPairIntoFile(ctx, duck, base, []string{d}, []string{r}, ordersKey, filepath.Join(dir, "next", "public", "orders.parquet"), md)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if v, ok := footerKey(t, duck, folded, baseline.MetaKeyPGTypedColumns); ok {
			t.Errorf("%s: folded typed (%s)", name, v)
		}
		if got := fileSet(t, duck, folded); !reflect.DeepEqual(got, expect) {
			t.Errorf("%s: the text fold reads otherwise:\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(expect, "\n"))
		}
	}
}

// The merge (a table written in full from its file and every change since)
// writes a PostgreSQL table typed too, from a text or a typed file alike,
// with the same rows as with typed columns off, and its key index.
func TestMergeBaselineIntoParquet_PGTyped(t *testing.T) {
	str := func(s string) any { return s }
	// The base is written as text, typed as a snapshot of this version
	// writes it, typed with its integer key under a list written by hand,
	// or typed as a version before this one wrote it (key as text, v2).
	const textBase, typedBase, keyTypedBase, oldBase = 0, 1, 2, 3
	run := func(base int, changes map[string]*query.ResultRow) string {
		t.Helper()
		src := filepath.Join(t.TempDir(), "public", "orders.parquet")
		switch base {
		case keyTypedBase:
			writeFoldBaseKeyTyped(t, src, foldRows())
		case oldBase:
			writeFoldBaseOld(t, src, foldRows())
		default:
			writeFoldBase(t, src, base == typedBase, foldRows())
		}
		srcMeta, err := baseline.ReadParquetMetadata(src)
		if err != nil {
			t.Fatal(err)
		}
		snapDir := t.TempDir()
		at := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
		in := mergeInput{LocalBaselinePath: src, Schema: "public", Table: "orders", PKCols: pgPK(), Changes: changes,
			SnapshotDir: snapDir, SnapshotAt: at, PG: true, PGCutLSN: 0x1000, PGDeltaSince: at.Add(-time.Hour),
			SourceBaseline: baselineMeta{Path: src, Time: at.Add(-12 * time.Hour), Metadata: srcMeta}}
		if err := mergeBaselineIntoParquet(context.Background(), in, &TableReport{Schema: "public", Table: "orders"}); err != nil {
			t.Fatalf("base %d: %v", base, err)
		}
		return filepath.Join(snapDir, "public", "orders.parquet")
	}
	changes := func(tm string) map[string]*query.ResultRow {
		return map[string]*query.ResultRow{
			"1": {EventType: event.EventUpdate, PKValues: "1", RowAfter: map[string]any{"id": str("1"), "b": str("f"), "ts": str("2000-01-01 00:00:00"),
				"tz": str("2000-01-01 00:00:00+00"), "tm": str(tm), "n": str("2.50"), "d": str("2000-01-01"), "t": str("changed")}},
			"2": {EventType: event.EventDelete, PKValues: "2"},
			"9": {EventType: event.EventInsert, PKValues: "9", RowAfter: map[string]any{"id": str("9"), "b": str("t"), "ts": str("infinity"),
				"tz": str("-infinity"), "tm": str("00:00:00.5"), "n": nil, "d": str("infinity"), "t": str("new")}},
		}
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	sorted := func(p string) []string {
		rows := foldText(t, duck, "SELECT "+baseline.PGAllTextSQL("")+" FROM read_parquet('"+p+"')")
		sort.Strings(rows)
		return rows
	}
	fromText, fromTyped, fromKeyTyped := run(textBase, changes("11:11:11")), run(typedBase, changes("11:11:11")), run(keyTypedBase, changes("11:11:11"))
	fromOld := run(oldBase, changes("11:11:11"))
	t.Setenv(baseline.PGTypedDisableEnv, "off")
	asText := run(typedBase, changes("11:11:11"))
	t.Setenv(baseline.PGTypedDisableEnv, "")
	if _, ok := footerKey(t, duck, asText, baseline.MetaKeyPGTypedColumns); ok {
		t.Fatal("typed columns off: the merge stores columns typed")
	}
	requireRereadable(t, "typed columns off", asText, "")
	want := sorted(asText)
	// Five rows, 2 deleted, 9 inserted: five keys, each once.
	if len(want) != 5 {
		t.Fatalf("the merge leaves %d rows, want 5:\n%s", len(want), strings.Join(want, "\n"))
	}
	for name, p := range map[string]string{"text base": fromText, "typed base": fromTyped, "key typed base": fromKeyTyped, "base of a version before": fromOld} {
		requireRereadable(t, name, p, foldTypedList)
		if got, ok := footerKey(t, duck, p, baseline.MetaKeyPGRelation); !ok || got != foldFooter(t, nil)[baseline.MetaKeyPGRelation] {
			t.Errorf("%s: the merge lost the table's shape", name)
		}
		if got := sorted(p); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the merge reads otherwise:\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		if _, err := os.Stat(pgdelta.KeyIndexPath(p)); err != nil {
			t.Errorf("%s: no key index beside the typed file: %v", name, err)
		}
		at, err := pgdelta.BasePositionsOf(context.Background(), duck, p, []string{"id"}, []string{"1", "9"})
		if err != nil || len(at) != 2 {
			t.Errorf("%s: positions %v, %v", name, at, err)
		}
		for key, row := range at {
			var id string
			if err := duck.QueryRow("SELECT "+baseline.PGTextSQL("id")+" FROM read_parquet('"+p+"', file_row_number=true) WHERE file_row_number = ?", row).Scan(&id); err != nil || id != key {
				t.Errorf("%s: key %s at row %d, which holds %q (%v)", name, key, row, id, err)
			}
		}
	}
	// A change no typed column holds: the table is written as text.
	odd := run(typedBase, changes("24:00:00"))
	if _, ok := footerKey(t, duck, odd, baseline.MetaKeyPGTypedColumns); ok {
		t.Fatal("24:00:00: the merge stores columns typed")
	}
	if rows := sorted(odd); len(rows) != len(want) || !strings.Contains(strings.Join(rows, "\n"), "{24:00:00 true}") {
		t.Fatalf("24:00:00: %v", rows)
	}
}

// A table file whose name holds a pattern's characters is read as itself,
// not with the files the pattern would match: retyping or*ders beside
// orders keeps or*ders' rows alone.
func TestPGRetypeFileReadsItsOwnFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "public")
	orders := filepath.Join(dir, "orders.parquet")
	odd := filepath.Join(dir, "or*ders.parquet")
	writeFoldBase(t, orders, false, foldRows())
	writeFoldBase(t, odd, false, foldRows()[:2])
	shape := foldFooter(t, nil)[baseline.MetaKeyPGRelation]
	ok, _, err := pgRetypeFile(context.Background(), odd, shape, duckdbutil.Tuning{})
	if err != nil || !ok {
		t.Fatalf("retype: %v %v", ok, err)
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	var n int
	if err := duck.QueryRow("SELECT count(*) FROM read_parquet('" + pgdelta.GlobLiteral(odd) + "')").Scan(&n); err != nil || n != 2 {
		t.Fatalf("or*ders holds %d rows (%v), want 2", n, err)
	}
	if _, ok := footerKey(t, duck, pgdelta.GlobLiteral(orders), baseline.MetaKeyPGTypedColumns); ok {
		t.Fatal("orders was written too")
	}
}

// A file whose footer records another shape than the fold's is refused,
// and left as it is: the merge then publishes it as text.
func TestPGRetypeFileRefusesAnotherShape(t *testing.T) {
	path := filepath.Join(t.TempDir(), "public", "orders.parquet")
	writeFoldBase(t, path, false, foldRows())
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	other := foldRel
	other.OID++
	shape, _ := other.Encode()
	if ok, _, err := pgRetypeFile(context.Background(), path, shape, duckdbutil.Tuning{}); err == nil || ok {
		t.Fatalf("another shape: %v %v", ok, err)
	}
	if after, _ := os.ReadFile(path); string(after) != string(before) {
		t.Fatal("the refused file was changed")
	}
}

// Only the error the engine raises for an untypable value reads as one: an
// error that quotes the statement, which holds the mark too, is another.
func TestIsPGNotTyped(t *testing.T) {
	if isPGNotTyped(fmt.Errorf("Binder Error: no function\n\nLINE 1: ... error('%s') ...", baseline.PGNotTypedMark)) {
		t.Fatal("an error quoting the statement reads as an untypable value")
	}
	if !isPGNotTyped(fmt.Errorf("fold: Invalid Input Error: %s", baseline.PGNotTypedMark)) || isPGNotTyped(nil) {
		t.Fatal("the engine's own error is not read as an untypable value")
	}
}
