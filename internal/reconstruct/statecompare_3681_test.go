package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/query"
)

// stateDB opens an in-memory DuckDB and runs setup in it.
func stateDB(t *testing.T, setup ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	// One connection: the tables setup creates live in it.
	db.SetMaxOpenConns(1)
	for _, s := range setup {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	return db
}

func compareStates(t *testing.T, db *sql.DB, keys []string) StateVerdict {
	t.Helper()
	v, err := CompareTableStates(context.Background(), db, "SELECT * FROM l", "SELECT * FROM r", keys)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCompareTableStates_3681(t *testing.T) {
	type tc struct {
		name         string
		ddl          string // the column list of both tables
		rddl         string // the right table's, when it differs
		left, right  string // VALUES bodies, "" for no rows
		keys         []string
		match        bool
		reasonPrefix string
	}
	id := []string{"id"}
	cases := []tc{
		{name: "both empty", ddl: "id INT, v VARCHAR", keys: id, match: true},
		{name: "one side empty", ddl: "id INT, v VARCHAR", left: "(1,'a')", keys: id, reasonPrefix: "the states hold 1 and 0 rows"},
		{name: "one equal row", ddl: "id INT, v VARCHAR", left: "(1,'a')", right: "(1,'a')", keys: id, match: true},
		{name: "same rows in another order", ddl: "id INT, v VARCHAR", left: "(1,'a'),(2,'b'),(3,'c')", right: "(3,'c'),(1,'a'),(2,'b')", keys: id, match: true},
		{name: "one value changed", ddl: "id INT, v VARCHAR", left: "(1,'a'),(2,'b')", right: "(1,'a'),(2,'B')", keys: id, reasonPrefix: "the states hold the same number of rows (2) with different contents"},
		{name: "NULL is not empty", ddl: "id INT, v VARCHAR", left: "(1,NULL)", right: "(1,'')", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "empty is not '0'", ddl: "id INT, v VARCHAR", left: "(1,'')", right: "(1,'0')", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "column boundary", ddl: "id INT, a VARCHAR, b VARCHAR", left: "(1,'ab','c')", right: "(1,'a','bc')", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "NULL moved between columns", ddl: "id INT, a VARCHAR, b VARCHAR", left: "(1,NULL,'x')", right: "(1,'x',NULL)", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "a key twice on the right", ddl: "id INT, v VARCHAR", left: "(1,'a'),(2,'b')", right: "(1,'a'),(1,'a')", keys: id, reasonPrefix: "the right state holds a key more than once (2 rows, 1 distinct keys)"},
		{name: "a key twice on the left", ddl: "id INT, v VARCHAR", left: "(1,'a'),(1,'b')", right: "(1,'a'),(2,'b')", keys: id, reasonPrefix: "the left state holds a key more than once"},
		{name: "the same key twice on both sides", ddl: "id INT, v VARCHAR", left: "(1,'a'),(1,'a')", right: "(1,'a'),(1,'a')", keys: id, reasonPrefix: "the left state holds a key more than once"},
		{name: "composite key", ddl: "a INT, b VARCHAR, v INT", left: "(1,'x',1),(1,'y',2),(2,'x',3)", right: "(2,'x',3),(1,'y',2),(1,'x',1)", keys: []string{"a", "b"}, match: true},
		{name: "composite key repeated", ddl: "a INT, b VARCHAR, v INT", left: "(1,'x',1),(1,'y',2)", right: "(1,'x',1),(1,'x',2)", keys: []string{"a", "b"}, reasonPrefix: "the right state holds a key more than once"},
		{name: "text key case", ddl: "k VARCHAR, v INT", left: "('a',1)", right: "('A',1)", keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "text key composed and decomposed", ddl: "k VARCHAR, v INT", left: "('\u00e9',1)", right: "('e\u0301',1)", keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "text keys that differ by a trailing space", ddl: "k VARCHAR, v INT", left: "('a',1),('a ',2)", right: "('a ',2),('a',1)", keys: []string{"k"}, match: true},
		{name: "text key trailing space differs", ddl: "k VARCHAR, v INT", left: "('a ',1)", right: "('a',1)", keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "text key with pipe and backslash", ddl: "k VARCHAR, v INT", left: "('a|b',1),('a\\b',2)", right: "('a\\b',2),('a|b',1)", keys: []string{"k"}, match: true},
		{name: "blob trailing zero is data", ddl: "k BLOB, v INT", left: "('\\x01'::BLOB,1)", right: "('\\x01\\x00'::BLOB,1)", keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "decimal text is compared as text", ddl: "id INT, d VARCHAR", left: "(1,'1.10')", right: "(1,'1.1')", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "decimal of one type", ddl: "id INT, d DECIMAL(38,30)", left: "(1,1.10)", right: "(1,1.1)", keys: id, match: true},
		{name: "decimal changed in its last digit", ddl: "id INT, d DECIMAL(38,30)", left: "(1,1.10)", right: "(1,1.100000000000000000000000000001)", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "enum changed", ddl: "id INT, e ENUM('x','y')", left: "(1,'x')", right: "(1,'y')", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "names with a quote, a dot and reserved words", ddl: `"i""d" INT, "a.b" VARCHAR, "select" INT, "order" INT`, left: "(1,'x',2,3)", right: "(1,'x',2,3)", keys: []string{`i"d`}, match: true},
		{name: "reserved word changed", ddl: `id INT, "select" INT`, left: "(1,2)", right: "(1,3)", keys: id, reasonPrefix: "the states hold the same number of rows"},
		{name: "a key named like the alias is the column", ddl: "bintrail_state VARCHAR, v INT", left: "('k',1),('j',2)", right: "('k',1),('k',2)", keys: []string{"bintrail_state"}, reasonPrefix: "the right state holds a key more than once (2 rows, 1 distinct keys)"},
		{name: "column names that differ by case", ddl: "id INT, v INT", rddl: `id INT, "V" INT`, left: "(1,2)", right: "(1,2)", keys: id, reasonPrefix: "the states have different columns: id INTEGER, v INTEGER against V INTEGER, id INTEGER"},
		{name: "columns in another order", ddl: "id INT, a VARCHAR, b INT", rddl: "b INT, a VARCHAR, id INT", left: "(1,'x',10),(2,'y',20)", right: "(20,'y',2),(10,'x',1)", keys: id, match: true},
		{name: "an extra column", ddl: "id INT, a VARCHAR", rddl: "id INT, a VARCHAR, extra INT", left: "(1,'x')", right: "(1,'x',NULL)", keys: id, reasonPrefix: "the states have different columns: a VARCHAR, id INTEGER against a VARCHAR, extra INTEGER, id INTEGER"},
		{name: "a missing column", ddl: "id INT, a VARCHAR", rddl: "id INT", left: "(1,NULL)", right: "(1)", keys: id, reasonPrefix: "the states have different columns"},
		{name: "a column of another type with the same values", ddl: "id INT, n INT", rddl: "id INT, n BIGINT", left: "(1,5)", right: "(1,5)", keys: id, reasonPrefix: "the states have different columns: id INTEGER, n INTEGER against id INTEGER, n BIGINT"},
		{name: "text against bytes", ddl: "id INT, b VARCHAR", rddl: "id INT, b BLOB", left: "(1,'ab')", right: "(1,'ab'::BLOB)", keys: id, reasonPrefix: "the states have different columns"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rddl := c.rddl
			if rddl == "" {
				rddl = c.ddl
			}
			setup := []string{"CREATE TABLE l (" + c.ddl + ")", "CREATE TABLE r (" + rddl + ")"}
			if c.left != "" {
				setup = append(setup, "INSERT INTO l VALUES "+c.left)
			}
			if c.right != "" {
				setup = append(setup, "INSERT INTO r VALUES "+c.right)
			}
			v := compareStates(t, stateDB(t, setup...), c.keys)
			if v.Match != c.match || !strings.HasPrefix(v.Reason, c.reasonPrefix) {
				t.Fatalf("match %v reason %q, want match %v reason %q…\n left %+v\n right %+v",
					v.Match, v.Reason, c.match, c.reasonPrefix, v.Left, v.Right)
			}
		})
	}
}

// The verdict alone, over made-up fingerprints: a difference in either sum
// is a difference (no data can be made to collide one 64-bit hash), and the
// checks run in the order of their reasons.
func TestStateVerdict_3681(t *testing.T) {
	cols := []string{"id INTEGER"}
	same := StateFingerprint{Columns: cols, Rows: 2, Keys: 2, Sum: "10", SaltedSum: "20"}
	for _, c := range []struct {
		name string
		l, r StateFingerprint
		want string
	}{
		{"equal", same, same, ""},
		{"only the salted sum differs", same, StateFingerprint{Columns: cols, Rows: 2, Keys: 2, Sum: "10", SaltedSum: "21"}, "the states hold the same number of rows (2) with different contents"},
		{"only the sum differs", same, StateFingerprint{Columns: cols, Rows: 2, Keys: 2, Sum: "11", SaltedSum: "20"}, "the states hold the same number of rows (2) with different contents"},
		{"a key twice on both sides names the left", StateFingerprint{Columns: cols, Rows: 2, Keys: 1}, StateFingerprint{Columns: cols, Rows: 3, Keys: 1}, "the left state holds a key more than once (2 rows, 1 distinct keys)"},
		{"columns before keys", StateFingerprint{Columns: cols, Rows: 2, Keys: 1}, StateFingerprint{Columns: []string{"id BIGINT"}, Rows: 2, Keys: 2}, "the states have different columns: id INTEGER against id BIGINT"},
		{"rows", same, StateFingerprint{Columns: cols, Rows: 3, Keys: 3, Sum: "10", SaltedSum: "20"}, "the states hold 2 and 3 rows"},
	} {
		match, reason := stateVerdict(c.l, c.r)
		if match != (c.want == "") || reason != c.want {
			t.Errorf("%s: match %v reason %q, want %q", c.name, match, reason, c.want)
		}
	}
}

// The sum is what keeps two equal rows from cancelling: under an XOR the
// states {A, B, B} and {A, C, C} would measure the same. And the salted hash
// is a second hash, not the first one again.
func TestStateFingerprintSumsDoNotCancel_3681(t *testing.T) {
	db := stateDB(t,
		"CREATE TABLE l (id INT, v VARCHAR)", "CREATE TABLE r (id INT, v VARCHAR)",
		"INSERT INTO l VALUES (1,'a'),(2,'b'),(2,'b')",
		"INSERT INTO r VALUES (1,'a'),(3,'c'),(3,'c')")
	ctx := context.Background()
	l, err := stateFingerprint(ctx, db, "SELECT * FROM l", []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	r, err := stateFingerprint(ctx, db, "SELECT * FROM r", []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if l.Sum == r.Sum || l.SaltedSum == r.SaltedSum {
		t.Fatalf("a repeated row cancelled: left %+v right %+v", l, r)
	}
	if l.Sum == l.SaltedSum {
		t.Fatalf("the salted hash is the same hash: %+v", l)
	}
}

// The code relies on DuckDB summing the 64-bit row hashes into a 128-bit
// integer, so a large table cannot wrap the sum around. This pins that.
func TestStateFingerprintSumIsHugeint_3681(t *testing.T) {
	db := stateDB(t)
	var typ string
	if err := db.QueryRow("SELECT typeof(sum(hash(ROW(1, 'a'))))").Scan(&typ); err != nil {
		t.Fatal(err)
	}
	if typ != "HUGEINT" {
		t.Fatalf("the sum of row hashes is %s, not HUGEINT: it could wrap", typ)
	}
}

func TestStateFingerprintCountsKeys_3681(t *testing.T) {
	db := stateDB(t,
		"CREATE TABLE l AS SELECT i AS id, i % 7 AS g, 'v' || i AS v FROM range(100000) t(i)",
		"INSERT INTO l SELECT * FROM l WHERE id % 1000 = 0")
	f, err := stateFingerprint(context.Background(), db, "SELECT * FROM l", []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if f.Rows != 100100 || f.Keys != 100000 {
		t.Fatalf("%+v, want 100100 rows and 100000 keys", f)
	}
	g, err := stateFingerprint(context.Background(), db, "SELECT * FROM l", []string{"g", "id"})
	if err != nil {
		t.Fatal(err)
	}
	if g.Keys != 100000 {
		t.Fatalf("a composite key counted %d keys, want 100000", g.Keys)
	}
}

func TestCompareTableStatesRefuses_3681(t *testing.T) {
	db := stateDB(t, "CREATE TABLE l (id INT)", "CREATE TABLE r (id INT)")
	ctx := context.Background()
	for _, c := range []struct {
		name        string
		left, right string
		keys        []string
		want        string
	}{
		{"no keys", "SELECT * FROM l", "SELECT * FROM r", nil, "no key columns"},
		{"a key that is not a column", "SELECT * FROM l", "SELECT * FROM r", []string{"other"}, `key column "other" is not a column of the state`},
		{"a key named in another case", "SELECT * FROM l", "SELECT * FROM r", []string{"ID"}, `key column "ID" is not a column of the state`},
		{"a key the right side lacks", "SELECT * FROM l", "SELECT 1 AS other", []string{"id"}, "measure the right state"},
		{"a relation that does not bind", "SELECT * FROM l", "SELECT * FROM missing", []string{"id"}, "measure the right state"},
	} {
		if _, err := CompareTableStates(ctx, db, c.left, c.right, c.keys); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error saying %q", c.name, err, c.want)
		}
	}
}

// The comparator over the states it exists for: the base with a real delta
// chain beside it, read through baseWithChainSQL, against the file a rewrite
// writes from it (materializeBaseWithDelta), and against three broken
// versions of that file.
func TestCompareTableStatesOverARealChain_3681(t *testing.T) {
	noCompaction(t)
	rows, nulls := zooRows()
	src := writeZooBaseline(t, rows, nulls)
	root := t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	cut := func(pos uint64) *query.BinlogPos { return &query.BinlogPos{File: "binlog.000007", Pos: pos} }
	first, _, err := deltaWindow(t, root, src, t0, changeMap(ins(9, "nine"), upd(1, "one-v2")), t0.Add(time.Minute), cut(100), nil)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := deltaWindow(t, root, first, t0.Add(time.Minute), changeMap(upd(9, "nine-v2"), del(2), ins(10, "ten"), upd(1, "one-v3")), t0.Add(2*time.Minute), cut(200), nil)
	if err != nil {
		t.Fatal(err)
	}
	bmeta, err := baseline.ReadParquetMetadata(second)
	if err != nil {
		t.Fatal(err)
	}
	d, err := readTableDelta(context.Background(), second, bmeta)
	if err != nil || d == nil || len(d.Chain.Files) < 2 {
		t.Fatalf("no chain of two pairs beside %s: %v %+v", second, err, d)
	}
	rewritten, cleanup, err := materializeBaseWithDelta(context.Background(), second, d, duckdbutil.Tuning{}, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)

	db := stateDB(t)
	lit := func(p string) string { return "'" + strings.ReplaceAll(p, "'", "''") + "'" }
	left := baseWithChainSQL(second, d)
	keys := []string{"id"}
	v, err := CompareTableStates(context.Background(), db, left, "SELECT * FROM read_parquet("+lit(rewritten)+")", keys)
	if err != nil {
		t.Fatal(err)
	}
	if !v.Match {
		t.Fatalf("the rewrite of a chain against the chain: %+v", v)
	}
	// Both pairs were applied: the second pair's changes are in the state,
	// so the match is over the chain and not over its first pair.
	got, err := db.Query("SELECT CAST(id AS BIGINT), coalesce(name, '<null>') FROM (" + left + ") ORDER BY 1")
	if err != nil {
		t.Fatal(err)
	}
	var state []string
	for got.Next() {
		var id int64
		var name string
		if err := got.Scan(&id, &name); err != nil {
			t.Fatal(err)
		}
		state = append(state, fmt.Sprintf("%d=%s", id, name))
	}
	got.Close()
	if want := "1=one-v3 3=<null> 9=nine-v2 10=ten"; strings.Join(state, " ") != want {
		t.Fatalf("the state of the chain is %q, want %q", strings.Join(state, " "), want)
	}
	// The likeliest wrong rewrite: the base with no chain applied.
	if v, err := CompareTableStates(context.Background(), db, left, "SELECT * FROM read_parquet("+lit(second)+")", keys); err != nil || v.Match || v.Reason != "the states hold 4 and 3 rows" {
		t.Fatalf("the base alone against its chain: %v %+v", err, v)
	}

	broken := func(name, sel string) string {
		p := rewritten + "." + name + ".parquet"
		if _, err := db.Exec(fmt.Sprintf("COPY (%s) TO %s (FORMAT PARQUET)", fmt.Sprintf(sel, "read_parquet("+lit(rewritten)+")"), lit(p))); err != nil {
			t.Fatal(err)
		}
		return "SELECT * FROM read_parquet(" + lit(p) + ")"
	}
	for _, c := range []struct{ name, sel, want string }{
		{"a row dropped", "SELECT * FROM %s WHERE id <> 9", "the states hold 4 and 3 rows"},
		{"a row repeated", "SELECT * FROM %[1]s UNION ALL SELECT * FROM %[1]s WHERE id = 9", "the right state holds a key more than once (5 rows, 4 distinct keys)"},
		{"a value changed", "SELECT * REPLACE (CASE WHEN id = 9 THEN 'nine-v1' ELSE name END AS name) FROM %s", "the states hold the same number of rows (4) with different contents"},
		{"a column added", "SELECT *, 0 AS extra FROM %s", "the states have different columns"},
	} {
		v, err := CompareTableStates(context.Background(), db, left, broken(strings.ReplaceAll(c.name, " ", "-"), c.sel), keys)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if v.Match || !strings.HasPrefix(v.Reason, c.want) {
			t.Errorf("%s: match %v reason %q, want %q", c.name, v.Match, v.Reason, c.want)
		}
	}
}
