package reconstruct

import (
	"context"
	"database/sql"
	"strings"
	"testing"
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

func compareStates(t *testing.T, db *sql.DB, cols, keys []string, buckets int) StateVerdict {
	t.Helper()
	v, err := CompareTableStates(context.Background(), db, "SELECT * FROM l", "SELECT * FROM r", cols, keys, buckets)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCompareTableStates_3681(t *testing.T) {
	type tc struct {
		name         string
		ddl          string // the column list of both tables
		left, right  string // VALUES bodies, "" for no rows
		cols, keys   []string
		match        bool
		reasonPrefix string
	}
	cases := []tc{
		{name: "both empty", ddl: "id INT, v VARCHAR", cols: []string{"id", "v"}, keys: []string{"id"}, match: true},
		{name: "one side empty", ddl: "id INT, v VARCHAR", left: "(1,'a')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the states hold 1 and 0 rows"},
		{name: "one equal row", ddl: "id INT, v VARCHAR", left: "(1,'a')", right: "(1,'a')", cols: []string{"id", "v"}, keys: []string{"id"}, match: true},
		{name: "same rows in another order", ddl: "id INT, v VARCHAR", left: "(1,'a'),(2,'b'),(3,'c')", right: "(3,'c'),(1,'a'),(2,'b')", cols: []string{"id", "v"}, keys: []string{"id"}, match: true},
		{name: "one value changed", ddl: "id INT, v VARCHAR", left: "(1,'a'),(2,'b')", right: "(1,'a'),(2,'B')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows (2) with different contents"},
		{name: "NULL is not empty", ddl: "id INT, v VARCHAR", left: "(1,NULL)", right: "(1,'')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "empty is not '0'", ddl: "id INT, v VARCHAR", left: "(1,'')", right: "(1,'0')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "column boundary", ddl: "id INT, a VARCHAR, b VARCHAR", left: "(1,'ab','c')", right: "(1,'a','bc')", cols: []string{"id", "a", "b"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "NULL moved between columns", ddl: "id INT, a VARCHAR, b VARCHAR", left: "(1,NULL,'x')", right: "(1,'x',NULL)", cols: []string{"id", "a", "b"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "a key twice on the right", ddl: "id INT, v VARCHAR", left: "(1,'a'),(2,'b')", right: "(1,'a'),(1,'a')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the right state holds a key more than once (2 rows, 1 distinct keys)"},
		{name: "a key twice on the left", ddl: "id INT, v VARCHAR", left: "(1,'a'),(1,'b')", right: "(1,'a'),(2,'b')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the left state holds a key more than once"},
		{name: "the same key twice on both sides", ddl: "id INT, v VARCHAR", left: "(1,'a'),(1,'a')", right: "(1,'a'),(1,'a')", cols: []string{"id", "v"}, keys: []string{"id"}, reasonPrefix: "the left state holds a key more than once"},
		{name: "composite key", ddl: "a INT, b VARCHAR, v INT", left: "(1,'x',1),(1,'y',2),(2,'x',3)", right: "(2,'x',3),(1,'y',2),(1,'x',1)", cols: []string{"a", "b", "v"}, keys: []string{"a", "b"}, match: true},
		{name: "composite key repeated", ddl: "a INT, b VARCHAR, v INT", left: "(1,'x',1),(1,'y',2)", right: "(1,'x',1),(1,'x',2)", cols: []string{"a", "b", "v"}, keys: []string{"a", "b"}, reasonPrefix: "the right state holds a key more than once"},
		{name: "text key case", ddl: "k VARCHAR, v INT", left: "('a',1)", right: "('A',1)", cols: []string{"k", "v"}, keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "text key composed and decomposed", ddl: "k VARCHAR, v INT", left: "('\u00e9',1)", right: "('e\u0301',1)", cols: []string{"k", "v"}, keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "text key trailing space", ddl: "k VARCHAR, v INT", left: "('a',1),('a ',2)", right: "('a',1),('a ',2)", cols: []string{"k", "v"}, keys: []string{"k"}, match: true},
		{name: "text key trailing space differs", ddl: "k VARCHAR, v INT", left: "('a ',1)", right: "('a',1)", cols: []string{"k", "v"}, keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "text key with pipe and backslash", ddl: "k VARCHAR, v INT", left: "('a|b',1),('a\\b',2)", right: "('a\\b',2),('a|b',1)", cols: []string{"k", "v"}, keys: []string{"k"}, match: true},
		{name: "varbinary trailing zero is data", ddl: "k BLOB, v INT", left: "('\\x01'::BLOB,1)", right: "('\\x01\\x00'::BLOB,1)", cols: []string{"k", "v"}, keys: []string{"k"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "decimal of one type", ddl: "id INT, d DECIMAL(38,30)", left: "(1,1.10)", right: "(1,1.1)", cols: []string{"id", "d"}, keys: []string{"id"}, match: true},
		{name: "decimal changed", ddl: "id INT, d DECIMAL(38,30)", left: "(1,1.10)", right: "(1,1.100000000000000000000000000001)", cols: []string{"id", "d"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "enum", ddl: "id INT, e ENUM('x','y')", left: "(1,'x'),(2,'y')", right: "(2,'y'),(1,'x')", cols: []string{"id", "e"}, keys: []string{"id"}, match: true},
		{name: "enum changed", ddl: "id INT, e ENUM('x','y')", left: "(1,'x')", right: "(1,'y')", cols: []string{"id", "e"}, keys: []string{"id"}, reasonPrefix: "the states hold the same number of rows"},
		{name: "names with a quote and a dot", ddl: `"i""d" INT, "a.b" VARCHAR`, left: "(1,'x')", right: "(1,'x')", cols: []string{`i"d`, "a.b"}, keys: []string{`i"d`}, match: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setup := []string{"CREATE TABLE l (" + c.ddl + ")", "CREATE TABLE r (" + c.ddl + ")"}
			if c.left != "" {
				setup = append(setup, "INSERT INTO l VALUES "+c.left)
			}
			if c.right != "" {
				setup = append(setup, "INSERT INTO r VALUES "+c.right)
			}
			db := stateDB(t, setup...)
			for _, buckets := range []int{1, 3} {
				v := compareStates(t, db, c.cols, c.keys, buckets)
				if v.Match != c.match || !strings.HasPrefix(v.Reason, c.reasonPrefix) {
					t.Fatalf("buckets %d: match %v reason %q, want match %v reason %q…\n left %+v\n right %+v",
						buckets, v.Match, v.Reason, c.match, c.reasonPrefix, v.Left, v.Right)
				}
			}
		})
	}
}

// Columns are hashed by name, so the order each side declares them in does
// not matter, and a relation with a column the caller did not name is
// measured over the named ones.
func TestCompareTableStatesColumnOrder_3681(t *testing.T) {
	db := stateDB(t,
		"CREATE TABLE l (id INT, a VARCHAR, b INT)",
		"CREATE TABLE r (b INT, extra INT, a VARCHAR, id INT)",
		"INSERT INTO l VALUES (1,'x',10),(2,'y',20)",
		"INSERT INTO r VALUES (20,7,'y',2),(10,8,'x',1)")
	if v := compareStates(t, db, []string{"b", "id", "a"}, []string{"id"}, 1); !v.Match {
		t.Fatalf("same rows in another column order: %+v", v)
	}
}

// The sum is what keeps two equal rows from cancelling: under an XOR the
// states {A, B, B} and {A, C, C} would measure the same.
func TestStateFingerprintSumsDoNotCancel_3681(t *testing.T) {
	db := stateDB(t,
		"CREATE TABLE l (id INT, v VARCHAR)", "CREATE TABLE r (id INT, v VARCHAR)",
		"INSERT INTO l VALUES (1,'a'),(2,'b'),(2,'b')",
		"INSERT INTO r VALUES (1,'a'),(3,'c'),(3,'c')")
	ctx := context.Background()
	cols, keys := []string{"id", "v"}, []string{"id"}
	l, err := stateFingerprint(ctx, db, "SELECT * FROM l", cols, keys, 1)
	if err != nil {
		t.Fatal(err)
	}
	r, err := stateFingerprint(ctx, db, "SELECT * FROM r", cols, keys, 1)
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

// The sum of the row hashes is exact: DuckDB sums UBIGINT into HUGEINT, so
// a large table cannot wrap it around.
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

// Counting the distinct keys in buckets gives the count in one pass.
func TestStateFingerprintBucketsCountTheSameKeys_3681(t *testing.T) {
	db := stateDB(t,
		"CREATE TABLE l AS SELECT i AS id, i % 7 AS g, 'v' || i AS v FROM range(100000) t(i)",
		"INSERT INTO l SELECT * FROM l WHERE id % 1000 = 0")
	ctx := context.Background()
	var want StateFingerprint
	for _, buckets := range []int{1, 2, 7, 64} {
		f, err := stateFingerprint(ctx, db, "SELECT * FROM l", []string{"g", "id", "v"}, []string{"id"}, buckets)
		if err != nil {
			t.Fatal(err)
		}
		if f.Rows != 100100 || f.Keys != 100000 {
			t.Fatalf("buckets %d: %+v, want 100100 rows and 100000 keys", buckets, f)
		}
		if buckets == 1 {
			want = f
		} else if f != want {
			t.Fatalf("buckets %d measured %+v, one bucket %+v", buckets, f, want)
		}
	}
}

func TestCompareTableStatesRefusesBadColumns_3681(t *testing.T) {
	db := stateDB(t, "CREATE TABLE l (id INT)", "CREATE TABLE r (id INT)")
	ctx := context.Background()
	for _, c := range []struct {
		name       string
		cols, keys []string
		want       string
	}{
		{"no columns", nil, []string{"id"}, "no columns"},
		{"no keys", []string{"id"}, nil, "no key columns"},
		{"a key that is not a column", []string{"id"}, []string{"ID"}, `key column "ID" is not a column`},
		{"a column twice", []string{"id", "id"}, []string{"id"}, `column "id" is listed twice`},
	} {
		if _, err := CompareTableStates(ctx, db, "SELECT * FROM l", "SELECT * FROM r", c.cols, c.keys, 1); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: %v, want an error saying %q", c.name, err, c.want)
		}
	}
	// A relation that does not have a named column is an error, never a
	// match over what it has.
	if _, err := CompareTableStates(ctx, db, "SELECT * FROM l", "SELECT * FROM r", []string{"id", "missing"}, []string{"id"}, 1); err == nil {
		t.Fatal("a column neither side has was measured without an error")
	}
}
