package shim

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #3973: AS goes before an alias of a select list and nowhere else. Most of
// what stays as written here is a word the copy or MySQL reads as something
// else than an alias.
func TestAliasesWithAS_3973(t *testing.T) {
	for stmt, want := range map[string]string{
		"SELECT SUM(s_acctbal) value FROM supplier": "SELECT SUM(s_acctbal) AS value FROM supplier",
		"SELECT x value":  "SELECT x AS value",
		"SELECT 1 value;": "SELECT 1 AS value;",
		"SELECT DISTINCT x\n  value, t.y name FROM t":                  "SELECT DISTINCT x\n  AS value, t.y AS name FROM t",
		"SELECT 'a' type, \"b\" year, ? month FROM t":                  "SELECT 'a' AS type, \"b\" AS year, ? AS month FROM t",
		"SELECT `a` type FROM t":                                       "SELECT `a` AS type FROM t",
		"SELECT x /* c */ value -- d\nFROM t":                          "SELECT x /* c */ AS value -- d\nFROM t",
		"SELECT x AS value, y name FROM t":                             "SELECT x AS value, y AS name FROM t",
		"SELECT SUM(x) OVER (ORDER BY y) value FROM t":                 "SELECT SUM(x) OVER (ORDER BY y) AS value FROM t",
		"SELECT SUM(x) OVER w value FROM t":                            "SELECT SUM(x) OVER w AS value FROM t",
		"SELECT CASE WHEN a THEN b END value FROM t":                   "SELECT CASE WHEN a THEN b END AS value FROM t",
		"SELECT CASE WHEN a THEN b END end FROM t":                     "SELECT CASE WHEN a THEN b END AS end FROM t",
		"SELECT x end FROM t":                                          "SELECT x AS end FROM t",
		"SELECT d + INTERVAL 1 DAY day FROM t":                         "SELECT d + INTERVAL 1 DAY AS day FROM t",
		"SELECT d + INTERVAL a * 2 DAY, x day FROM t":                  "SELECT d + INTERVAL a * 2 DAY, x AS day FROM t",
		"SELECT x IS NULL value, NOT y name FROM t":                    "SELECT x IS NULL AS value, NOT y AS name FROM t",
		"SELECT (SELECT MAX(y) value FROM u) name":                     "SELECT (SELECT MAX(y) AS value FROM u) AS name",
		"SELECT a FROM (SELECT x value, 1 name) d":                     "SELECT a FROM (SELECT x AS value, 1 AS name) d",
		"WITH c AS (SELECT x value FROM t) SELECT value FROM c":        "WITH c AS (SELECT x AS value FROM t) SELECT value FROM c",
		"SELECT x value UNION ALL SELECT y name FROM t ORDER BY value": "SELECT x AS value UNION ALL SELECT y AS name FROM t ORDER BY value",
		"SELECT x value EXCEPT SELECT y name":                          "SELECT x AS value EXCEPT SELECT y AS name",
		"(SELECT x value) UNION (SELECT 2 value)":                      "(SELECT x AS value) UNION (SELECT 2 AS value)",
		"SELECT x FROM t WHERE y > (SELECT SUM(z) value FROM t)":       "SELECT x FROM t WHERE y > (SELECT SUM(z) AS value FROM t)",

		"SELECT value, t.value, DISTINCT value FROM t":      "",
		"SELECT DISTINCT value FROM t":                      "",
		"SELECT SQL_NO_CACHE value FROM t":                  "",
		"SELECT CASE WHEN a THEN b END FROM t":              "",
		"SELECT d + INTERVAL 1 DAY, d - INTERVAL (n) MONTH": "",
		"SELECT d + INTERVAL '1' DAY FROM t":                "",
		"SELECT x + value, x DIV value, NOT value FROM t":   "",
		"SELECT x IS NULL, x IS NOT NULL, x LIKE name":      "",
		"SELECT SUM(x) OVER value FROM t":                   "",
		"SELECT x ILIKE name, x SIMILAR TO name FROM t":     "",
		"SELECT EXTRACT(YEAR FROM d), CAST(x AS DATE)":      "",
		"SELECT x FROM t value JOIN u name USING (id)":      "",
		"SELECT x FROM t ORDER BY x value":                  "",
		"SELECT x @v FROM t":                                "",
		"SELECT x value FROM t WHERE y = 'a\\'b'":           "", // a backslash: not read with certainty
		"SELECT x /*! value */ FROM t":                      "",
		"DESCRIBE t":                                        "",
		"":                                                  "",
	} {
		if want == "" {
			want = stmt
		}
		if got := aliasesWithAS(stmt); got != want {
			t.Errorf("%q:\n got %q\nwant %q", stmt, got, want)
		}
	}
}

// mysqlReservedAliases are the DuckDB keywords that neither MySQL 8.4 nor
// MariaDB 11.4 takes as an alias without AS (measured, `SELECT 1 <word>`).
// TestKeywordAliases_realServers_3973 asks real servers.
var mysqlReservedAliases = strings.Fields(`
	add all alter analyze and as asc before between bigint binary both by call cascade case
	char character check collate column constraint continue create cross cursor dec decimal
	declare default delete desc describe distinct double drop each else except exists explain
	false fetch float for force foreign from grant group having if ignore in index inner
	inout insensitive insert int integer intersect interval into is join key leading left
	like limit load lock match maxvalue natural not null numeric on or order out outer over
	partition precision primary procedure range read real recursive references release rename
	replace restrict revoke right rows schemas select set show smallint sql table then to
	trailing trigger true union unique update use using values varchar varying when where
	with write`)

// duckKeywords are the keywords of the linked DuckDB.
func duckKeywords(t *testing.T) (*sql.DB, []string) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	rows, err := db.Query("SELECT keyword_name FROM duckdb_keywords() ORDER BY 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var words []string
	for rows.Next() {
		var w string
		if err := rows.Scan(&w); err != nil {
			t.Fatal(err)
		}
		words = append(words, w)
	}
	if err := rows.Err(); err != nil || len(words) < 400 {
		t.Fatalf("DuckDB listed %d keywords (%v), so this would pass on almost nothing", len(words), err)
	}
	return db, words
}

// checkAliasOnDuckDB: the linked DuckDB refuses w as a bare alias or reads it
// as one, and reads what aliasesWithAS writes as the alias w.
func checkAliasOnDuckDB(t *testing.T, db *sql.DB, w string) (refused bool) {
	t.Helper()
	columns := func(stmt string) ([]string, error) {
		rows, err := db.Query(stmt)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return rows.Columns()
	}
	for _, stmt := range []string{"SELECT sum(x) " + w + " FROM (SELECT 1 AS x) t", "SELECT x " + w + ", 2 AS z FROM (SELECT 1 AS x) t", "SELECT 1 " + w} {
		if _, err := columns(stmt); err != nil {
			refused = true
		}
		text := aliasesWithAS(stmt)
		if cols, err := columns(text); err != nil || cols[0] != w {
			t.Errorf("%s: DuckDB answers %q with columns %v, %v; want the alias %s", stmt, text, cols, err, w)
		}
	}
	return refused
}

// Every keyword of the linked DuckDB that MySQL or MariaDB takes as an alias
// without AS is read by the copy once the port has written the AS (#3973). A
// keyword a later DuckDB adds is checked here by itself.
func TestDuckDB_keywordAliases_3973(t *testing.T) {
	db, words := duckKeywords(t)
	reserved := map[string]bool{}
	for _, w := range mysqlReservedAliases {
		reserved[w] = true
	}
	refused := map[string]bool{}
	for _, w := range words {
		if !reserved[w] && checkAliasOnDuckDB(t, db, w) {
			refused[w] = true
		}
	}
	for _, w := range []string{"value", "name", "type", "year", "end", "offset"} {
		if !refused[w] {
			t.Errorf("DuckDB no longer refuses %s as an alias without AS: is the rewrite still needed?", w)
		}
	}
}

// syntaxFreeSQL is a copy whose parser refuses the statements that hold no
// marker, as DuckDB refuses a keyword as a bare alias.
type syntaxFreeSQL struct {
	*fakeFreeSQL
	reads func(stmt string) error
	ran   []string
}

func (f *syntaxFreeSQL) Run(ctx context.Context, statement, schema string, sess sqlsandbox.Session) (sqlsandbox.Result, error) {
	if strings.HasPrefix(statement, copyZoneProbePrefix) {
		return f.fakeFreeSQL.Run(ctx, statement, schema, sess)
	}
	f.ran = append(f.ran, statement)
	if err := f.reads(statement); err != nil {
		return sqlsandbox.Result{}, err
	}
	return f.fakeFreeSQL.Run(ctx, statement, schema, sess)
}

// The port the copy answers alone runs the statement again with the AS only
// when the copy's parser refused it, once, and keeps the first error when the
// AS was not what was missing (#3973).
func TestUnrouted_aliasWithoutAS_3973(t *testing.T) {
	syntax := func(near string) error {
		return &sqlsandbox.RefusedError{Reason: `syntax error: syntax error at or near "` + near + `"`}
	}
	needsAS := func(stmt string) error {
		if strings.Contains(stmt, " value") && !strings.Contains(stmt, "AS value") {
			return syntax("value")
		}
		return nil
	}
	for name, c := range map[string]struct {
		stmt    string
		reads   func(string) error
		ran     []string
		wantErr string
	}{
		"refused": {"SELECT SUM(`x`) value FROM t", needsAS,
			[]string{`SELECT SUM("x") value FROM t`, `SELECT SUM("x") AS value FROM t`}, ""},
		"read": {"SELECT SUM(x) total FROM t", needsAS, []string{"SELECT SUM(x) total FROM t"}, ""},
		"average kept": {"SELECT AVG(x) value FROM t", needsAS,
			[]string{"SELECT _bintrail_avg(x) value FROM t", "SELECT _bintrail_avg(x) AS value FROM t"}, ""},
		"average as written": {"SELECT AVG(x) value FROM t", func(s string) error {
			if err := needsAS(s); err != nil {
				return err
			}
			if strings.Contains(s, "_bintrail_avg") {
				return &sqlsandbox.QueryError{Message: "Binder Error: no"}
			}
			return nil
		}, []string{"SELECT _bintrail_avg(x) value FROM t", "SELECT _bintrail_avg(x) AS value FROM t", "SELECT AVG(x) AS value FROM t"}, ""},
		"still refused": {"SELECT SUM(x) value FROM t WHERE", func(s string) error {
			if err := needsAS(s); err != nil {
				return err
			}
			return syntax("end of input")
		}, []string{"SELECT SUM(x) value FROM t WHERE", "SELECT SUM(x) AS value FROM t WHERE"}, `near "value"`},
		"another error": {"SELECT SUM(y) value FROM t", func(s string) error {
			if err := needsAS(s); err != nil {
				return err
			}
			return &sqlsandbox.QueryError{Message: `Binder Error: column "y" not found`}
		}, []string{"SELECT SUM(y) value FROM t", "SELECT SUM(y) AS value FROM t"}, `"y" not found`},
		"not its syntax": {"SELECT SUM(x) value FROM t", func(string) error { return &sqlsandbox.QueryError{Message: "Out of Memory Error"} },
			[]string{"SELECT SUM(x) value FROM t"}, "Out of Memory"},
		"read otherwise": {"SELECT SUM(x) value FROM t WHERE b = '$x$'", needsAS,
			[]string{"SELECT SUM(x) value FROM t WHERE b = '$x$'"}, `near "value"`},
	} {
		f := &syntaxFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("value", "INTEGER", json.Number("1"))}, reads: c.reads}
		h := NewHandler(nil, nil)
		h.BindFreeSQL(f)
		_, err := h.HandleQuery(c.stmt)
		if c.wantErr == "" && err != nil || c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
			t.Errorf("%s: err %v, want %q", name, err, c.wantErr)
		}
		if strings.Join(f.ran, "\n") != strings.Join(c.ran, "\n") {
			t.Errorf("%s: the copy ran %q, want %q", name, f.ran, c.ran)
		}
	}
}
