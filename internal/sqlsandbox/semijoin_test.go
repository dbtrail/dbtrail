package sqlsandbox

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
)

// sjConn is a DuckDB session with the tables of the semijoin tests, in the
// proportions of the CH-benCHmark: order_line is the largest; stock and
// customer are large too; item, supplier, nation and region are small (at
// most 1% of order_line's rows). bn and sn are a large and a small table
// for the edge cases of keys (NULLs, repeats, mixed number types).
func sjConn(t *testing.T) *sql.Conn {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	for _, stmt := range sjTables {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return conn
}

var sjTables = []string{
	`CREATE TABLE order_line AS SELECT (range % 997)::INT AS ol_o_id, (range % 5 + 1)::INT AS ol_w_id, (range % 500 + 1)::INT AS ol_i_id,
		(range % 5 + 1)::INT AS ol_supply_w_id, (range % 3000)::INT AS ol_c_id, (range % 97)::DECIMAL(8,2) AS ol_amount,
		TIMESTAMP '2007-01-02' + to_days((range % 400)::INT) AS ol_delivery_d, 'c' || (range % 500 + 1)::VARCHAR AS ol_code FROM range(100000)`,
	`CREATE TABLE stock AS SELECT (range % 500 + 1)::INT AS s_i_id, (range % 5 + 1)::INT AS s_w_id, (range % 50)::INT AS s_quantity FROM range(2500)`,
	`CREATE TABLE customer AS SELECT range::INT AS c_id, chr(65 + (range % 5)::INT) AS c_state FROM range(3000)`,
	`CREATE TABLE item AS SELECT range::INT AS i_id, CASE WHEN range % 50 = 0 THEN 'xxbb' ELSE 'xx' || chr(97 + (range % 3)::INT) END AS i_data,
		'c' || range::VARCHAR AS i_code FROM range(1, 501)`,
	`CREATE TABLE supplier AS SELECT range::INT AS su_suppkey, (range % 5)::INT AS su_nationkey, 'S' || range::VARCHAR AS su_name FROM range(100)`,
	`CREATE TABLE nation AS SELECT range::INT AS n_nationkey, ['Germany', 'Cambodia', 'Peru', 'Chad', 'Fiji'][range + 1] AS n_name,
		(range % 2)::INT AS n_regionkey FROM range(5)`,
	`CREATE TABLE region AS SELECT range::INT AS r_regionkey, ['Europe', 'Asia'][range + 1] AS r_name FROM range(2)`,
	// bn.k has NULLs; sn.k has NULLs and repeats, and f = 1 on a tenth of
	// its rows. kb, kd and kf are k as BIGINT, DECIMAL and DOUBLE.
	`CREATE TABLE bn AS SELECT CASE WHEN range % 13 = 0 THEN NULL ELSE (range % 400)::INT END AS k, range::INT AS v,
		(range % 400)::BIGINT AS kb, (range % 400)::DECIMAL(10,2) AS kd, (range % 400)::DOUBLE AS kf FROM range(100000)`,
	`CREATE TABLE sn AS SELECT CASE WHEN range % 17 = 0 THEN NULL ELSE (range % 300)::INT END AS k, (range % 10 = 1)::INT AS f FROM range(600)`,
}

// The CH-benCHmark's Q9, Q21 and Q5 over the tables above.
const (
	sjQ9 = `SELECT n_name, sum(ol_amount) AS sum_profit FROM item, stock, supplier, order_line, nation WHERE ol_i_id = s_i_id AND ol_supply_w_id = s_w_id AND mod((s_w_id * s_i_id), 100) = su_suppkey AND ol_i_id = i_id AND su_nationkey = n_nationkey AND i_data LIKE '%bb' GROUP BY n_name ORDER BY n_name`
	// Q21 as the connected order writes it.
	sjQ21 = `SELECT su_name, count(*) AS numwait FROM order_line l1, stock, supplier, nation WHERE l1.ol_w_id = s_w_id AND l1.ol_i_id = s_i_id AND mod((s_w_id * s_i_id), 100) = su_suppkey AND su_nationkey = n_nationkey AND n_name = 'Germany' AND NOT EXISTS (SELECT * FROM order_line l2 WHERE l2.ol_o_id = l1.ol_o_id AND l2.ol_w_id = l1.ol_w_id AND l2.ol_delivery_d > l1.ol_delivery_d) GROUP BY su_name ORDER BY numwait DESC, su_name LIMIT 100`
	sjQ5  = `SELECT n_name, sum(ol_amount) AS revenue FROM customer, order_line, stock, supplier, nation, region WHERE c_id = ol_c_id AND ol_w_id = s_w_id AND ol_i_id = s_i_id AND mod((s_w_id * s_i_id), 100) = su_suppkey AND ascii(substring(c_state FROM 1 FOR 1)) - 65 = su_nationkey AND su_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'Asia' GROUP BY n_name ORDER BY revenue DESC`
)

// Each edge case, written down before the rule: how many filters it adds,
// in the copy's own order (where) and in a fixed order (from), with the
// texts the result must hold, or that the statement comes back as it is.
func TestSemijoinFilters(t *testing.T) {
	conn := sjConn(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		sql  string
		// added is how many filters the rule adds (0: the statement comes
		// back byte for byte, in both forms).
		added int
		// where are texts the copy's-order form must hold; from those of
		// the fixed-order form.
		where, from []string
	}{
		{name: "Q9", sql: sjQ9, added: 1,
			where: []string{"(ol_i_id = ANY(SELECT i_id FROM item WHERE "},
			from:  []string{"(SELECT * FROM order_line WHERE (ol_i_id = ANY(SELECT i_id FROM item WHERE "}},
		{name: "Q21: the alias of the table filtered is kept", sql: sjQ21, added: 1,
			where: []string{"= ANY(SELECT su_suppkey FROM supplier , nation WHERE"},
			from:  []string{"(SELECT * FROM stock WHERE (", ") AS stock", "FROM order_line AS l1"}},
		{name: "Q5: two tables filtered from one group", sql: sjQ5, added: 2,
			where: []string{"= ANY(SELECT su_suppkey FROM supplier , nation , region WHERE", "= ANY(SELECT su_nationkey FROM supplier , nation , region WHERE"},
			from:  []string{"(SELECT * FROM customer WHERE", "(SELECT * FROM stock WHERE"}},
		{name: "an alias in capitals", added: 1,
			sql:  "SELECT count(*) AS n FROM order_line OL, item I WHERE OL.ol_i_id = I.i_id AND I.i_data LIKE '%bb'",
			from: []string{") AS OL|) AS \"OL\""}},
		{name: "the same small table twice, one of them filtered", added: 1,
			sql:   "SELECT count(*) AS n FROM customer, nation n1, nation n2, supplier WHERE ascii(c_state) - 65 = n1.n_nationkey AND n1.n_name = 'Germany' AND su_nationkey = n2.n_nationkey AND n1.n_regionkey = n2.n_regionkey",
			where: []string{"= ANY(SELECT n1.n_nationkey FROM nation AS n1"}},
		{name: "two groups each filtered, one table", added: 2,
			sql: "SELECT count(*) AS n FROM order_line, item, customer, supplier, nation WHERE ol_i_id = i_id AND i_data LIKE '%bb' AND ol_c_id = c_id AND ol_w_id = su_suppkey AND su_nationkey = n_nationkey AND n_name = 'Peru'"},
		{name: "NULLs and repeats in the keys", added: 1,
			sql: "SELECT count(*) AS n, sum(v) AS s FROM bn, sn WHERE bn.k = sn.k AND sn.f = 1"},
		{name: "a BIGINT against an INT", added: 1, sql: "SELECT count(*) AS n, sum(v) AS s FROM bn, sn WHERE bn.kb = sn.k AND sn.f = 1"},
		{name: "a DECIMAL against an INT", added: 1, sql: "SELECT count(*) AS n, sum(v) AS s FROM bn, sn WHERE bn.kd = sn.k AND sn.f = 1"},
		{name: "a DOUBLE against an INT", added: 1, sql: "SELECT count(*) AS n, sum(v) AS s FROM bn, sn WHERE bn.kf = sn.k AND sn.f = 1"},
		{name: "the = written the other way", added: 1, sql: "SELECT count(*) AS n FROM order_line, item WHERE i_id = ol_i_id AND i_data LIKE '%bb'"},
		{name: "ORDER BY, LIMIT and HAVING kept", added: 1,
			sql: "SELECT ol_w_id, count(*) AS n FROM order_line, item WHERE ol_i_id = i_id AND i_data LIKE '%bb' GROUP BY ol_w_id HAVING count(*) > 1 ORDER BY n DESC, ol_w_id LIMIT 3"},

		// Left as they are.
		{name: "no small table", sql: "SELECT count(*) AS n FROM order_line, customer WHERE ol_c_id = c_id AND c_state = 'A'"},
		{name: "a small group with no filter of its own", sql: "SELECT count(*) AS n FROM stock, supplier, nation WHERE mod((s_w_id * s_i_id), 100) = su_suppkey AND su_nationkey = n_nationkey"},
		{name: "a filter that keeps most of the group", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_i_id = i_id AND i_data NOT LIKE 'zz%'"},
		{name: "text keys", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_code = i_code AND i_data LIKE '%bb'"},
		{name: "a number against text", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_code = i_id AND i_data LIKE '%bb'"},
		{name: "the large side names two tables", sql: "SELECT count(*) AS n FROM order_line, customer, item WHERE ol_c_id = c_id AND ol_i_id + c_id - c_id = i_id AND i_data LIKE '%bb'"},
		{name: "the small side names two tables", sql: "SELECT count(*) AS n FROM order_line, item, supplier WHERE i_id = su_suppkey AND ol_i_id = i_id + su_nationkey - su_nationkey AND i_data LIKE '%bb'"},
		{name: "an inequality, not an =", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_i_id < i_id AND i_data LIKE '%bb'"},
		// supplier and nation are a group only through an =; here an
		// inequality alone, so supplier has no filter of its group.
		{name: "small tables joined by an inequality only", sql: "SELECT count(*) AS n FROM stock, supplier, nation, order_line WHERE ol_i_id = s_i_id AND mod((s_w_id * s_i_id), 100) = su_suppkey AND su_nationkey < n_nationkey AND n_name = 'Peru'"},
		{name: "the large table with its schema and no alias", sql: "SELECT count(*) AS n FROM main.order_line, item WHERE ol_i_id = i_id AND i_data LIKE '%bb'"},
		{name: "the group's only filter holds a subquery", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_i_id = i_id AND i_data IN (SELECT 'xxbb')"},
		{name: "the = holds a subquery", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_i_id = i_id + (SELECT 0) AND i_data LIKE '%bb'"},
		{name: "an explicit JOIN", sql: "SELECT count(*) AS n FROM order_line JOIN item ON ol_i_id = i_id WHERE i_data LIKE '%bb'"},
		{name: "an OR at the top", sql: "SELECT count(*) AS n FROM order_line, item WHERE (ol_i_id = i_id AND i_data LIKE '%bb') OR (ol_i_id = i_id AND i_data LIKE '%ba')"},
		{name: "a subquery in the FROM", sql: "SELECT count(*) AS n FROM order_line, (SELECT * FROM item) i WHERE ol_i_id = i_id AND i_data LIKE '%bb'"},
		{name: "a WITH", sql: "WITH x AS (SELECT * FROM item) SELECT count(*) AS n FROM order_line, x WHERE ol_i_id = i_id AND i_data LIKE '%bb'"},
		{name: "a * in the select list", sql: "SELECT * FROM order_line, item WHERE ol_i_id = i_id AND i_data LIKE '%bb' LIMIT 1"},
		{name: "random()", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_i_id = i_id AND i_data LIKE '%bb' AND random() < 2"},
		{name: "a parameter", sql: "SELECT count(*) AS n FROM order_line, item WHERE ol_i_id = i_id AND i_data LIKE $1"},
		{name: "an ambiguous column", sql: "SELECT count(*) AS n FROM bn, sn WHERE k = 1 AND f = 1"},
		{name: "a column that does not bind", sql: "SELECT nope FROM order_line, item WHERE ol_i_id = i_id AND i_data LIKE '%bb'"},
		{name: "one table", sql: "SELECT count(*) AS n FROM item WHERE i_data LIKE '%bb'"},
		{name: "a UNION", sql: "SELECT ol_i_id FROM order_line, item WHERE ol_i_id = i_id AND i_data LIKE '%bb' UNION SELECT 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, fixed := range []bool{false, true} {
				got := semijoinFilters(ctx, conn, tc.sql, fixed, sessionTableFacts(ctx, conn), nil)
				if got.note != "" {
					t.Fatalf("fixed=%v: note %q", fixed, got.note)
				}
				if got.added != tc.added {
					t.Fatalf("fixed=%v: added %d, want %d; text %s", fixed, got.added, tc.added, got.text)
				}
				if tc.added == 0 {
					if got.text != tc.sql {
						t.Fatalf("fixed=%v: the statement changed: %s", fixed, got.text)
					}
					continue
				}
				want := tc.where
				if fixed {
					want = tc.from
				}
				for _, s := range want {
					// a|b: either spelling.
					found := false
					for _, alt := range strings.Split(s, "|") {
						found = found || strings.Contains(got.text, alt)
					}
					if !found {
						t.Errorf("fixed=%v: %q not in %s", fixed, s, got.text)
					}
				}
				// The same rows, in the same order where the statement
				// orders them.
				if a, b := sjRows(t, conn, tc.sql), sjRows(t, conn, got.text); a != b {
					t.Errorf("fixed=%v: rows\n%s\nwant\n%s\ntext %s", fixed, b, a, got.text)
				}
			}
		})
	}
}

// sjRows is the result of statement on conn, as text.
func sjRows(t *testing.T, conn *sql.Conn, statement string) string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), statement)
	if err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var b strings.Builder
	for rows.Next() {
		cells := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&b, cells...)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// The rule's choices on the tables and conditions alone (by index), with no
// DuckDB.
func TestSemijoinPicks(t *testing.T) {
	eq := func(tables, left, right []int) sjCond {
		return sjCond{tables: tables, eq: true, left: left, right: right}
	}
	filter := func(table int) sjCond { return sjCond{tables: []int{table}} }
	for _, tc := range []struct {
		name  string
		rows  []float64
		conds []sjCond
		want  []semijoinPick
	}{
		{
			// Q9: item, stock, supplier, order_line, nation.
			name: "Q9",
			rows: []float64{1e5, 2e7, 1e4, 6e7, 62},
			conds: []sjCond{
				eq([]int{1, 3}, []int{3}, []int{1}), eq([]int{1, 3}, []int{3}, []int{1}), eq([]int{1, 2}, []int{1}, []int{2}),
				eq([]int{0, 3}, []int{3}, []int{0}), eq([]int{2, 4}, []int{2}, []int{4}), filter(0),
			},
			want: []semijoinPick{{big: 3, cond: 3, bigLeft: true, group: []int{0}, groupConds: []int{5}, small: 0}},
		},
		{
			// Q21 in the connected order: l1, orders, stock, supplier, nation.
			name: "Q21",
			rows: []float64{6e7, 6e6, 2e7, 1e4, 62},
			conds: []sjCond{
				eq([]int{0, 1}, []int{0}, []int{1}), eq([]int{0, 2}, []int{0}, []int{2}),
				eq([]int{2, 3}, []int{2}, []int{3}), eq([]int{3, 4}, []int{3}, []int{4}), filter(4),
				{tables: []int{0}, sub: true},
			},
			want: []semijoinPick{{big: 2, cond: 2, bigLeft: true, group: []int{3, 4}, groupConds: []int{3, 4}, small: 3}},
		},
		{
			// A group's tables are read in a connected order: region,
			// supplier, nation written so, region and supplier have no
			// condition between them.
			name: "the group in a connected order",
			rows: []float64{2e7, 5, 1e4, 62},
			conds: []sjCond{
				eq([]int{0, 2}, []int{0}, []int{2}), eq([]int{2, 3}, []int{2}, []int{3}), eq([]int{1, 3}, []int{1}, []int{3}), filter(1),
			},
			want: []semijoinPick{{big: 0, cond: 0, bigLeft: true, group: []int{2, 3, 1}, groupConds: []int{1, 2, 3}, small: 2}},
		},
		{name: "no table small enough", rows: []float64{6e7, 6e6}, conds: []sjCond{eq([]int{0, 1}, []int{0}, []int{1}), filter(1)}},
		{name: "a group with no filter", rows: []float64{6e7, 1e4}, conds: []sjCond{eq([]int{0, 1}, []int{0}, []int{1})}},
		{name: "a filter that holds a subquery", rows: []float64{6e7, 1e4}, conds: []sjCond{eq([]int{0, 1}, []int{0}, []int{1}), {tables: []int{1}, sub: true}}},
		{name: "an = that holds a subquery", rows: []float64{6e7, 1e4}, conds: []sjCond{{tables: []int{0, 1}, eq: true, left: []int{0}, right: []int{1}, sub: true}, filter(1)}},
		{name: "an estimate of 0 is not small", rows: []float64{6e7, 0}, conds: []sjCond{eq([]int{0, 1}, []int{0}, []int{1}), filter(1)}},
		{name: "the large side names two tables", rows: []float64{6e7, 6e6, 1e4},
			conds: []sjCond{eq([]int{0, 1, 2}, []int{0, 1}, []int{2}), eq([]int{0, 1}, []int{0}, []int{1}), filter(2)}},
		{name: "the small side names two tables", rows: []float64{6e7, 1e4, 1e4},
			conds: []sjCond{eq([]int{0, 1, 2}, []int{0}, []int{1, 2}), eq([]int{1, 2}, []int{1}, []int{2}), filter(1)}},
		{name: "the small side in two groups", rows: []float64{6e7, 1e4, 1e4},
			conds: []sjCond{eq([]int{0, 1, 2}, []int{0}, []int{1, 2}), filter(1), filter(2)}},
		{name: "small on both sides", rows: []float64{6e7, 1e4, 1e4, 6e6},
			conds: []sjCond{eq([]int{1, 2}, []int{1}, []int{2}), filter(2), eq([]int{0, 3}, []int{0}, []int{3}), eq([]int{0, 1}, []int{0}, []int{1})},
			want:  []semijoinPick{{big: 0, cond: 3, bigLeft: true, group: []int{1, 2}, groupConds: []int{0, 1}, small: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := semijoinPicks(tc.rows, tc.conds)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A count of a small side whose plan the join check finds dangerous is not
// run, and its filter is not added.
func TestSemijoinFilters_dangerousCountIsNotRun(t *testing.T) {
	conn := sjConn(t)
	ctx := context.Background()
	calls := 0
	danger := func([]byte) (string, error) { calls++; return "made up", nil }
	got := semijoinFilters(ctx, conn, sjQ9, false, sessionTableFacts(ctx, conn), danger)
	if got.text != sjQ9 || got.added != 0 || got.note != "" || got.leftOut != semijoinLeftOutCount || calls != 1 {
		t.Fatalf("got %+v after %d plans judged", got, calls)
	}
}

// A panic of the rewrite is a step that did not work: the statement runs as
// it came, and the order written is back in place.
func TestCheckSemijoins_panicKeepsTheStatement(t *testing.T) {
	conn := sjConn(t)
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, disabledOptimizersSQL(true, true)); err != nil {
		t.Fatal(err)
	}
	old := joinDanger
	t.Cleanup(func() { joinDanger = old })
	joinDanger = func([]byte, map[string]float64) (string, error) { panic("boom") }
	got := checkSemijoins(ctx, conn, sjQ21, map[string]float64{"s_i_id": 500}, true, true)
	if got.text != sjQ21 || got.added != 0 || !strings.HasPrefix(got.note, semijoinFailedNote) || got.err != nil {
		t.Fatalf("got %+v", got)
	}
	// Where it stopped, in this package's code (the made-up joinDanger of
	// this test is in semijoin_test.go).
	if !strings.Contains(got.note, "semijoin_test.go:") {
		t.Errorf("note %q does not say where", got.note)
	}
	var off string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('disabled_optimizers')").Scan(&off); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(off, "join_order") {
		t.Errorf("disabled_optimizers after: %q", off)
	}
}

// A step that does not work leaves the statement as it is, with a fixed
// note: here, the tables' facts cannot be read.
func TestSemijoinFilters_failedStepKeepsTheStatement(t *testing.T) {
	conn := sjConn(t)
	ctx := context.Background()
	facts := func(string) (tableFacts, error) {
		return tableFacts{}, fmt.Errorf("the value 'secret' is not a number")
	}
	got := semijoinFilters(ctx, conn, sjQ9, false, facts, nil)
	if got.text != sjQ9 || got.added != 0 || !strings.HasPrefix(got.note, semijoinFailedNote) {
		t.Fatalf("got %+v", got)
	}
	if strings.Contains(got.note, "secret") {
		t.Errorf("the note carries the engine's text: %q", got.note)
	}
}

// Under the join check, a text with the filters whose plan the check finds
// dangerous runs as it was, and so does one it cannot plan.
func TestCheckSemijoins_dangerousPlanKeepsTheStatement(t *testing.T) {
	conn := sjConn(t)
	ctx := context.Background()
	ndv := map[string]float64{"ol_i_id": 500, "i_id": 500}
	old := joinDanger
	t.Cleanup(func() { joinDanger = old })
	joinDanger = func(plan []byte, ndv map[string]float64) (string, error) {
		if bytes.Contains(plan, []byte("SEMI")) || bytes.Contains(plan, []byte("MARK")) {
			return "made up", nil
		}
		return "", nil
	}
	got := checkSemijoins(ctx, conn, sjQ9, ndv, false, false)
	if got.text != sjQ9 || got.added != 0 || got.note != "" || got.leftOut != semijoinLeftOutDanger {
		t.Fatalf("dangerous: %+v", got)
	}
	joinDanger = func([]byte, map[string]float64) (string, error) { return "", fmt.Errorf("unreadable plan") }
	got = checkSemijoins(ctx, conn, sjQ9, ndv, false, false)
	if got.text != sjQ9 || got.added != 0 || !strings.HasPrefix(got.note, semijoinFailedNote) {
		t.Fatalf("unreadable: %+v", got)
	}
	joinDanger = old
	got = checkSemijoins(ctx, conn, sjQ9, ndv, false, false)
	if got.added != 1 || got.note != "" {
		t.Fatalf("safe: %+v", got)
	}
}

// In a fixed order the tables' estimates are read in the session's own
// optimizers, and the order written is back in place after.
func TestCheckSemijoins_fixedOrderKeepsTheOrderWritten(t *testing.T) {
	conn := sjConn(t)
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, disabledOptimizersSQL(true, true)); err != nil {
		t.Fatal(err)
	}
	got := checkSemijoins(ctx, conn, sjQ21, map[string]float64{"s_i_id": 500}, true, true)
	if got.added != 1 || got.note != "" || !strings.Contains(got.text, "(SELECT * FROM stock WHERE") {
		t.Fatalf("got %+v", got)
	}
	var off string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('disabled_optimizers')").Scan(&off); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(off, "join_order") || !strings.Contains(off, "common_subplan") {
		t.Errorf("disabled_optimizers after: %q", off)
	}
}

// sjViews are sjTables as views, as the worker's views script makes the
// copy's tables.
func sjViews() string {
	out := make([]string, len(sjTables))
	for i, s := range sjTables {
		out[i] = strings.Replace(s, "CREATE TABLE", "CREATE VIEW", 1)
	}
	return strings.Join(out, ";\n") + ";"
}

// In the worker: only under the join check and with ImpliedInFilters, in
// the copy's order and in the order written, with the statement's own rows.
func TestWorker_semijoinFilters(t *testing.T) {
	dir := t.TempDir()
	job := func(statement string, implied bool, ndv map[string]float64) wireJob {
		return wireJob{CopyDirs: []string{dir}, ViewsSQL: sjViews(), SQL: statement, ImpliedInFilters: implied, JoinNDV: ndv,
			SkipCommonSubplan: true, TryConnectedJoinOrder: true, Threads: 1, MemoryLimit: "256MB", MaxRows: 1000, MaxResultBytes: 1 << 20}
	}
	ndv := map[string]float64{"ol_i_id": 500, "i_id": 500}
	want := runJob(job(sjQ9, false, ndv), nil, os.Stderr)
	if want.Error != nil || want.SemijoinFilters != 0 {
		t.Fatalf("without ImpliedInFilters: %+v %d", want.Error, want.SemijoinFilters)
	}
	if res := runJob(job(sjQ9, true, nil), nil, os.Stderr); res.Error != nil || res.SemijoinFilters != 0 {
		t.Fatalf("without the join check: %+v %d", res.Error, res.SemijoinFilters)
	}
	res := runJob(job(sjQ9, true, ndv), nil, os.Stderr)
	if res.Error != nil || res.SemijoinFilters != 1 || res.SemijoinFiltersNote != "" || res.JoinOrder != "" {
		t.Fatalf("copy's order: %+v %d %q %q", res.Error, res.SemijoinFilters, res.SemijoinFiltersNote, res.JoinOrder)
	}
	if !reflect.DeepEqual(res.Rows, want.Rows) || !reflect.DeepEqual(res.Columns, want.Columns) {
		t.Errorf("rows %v %v, want %v %v", res.Columns, res.Rows, want.Columns, want.Rows)
	}

	// The check sends Q5 to the order written: its first plan is
	// dangerous, the one in the order written is not.
	old := joinDanger
	t.Cleanup(func() { joinDanger = old })
	calls := 0
	joinDanger = func([]byte, map[string]float64) (string, error) {
		calls++
		if calls == 1 {
			return "made up", nil
		}
		return "", nil
	}
	want5 := runJob(job(sjQ5, false, nil), nil, os.Stderr)
	res = runJob(job(sjQ5, true, ndv), nil, os.Stderr)
	if res.Error != nil || res.JoinOrder != joinOrderWritten || res.SemijoinFilters != 2 || res.SemijoinFiltersNote != "" {
		t.Fatalf("order written: %+v %q %d %q", res.Error, res.JoinOrder, res.SemijoinFilters, res.SemijoinFiltersNote)
	}
	if !reflect.DeepEqual(res.Rows, want5.Rows) {
		t.Errorf("rows %v, want %v", res.Rows, want5.Rows)
	}

	// A statement that asks for the order written (KeepJoinOrder): the
	// fixed form too.
	joinDanger = old
	keep := job(sjQ9, true, ndv)
	keep.KeepJoinOrder = true
	res = runJob(keep, nil, os.Stderr)
	if res.Error != nil || res.SemijoinFilters != 1 || res.SemijoinFiltersNote != "" {
		t.Fatalf("KeepJoinOrder: %+v %d %q", res.Error, res.SemijoinFilters, res.SemijoinFiltersNote)
	}
	if !reflect.DeepEqual(res.Rows, want.Rows) {
		t.Errorf("KeepJoinOrder rows %v, want %v", res.Rows, want.Rows)
	}
	// Without the join check, nothing even in the order written.
	keep.JoinNDV = nil
	if res := runJob(keep, nil, os.Stderr); res.Error != nil || res.SemijoinFilters != 0 {
		t.Fatalf("KeepJoinOrder without the check: %+v %d", res.Error, res.SemijoinFilters)
	}
}

// The accepted risk, on purpose: the filter computes the large side's
// expression on rows the join never reached. bo.s is text that is a number
// on every row the join with other keeps, and 'abc' on others; in the order
// written the cast is computed on the joined rows only, and the statement
// answers. With the filter the cast meets 'abc' and the copy fails the
// statement, as the error kind the port sends to the source; the count of
// filters travels with the error, so the parent can say the text was not
// the client's.
func TestWorker_semijoinFiltersEngineError(t *testing.T) {
	dir := t.TempDir()
	views := strings.Join([]string{
		`CREATE VIEW bo AS SELECT range::INT AS id, CASE WHEN range < 99000 THEN (range % 300)::VARCHAR ELSE 'abc' END AS s FROM range(100000)`,
		`CREATE VIEW other AS SELECT range::INT AS id FROM range(50000)`,
		`CREATE VIEW so AS SELECT range::INT AS k, (range % 10 = 1)::INT AS f FROM range(300)`,
	}, ";\n") + ";"
	statement := "SELECT count(*) AS n FROM other, bo, so WHERE other.id = bo.id AND CAST(bo.s AS INTEGER) = so.k AND so.f = 1"
	job := func(implied bool) wireJob {
		return wireJob{CopyDirs: []string{dir}, ViewsSQL: views, SQL: statement, ImpliedInFilters: implied, KeepJoinOrder: true,
			JoinNDV: map[string]float64{"id": 50000}, SkipCommonSubplan: true, Threads: 1, MemoryLimit: "256MB", MaxRows: 1000, MaxResultBytes: 1 << 20}
	}
	if want := runJob(job(false), nil, os.Stderr); want.Error != nil {
		t.Fatalf("as written: %+v", want.Error)
	}
	res := runJob(job(true), nil, os.Stderr)
	if res.Error == nil || res.Error.Kind != errQuery || res.SemijoinFilters != 1 {
		t.Fatalf("with the filter: %+v %d", res.Error, res.SemijoinFilters)
	}
}

// Through the real worker process: the count travels back.
func TestRunner_semijoinFilters(t *testing.T) {
	dir := t.TempDir()
	r := newTestRunner(t, testLimits())
	ctx := context.Background()
	job := Job{CopyDirs: []string{dir}, ViewsSQL: sjViews(), SQL: sjQ9}
	want, err := r.Run(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	job.Session.ImpliedInFilters = true
	job.Session.JoinNDV = &JoinCounts{NDV: map[string]float64{"ol_i_id": 500, "i_id": 500}}
	got, err := r.Run(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if got.SemijoinFilters != 1 || want.SemijoinFilters != 0 {
		t.Errorf("added %d (without the options %d)", got.SemijoinFilters, want.SemijoinFilters)
	}
	if fmt.Sprint(got.Rows) != fmt.Sprint(want.Rows) {
		t.Errorf("rows %v, want %v", got.Rows, want.Rows)
	}
}

// A step that did not work is a warning with the fixed note; a text with
// filters that failed in the engine is info, with the count only; one that
// added filters is debug.
func TestLogSemijoinFilters(t *testing.T) {
	for _, tc := range []struct {
		out   wireResult
		level string
		msg   string
	}{
		{wireResult{SemijoinFiltersNote: semijoinFailedNote + ": the statement could not be parsed"}, "WARN", "could not be parsed"},
		{wireResult{SemijoinFilters: 2, Error: &wireError{Kind: errQuery, Message: "Conversion Error: 'secret'"}}, "INFO", "added=2"},
		{wireResult{SemijoinFilters: 1}, "DEBUG", "added=1"},
		{wireResult{SemijoinFiltersLeftOut: semijoinLeftOutDanger}, "DEBUG", "left out"},
		{wireResult{}, "", ""},
	} {
		var buf bytes.Buffer
		old := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		logSemijoinFilters(tc.out)
		slog.SetDefault(old)
		got := buf.String()
		if tc.level == "" {
			if got != "" {
				t.Errorf("logged %q", got)
			}
			continue
		}
		if !strings.Contains(got, "level="+tc.level) || !strings.Contains(got, tc.msg) || strings.Contains(got, "secret") {
			t.Errorf("logged %q, want %s with %q", got, tc.level, tc.msg)
		}
	}
}
