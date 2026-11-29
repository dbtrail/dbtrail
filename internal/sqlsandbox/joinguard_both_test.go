package sqlsandbox

import (
	"encoding/json"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// A join both of whose inputs DuckDB takes short (two views read with their
// changes, each anti-joined, each taken for a fifth of its rows or less). The
// join itself is judged on its inputs raised back to their tables' rows; what
// it passes the join above it is its own estimate raised by the product of
// the two factors, capped at the check's own estimate of the join, never
// below what the larger factor alone gives.

// shortView is a view DuckDB takes for a fifth of its rows: base rows of a
// file anti-joined with what replaced them, in a UNION (estimate base / 5,
// corrected back to base).
func shortView(base float64) map[string]any {
	est := func(n float64) string { return strconv.FormatFloat(n, 'f', 0, 64) }
	return unionPlanNode("UNION", "", "",
		unionPlanNode("HASH_JOIN", "ANTI", est(base/5), unionPlanNode("READ_PARQUET", "", est(base)), unionPlanNode("READ_PARQUET", "", "10")))
}

// bothJoin is a join node of DuckDB's plan with its estimate and conditions
// (nil for none).
func bothJoin(name, joinType, est string, conds any, left, right map[string]any) map[string]any {
	n := unionPlanNode(name, joinType, est, left, right)
	if conds != nil {
		n["extra_info"].(map[string]any)["Conditions"] = conds
	}
	return n
}

// correctedRowsWith is correctRows of the plan whose root is root, with ndv.
func correctedRowsWith(t *testing.T, root map[string]any, ndv map[string]float64) float64 {
	t.Helper()
	var roots []planNode
	if err := json.Unmarshal(planOf(t, root), &roots); err != nil {
		t.Fatal(err)
	}
	return correctRows(&roots[0], ndv)
}

func TestCorrectRows_bothInputsShort(t *testing.T) {
	ndv := map[string]float64{"w": 10, "v": 10, "id": 100000, "fk": 100000, "q": 50, "a": 50}
	// Two views of 100,000 rows that DuckDB takes for 20,000 each, joined
	// on a column of 10 values: DuckDB says 40,000 rows, 1e9 by the tables.
	many := func(name, joinType string, conds any) map[string]any {
		return bothJoin(name, joinType, "40000", conds, shortView(100000), shortView(100000))
	}
	// A view of 1,000,000 rows (DuckDB 200,000) joined on its key to one of
	// 100,000 (DuckDB 20,000): every row of the larger meets one row of the
	// smaller, 1,000,000 rows.
	key := func(est string, conds any) map[string]any {
		return bothJoin("HASH_JOIN", "INNER", est, conds, shortView(1000000), shortView(100000))
	}
	unknown := unionPlanNode("UNION", "", "", unionPlanNode("HASH_JOIN", "ANTI", "20000",
		unionPlanNode("READ_PARQUET", "", "100000"), unionPlanNode("READ_PARQUET", "", "10")), unionPlanNode("READ_PARQUET", "", "0"))
	for _, c := range []struct {
		name string
		root map[string]any
		ndv  map[string]float64
		want float64
	}{
		// Many to many: 40,000 x 5 x 5, under the check's own 1e9. The
		// larger factor alone gave 200,000.
		{"many to many", many("HASH_JOIN", "INNER", "a.w = b.w"), ndv, 40000 * 25},
		{"many to many, the join type in lower case", many("HASH_JOIN", "inner", "a.w = b.w"), ndv, 40000 * 25},
		{"a cross product", bothJoin("CROSS_PRODUCT", "", "400000000", nil, shortView(100000), shortView(100000)), ndv, 1e10},
		// On a key, DuckDB's 40,000 x 25 is the 1,000,000 rows it gives.
		{"on a key", key("40000", "fk = id"), ndv, 1000000},
		// On a key with a condition the check does not read lifting
		// DuckDB's estimate (CH-benCHmark Q17's ol_quantity < a): the
		// product, 1e7, is capped at the check's own 1,000,000, and the
		// larger factor's 2,000,000 stands.
		{"on a key, DuckDB's estimate past its inputs", key("400000", []any{"fk = id", "q < a"}), ndv, 2000000},
		// One input short: the larger factor, as before.
		{"one input short", bothJoin("HASH_JOIN", "INNER", "40000", "a.w = b.w", shortView(100000), unionPlanNode("READ_PARQUET", "", "20000")), ndv, 200000},
		// DuckDB's of one input not known (a UNION with an input of no
		// estimate): the larger factor, as before.
		{"a factor not known", bothJoin("HASH_JOIN", "INNER", "40000", "a.w = b.w", shortView(100000), unknown), ndv, 200000},
		// Without statistics (the table facts of joinconnected.go), or with
		// no plain column = column, or a join that never passes the side it
		// probes: the larger factor, as before.
		{"no statistics", many("HASH_JOIN", "INNER", "a.w = b.w"), nil, 200000},
		{"no plain equality", many("HASH_JOIN", "INNER", "a.w < b.w"), ndv, 200000},
		{"a semi join", many("HASH_JOIN", "SEMI", "a.w = b.w"), ndv, 200000},
		{"an as-of join", many("ASOF_JOIN", "INNER", "a.w = b.w"), ndv, 200000},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := correctedRowsWith(t, c.root, c.ndv); math.Abs(got-c.want) > 1e-6*c.want {
				t.Errorf("%.3f rows, want %.3f", got, c.want)
			}
		})
	}
}

// A join of two short views that passes the check, under a join that does
// not: the join above is only seen with the product. 100,000 x 100,000 rows
// over 10 values is 1e9, under joinFloor; its output, 1,000,000 rows, joined
// with 100,000 more over 10 values is 1e10, past it. With the larger factor
// alone the first passed up 200,000 rows and the second came to 2e9.
func TestPlanJoinDanger_aJoinAboveTwoShortInputs(t *testing.T) {
	ndv := map[string]float64{"w": 10, "v": 10}
	below := bothJoin("HASH_JOIN", "INNER", "40000", "a.w = b.w", shortView(100000), shortView(100000))
	above := bothJoin("HASH_JOIN", "INNER", "8000", "a.w = c.v", below, unionPlanNode("READ_PARQUET", "", "100000"))
	got, err := planJoinDanger(planOf(t, above), ndv)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "a.w = c.v") || !strings.Contains(got, "1000000 x 100000") {
		t.Fatalf("the join above: %q", got)
	}
	// The join below alone passes.
	if got, err := planJoinDanger(planOf(t, below), ndv); err != nil || got != "" {
		t.Errorf("the join below: %q %v", got, err)
	}
}

// A filter, a GROUP BY or a top-N right over a UNION keeps its selectivity:
// it is raised by how far the UNION passes the sum of its inputs' estimates
// (5,100 / 1,100), not to the UNION's rows. A node that keeps every row (a
// projection, an ORDER BY) has DuckDB's estimate of the UNION as its own,
// here 1,000 where the inputs sum 1,100: it is raised to the UNION's rows, as
// before, and not below them.
func TestCorrectRows_oneInputOverAUnion(t *testing.T) {
	union := func(second string) map[string]any {
		return unionPlanNode("UNION", "", "", deadRows(), unionPlanNode("READ_PARQUET", "", second))
	}
	for _, c := range []struct {
		name string
		root map[string]any
		want float64
	}{
		{"a filter", unionPlanNode("FILTER", "", "200", union("100")), 200 * 5100.0 / 1100},
		{"a GROUP BY", unionPlanNode("HASH_GROUP_BY", "", "50", union("100")), 50 * 5100.0 / 1100},
		{"a top-N", unionPlanNode("TOP_N", "", "10", union("100")), 10 * 5100.0 / 1100},
		{"a projection", unionPlanNode("PROJECTION", "", "1000", union("100")), 5100},
		{"an ORDER BY", unionPlanNode("ORDER_BY", "", "1000", union("100")), 5100},
		// An input of no estimate: DuckDB's of the UNION is not known, and
		// the filter's own estimate stands in, as before.
		{"a filter over an input of no estimate", unionPlanNode("FILTER", "", "200", union("0")), 5000},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := correctedRows(t, c.root); math.Abs(got-c.want) > 1e-6 {
				t.Errorf("%.3f rows, want %.3f", got, c.want)
			}
		})
	}
}

// Five CH-benCHmark reports as the PostgreSQL port's copy plans them in
// fresh mode, every table with its pair and a tail of seven segments, over
// snapshot files stored typed (DuckDB 1.5.6, a live 200-warehouse copy), in
// DuckDB's order, in the order written and, for Q21, in the connected order
// the port writes; with the source's n_distinct. Their decisions do not move:
// Q9, Q10 and Q20 run as planned, Q5 in the order written, Q21 in the
// connected order. What moves is Q5 in DuckDB's order: its customer x orders
// join, both inputs 25 times short, passes the join with stock 1.2 million
// rows, the filtered orders' own count, where the larger factor alone passed
// 48,000 and left that join 1.6 times past the line.
func TestPlanJoinDanger_CHBenchmarkFreshMode(t *testing.T) {
	raw, err := os.ReadFile("testdata/joinguard_chbenchmark_fresh.json")
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		NDV   map[string]float64 `json:"ndv"`
		Typed map[string]struct {
			Plan      json.RawMessage `json:"plan"`
			Written   json.RawMessage `json:"plan_written_order"`
			Connected json.RawMessage `json:"plan_connected_order"`
		} `json:"typed"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	if len(p.NDV) == 0 || len(p.Typed) != 5 {
		t.Fatalf("%d columns with statistics, %d reports", len(p.NDV), len(p.Typed))
	}
	verdict := map[string][3]string{}
	for name, q := range p.Typed {
		var v [3]string
		for i, plan := range []json.RawMessage{q.Plan, q.Written, q.Connected} {
			if plan == nil {
				continue
			}
			if v[i], err = planJoinDanger(plan, p.NDV); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		verdict[name] = v
		decision := "as planned"
		switch {
		case v[0] == "":
		case v[1] == "":
			decision = "written order"
		case q.Connected != nil && v[2] == "":
			decision = "connected order"
		default:
			decision = "refused"
		}
		want := map[string]string{"Q5": "written order", "Q21": "connected order"}[name]
		if want == "" {
			want = "as planned"
		}
		if decision != want {
			t.Errorf("%s: %s, want %s (%q)", name, decision, want, v)
		}
	}
	m := regexp.MustCompile(`s_w_id = c_w_id of (\d+) x (\d+) `).FindStringSubmatch(verdict["Q5"][0])
	if m == nil {
		t.Fatalf("Q5 in DuckDB's order: %q", verdict["Q5"][0])
	}
	if right, _ := strconv.ParseFloat(m[2], 64); right < 1e6 {
		t.Errorf("Q5's customer x orders side: %s rows, want its 1.2 million", m[2])
	}
	if !strings.Contains(verdict["Q20"][1], "ol_i_id = s_i_id") {
		t.Errorf("Q20 in the order written: %q", verdict["Q20"][1])
	}
}
