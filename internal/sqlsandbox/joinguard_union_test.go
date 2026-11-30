package sqlsandbox

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
)

// A join whose input is a UNION (#3315). DuckDB writes no estimate of its own
// for a UNION, and over a view of the copy that reads a table with its
// changes (a pair, a tail) a join can take that UNION as its input directly:
// a snapshot file that stores its columns typed leaves no cast between them,
// so DuckDB drops the projection that held its estimate. How far DuckDB fell
// short there is measured against what it estimated for the UNION, the sum
// of its inputs, and not against the join's own estimate, which is already
// past the join's selectivity.

// unionPlanNode is a plan node of DuckDB's EXPLAIN (FORMAT JSON), est its
// Estimated Cardinality ("" for none).
func unionPlanNode(name, joinType, est string, children ...map[string]any) map[string]any {
	extra := map[string]any{}
	if joinType != "" {
		extra["Join Type"] = joinType
	}
	if est != "" {
		extra["Estimated Cardinality"] = est
	}
	ch := []any{}
	for _, c := range children {
		ch = append(ch, c)
	}
	return map[string]any{"name": name, "extra_info": extra, "children": ch}
}

// correctedRows is correctRows of the plan whose root is root.
func correctedRows(t *testing.T, root map[string]any) float64 {
	t.Helper()
	var roots []planNode
	if err := json.Unmarshal(planOf(t, root), &roots); err != nil {
		t.Fatal(err)
	}
	return correctRows(&roots[0], nil)
}

// deadRows is a table's file (5,000 rows) anti-joined with its dead rows, which
// DuckDB takes to keep a fifth of it.
func deadRows() map[string]any {
	return unionPlanNode("HASH_JOIN", "ANTI", "1000", unionPlanNode("READ_PARQUET", "", "5000"), unionPlanNode("READ_PARQUET", "", "10"))
}

func TestCorrectRows_aJoinOverAUnion(t *testing.T) {
	read := func(est string) map[string]any { return unionPlanNode("READ_PARQUET", "", est) }
	join := func(est string, left map[string]any) map[string]any {
		return unionPlanNode("HASH_JOIN", "INNER", est, left, read("50"))
	}
	for _, c := range []struct {
		name string
		root map[string]any
		want float64
	}{
		// The UNION is 5,000 + 100 rows where DuckDB took 1,000 + 100: the
		// join is raised by 5,100 / 1,100, not by 5,100 over its own 220.
		{"its inputs all have an estimate", join("220", unionPlanNode("UNION", "", "", deadRows(), read("100"))), 220 * 5100.0 / 1100},
		// One input with no estimate: what DuckDB took the UNION to be is not
		// known, and the join's own estimate stands in, as before.
		{"one input has none", join("220", unionPlanNode("UNION", "", "", deadRows(), read(""))), 5000},
		// An estimate of 0 is no estimate (the order written gives a bare file
		// read 0): the same.
		{"one input estimated at 0", join("220", unionPlanNode("UNION", "", "", deadRows(), read("0"))), 5000},
		// Both inputs UNIONs: the join is raised by the most either was, as
		// any node is (5,100 / 1,100 each).
		{"both inputs", unionPlanNode("HASH_JOIN", "INNER", "300",
			unionPlanNode("UNION", "", "", deadRows(), read("100")), unionPlanNode("UNION", "", "", deadRows(), read("100"))), 300 * 5100.0 / 1100},
		// A node of two inputs that is not a join (a materialized CTE) keeps
		// the rule of one input.
		{"not a join", unionPlanNode("CTE", "", "220", unionPlanNode("UNION", "", "", deadRows(), read("100")), read("50")), 5100},
		// A UNION inside a UNION: DuckDB's is the sum of the sums.
		{"nested", join("300", unionPlanNode("UNION", "", "", unionPlanNode("UNION", "", "", deadRows(), read("100")), read("400"))), 300 * 5500.0 / 1500},
		// A UNION of one input is that input.
		{"one input", join("200", unionPlanNode("UNION", "", "", deadRows())), 200 * 5000.0 / 1000},
		// A UNION that carries an estimate of its own is taken at it.
		{"its own estimate", join("220", unionPlanNode("UNION", "", "2000", deadRows(), read("100"))), 220 * 5100.0 / 2000},
		// A node of one input over a UNION, the projection the text copy
		// has, keeps its rule: its own estimate is the UNION's.
		{"a projection over it", unionPlanNode("PROJECTION", "", "1000", unionPlanNode("UNION", "", "", deadRows(), read("100"))), 5100},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := correctedRows(t, c.root); math.Abs(got-c.want) > 1e-6 {
				t.Errorf("%.3f rows, want %.3f", got, c.want)
			}
		})
	}
}

// CH-benCHmark Q17 as the PostgreSQL port sent it to a live copy (60 million
// rows of order_line with a pair and a tail of seven segments beside it),
// planned by DuckDB 1.5.6 in its own join order and in the order written,
// over the snapshot file stored typed and over the same table as text, with
// the source's n_distinct of the columns it reads. Over the text file it ran
// on the copy; over the typed one the check took the subquery to be 12.4
// million rows where it had been 2.5 million, and sent Q17 to the source
// ("join too big"). Both now read the same.
func TestPlanJoinDanger_Q17OverATypedCopyWithATail(t *testing.T) {
	raw, err := os.ReadFile("testdata/joinguard_q17_typed_tail.json")
	if err != nil {
		t.Fatal(err)
	}
	type plans struct {
		Plan    json.RawMessage `json:"plan"`
		Written json.RawMessage `json:"plan_written_order"`
	}
	var p struct {
		NDV   map[string]float64 `json:"ndv"`
		Typed plans              `json:"typed"`
		Text  plans              `json:"text"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	if len(p.NDV) == 0 {
		t.Fatal("no statistics")
	}
	for name, q := range map[string]plans{"typed": p.Typed, "text": p.Text} {
		d, err := planJoinDanger(q.Plan, p.NDV)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if d != "" {
			t.Errorf("%s: flagged in DuckDB's order: %s", name, d)
		}
		// In the order written it joins order_line with order_line, as the
		// CH-benCHmark test above has it: still flagged, which is why that
		// order is only tried for a plan flagged in DuckDB's.
		w, err := planJoinDanger(q.Written, p.NDV)
		if err != nil {
			t.Fatalf("%s, in the order written: %v", name, err)
		}
		if !strings.Contains(w, "ol_i_id") {
			t.Errorf("%s, in the order written: %q, want the join of order_line with order_line", name, w)
		}
	}
}
