package sqlsandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// The join check (Session.JoinNDV). DuckDB's join-order optimizer reads the
// copy's views with no statistics of their columns, and on some multi-table
// reports it picks an order whose intermediate result does not fit anywhere:
// a CH-benCHmark Q5 joined stock (20M rows) with the filtered orders (240k)
// on the warehouse alone, 200 values, about 2.4e10 rows, and ran out of
// memory after minutes; in the order written it answered in 5.5 s. Turning
// the optimizer off for every statement is worse elsewhere (Q2 went from 0.9
// to 6.9 s). So the statement's own plan is read first, in milliseconds,
// before anything runs:
//
//  1. EXPLAIN (FORMAT JSON) in the statement's own session and views.
//  2. Each join of two inputs is given an estimate of its output: left x
//     right (DuckDB's estimates of its inputs, raised where the copy's views
//     make them fall short: correctRows) over the product of
//     max(ndv(a), ndv(b)) for each a = b of its
//     conditions, that product capped at the larger input. ndv is the
//     source's own count of distinct values of the column (PostgreSQL's
//     pg_stats.n_distinct), which the copy does not have.
//  3. A join is dangerous when that estimate passes joinBlowup times its
//     larger input and joinFloor rows; a cross product (no condition at
//     all) when it passes joinBlowup times its larger input and
//     crossProductFloor rows.
//  4. A dangerous plan is planned again in the order written
//     (disabled_optimizers = 'join_order'); the statement runs in that order
//     when that plan has no dangerous join, and is refused before it runs
//     (JoinTooBigError) when it has one too.
//  5. For the PostgreSQL port (Session.TryConnectedJoinOrder), before that
//     refusal: a statement of a narrow shape is written again with its
//     tables in a connected order and planned in the order written
//     (joinconnected.go); it runs so when that plan has no dangerous join.
//
// What the check cannot read it leaves alone: a condition that is not a
// plain column = column (an expression, a range) is not counted, and a join
// with no plain equality is not judged; a column with no
// statistics or one whose name more than one table holds (the plan names
// columns without their table), a join that never gives more rows than one
// side (semi, anti, mark, single, as-of), a missing or zero estimate. Each
// is taken as selective: the check only ever stops what it can show. In the
// order written DuckDB estimates less: a bare table function or file read
// gets 0 (its estimator is part of the optimizer turned off) while the
// projection over it, which every view of the copy is, keeps its number, and
// a cross product writes no estimate of its own, so a join over one is not
// judged.
//
// The two bounds were set on the 22 CH-benCHmark reports. Over plain cast
// views (testdata) the check flags exactly Q5, Q8 and Q21 in DuckDB's order;
// Q5 and Q8 pass in the order written, and Q21 does not (a cross product of
// order_line and supplier, 6e11 rows). Over the copy's own views, with and
// without fresh mode's tails, it flags Q5 and Q21: Q5 gave no answer in 210 s
// in DuckDB's order and answered in 7.5 s in the order written, and Q21 ran
// out of memory in both. Not caught: Q9 over fresh-mode views, whose order
// keeps each join's output in proportion but builds a hash table from a
// side DuckDB takes for small. A cross product needs the floor because a ratio
// alone cannot tell Q21's from Q8's in the order written (1e5 x 1e4, which
// answers): both are 1e4 times their larger input.
//
// A join with conditions needs a floor too, for the same reason. On a live
// copy, under a write load that keeps new_order changing, DuckDB sometimes
// ordered Q3 as new_order joined with the filtered customers on warehouse
// and district: 1,686,128 x 1,237,764 estimated rows over 2,000 values,
// 1.0e9, past 100 times either side. Q3 answers in about 6 s on the copy in
// that order too, and it went to the source (60 s) instead. The joins that
// did not answer were estimated at 7.2e9 (Q8, over plain views), 2.4e10
// (Q5) and 1.2e11 (Q21); joinFloor sits between.

const (
	// joinBlowup is how many times its larger input a join's estimated
	// output may be before it is dangerous.
	joinBlowup = 100
	// joinFloor is the fewest rows a dangerous join with conditions gives.
	joinFloor = 3e9
	// crossProductFloor is the fewest rows a dangerous cross product gives.
	crossProductFloor = 1e10
)

// joinOrderWritten is wireResult.JoinOrder for a statement the check ran in
// the order written.
const joinOrderWritten = "written"

// joinDanger is the plan's verdict: planJoinDanger, a variable so a test can
// stand in for it.
var joinDanger = planJoinDanger

// planNode is one node of DuckDB's EXPLAIN (FORMAT JSON), with what the
// check reads of it.
type planNode struct {
	Name      string         `json:"name"`
	ExtraInfo map[string]any `json:"extra_info"`
	Children  []planNode     `json:"children"`
	// rows is the node's estimate as the check takes it (correctRows).
	rows float64
}

// correctRows sets the rows of n and of every node under it: DuckDB's own
// estimate, raised where DuckDB's is known to fall far short over the copy's
// views. A view read with its recent changes (fresh mode), and a snapshot
// with rows deleted since it was written, is a table's file anti-joined with
// what replaced or deleted its rows, in a UNION with the newer ones, and
// DuckDB takes each anti join to keep a fifth of its input: over the
// CH-benCHmark's tails it estimated stock, 20 million rows, at 844,417, and
// order_line, 60 million, at 2.5 million, which hides a join of the two from
// the check. So here an anti join keeps the larger of its inputs (it never
// keeps more), a UNION is the sum of its inputs (DuckDB writes none of its
// own), and any other node keeps DuckDB's estimate times the most any of its
// inputs was raised, so a filter's selectivity stands. How far an input was
// raised is measured against what DuckDB took it to be (duckDBRows): its
// estimate, and for a UNION, which carries none, the sum of its inputs'. Not
// against the node's own estimate, which is already past the node's
// selectivity: over a snapshot file that stores its columns typed (#3315)
// the view writes no cast between the file and its changes, DuckDB drops the
// projection, and raising CH-benCHmark Q17's join by its own estimate took a
// subquery of 2.5 million rows for 12.4 million and sent Q17 to the source;
// a filter, a GROUP BY or a top-N right over a UNION lost its selectivity the
// same way. That measure is taken for a join and for the nodes that drop rows
// (nodesThatDropRows) only: a node that keeps every row (a projection, an
// ORDER BY, a window) over a UNION has DuckDB's estimate of that UNION as its
// own, which can differ from the sum of the UNION's inputs, and is raised to
// the UNION's rows as it always was. When DuckDB's of an input is not known
// (a UNION with an input of no estimate) the node's own estimate stands in,
// as it always has.
//
// A join both of whose inputs DuckDB took short (bothShort) is raised by the
// product of the two factors. DuckDB estimates a join as its inputs' rows
// over a divisor it takes from the tables under them, which the anti joins do
// not shrink: on the CH-benCHmark's tails both inputs of orders joined with
// order_line are 25 times short, and DuckDB's 96,200 rows times 625 is the
// join's 60 million, where 25 alone gave 2.4 million. Raising a join by the
// larger factor alone passed the join above it a fraction of its input. The
// product is capped at the check's own estimate of the join (joinOutput, the
// one judgeJoin judges it by), and never lowers what the larger factor gives:
// for a join on a key, that estimate stays near its larger input, and DuckDB
// counts conditions the check does not (Q17's ol_quantity < a lifts DuckDB's
// estimate of its join past both inputs, and 625 times it would be 6.9e10
// where the check's own is 1.5e9). ndv is as planJoinDanger's; without it, or
// with no plain column = column to read, the larger factor stands, as before.
// Without anti joins nothing changes.
func correctRows(n *planNode, ndv map[string]float64) float64 {
	own := estimatedRows(n)
	if len(n.Children) == 0 {
		n.rows = own
		return own
	}
	in := make([]float64, len(n.Children))
	for i := range n.Children {
		in[i] = correctRows(&n.Children[i], ndv)
	}
	t, _ := n.ExtraInfo["Join Type"].(string)
	switch t = strings.ToUpper(t); {
	case (t == "ANTI" || t == "RIGHT_ANTI") && len(in) == 2:
		n.rows = math.Max(in[0], in[1])
	case n.Name == "UNION":
		n.rows = 0
		for _, r := range in {
			n.rows += r
		}
	default:
		raise := 0.0
		// short[i]: how far DuckDB took input i short, 0 when not known.
		short := make([]float64, len(n.Children))
		join := len(n.Children) > 1 && (strings.Contains(n.Name, "JOIN") || n.Name == "CROSS_PRODUCT")
		for i := range n.Children {
			theirs := estimatedRows(&n.Children[i])
			if join || nodesThatDropRows[n.Name] {
				theirs = duckDBRows(&n.Children[i])
			}
			switch {
			case in[i] <= 0:
			case theirs > 0:
				short[i] = in[i] / theirs
				raise = math.Max(raise, short[i])
			case own > 0:
				raise = math.Max(raise, in[i]/own)
			}
		}
		n.rows = own
		if own > 0 && raise > 0 {
			n.rows = own * raise
		}
		if own > 0 && len(ndv) > 0 && bothShort(n, short) {
			if out, _, _, ok := joinOutput(n, in[0], in[1], ndv); ok && !math.IsNaN(out) {
				n.rows = math.Max(n.rows, math.Min(own*short[0]*short[1], out))
			}
		}
	}
	return n.rows
}

// nodesThatDropRows are the nodes of one input whose own estimate is already
// past their selectivity: raised by how far their input passes what DuckDB
// took it to be (duckDBRows), not to their input's rows.
var nodesThatDropRows = map[string]bool{
	"FILTER": true, "HASH_GROUP_BY": true, "PERFECT_HASH_GROUP_BY": true, "TOP_N": true, "LIMIT": true, "STREAMING_LIMIT": true,
}

// bothShort says whether n is a join the check judges (judgedJoin) both of
// whose inputs DuckDB took short, by short (how far, 0 when not known).
func bothShort(n *planNode, short []float64) bool {
	return judgedJoin(n) && short[0] > 1 && short[1] > 1
}

// duckDBRows is what DuckDB took n to be: its estimate, and for a UNION
// without one (DuckDB writes none) the sum of its inputs', each taken the
// same way. 0 when that is not known, a UNION with an input of no estimate
// among them.
func duckDBRows(n *planNode) float64 {
	own := estimatedRows(n)
	if own > 0 || n.Name != "UNION" || len(n.Children) == 0 {
		return own
	}
	sum := 0.0
	for i := range n.Children {
		r := duckDBRows(&n.Children[i])
		if r <= 0 {
			return 0
		}
		sum += r
	}
	return sum
}

// planJoinDanger says which join of plan, the JSON array EXPLAIN (FORMAT
// JSON) returns, is dangerous by the rule above, "" when none is. ndv is
// the distinct values of each column by lowercased name; without any, no
// join is.
func planJoinDanger(plan []byte, ndv map[string]float64) (string, error) {
	var roots []planNode
	if err := json.Unmarshal(plan, &roots); err != nil {
		return "", fmt.Errorf("read the copy's plan: %w", err)
	}
	if len(ndv) == 0 {
		return "", nil
	}
	worst := dangerJoin{}
	for i := range roots {
		correctRows(&roots[i], ndv)
		worst = worstJoin(&roots[i], ndv, worst)
	}
	return worst.why, nil
}

// dangerJoin is a dangerous join: why, and the rows it is estimated to give.
type dangerJoin struct {
	why  string
	rows float64
}

// worstJoin is the dangerous join at or under n estimated to give the most
// rows, worst when none gives more.
func worstJoin(n *planNode, ndv map[string]float64, worst dangerJoin) dangerJoin {
	if d := judgeJoin(n, ndv); d.why != "" && d.rows > worst.rows {
		worst = d
	}
	for i := range n.Children {
		worst = worstJoin(&n.Children[i], ndv, worst)
	}
	return worst
}

// joinTypesBounded are the join types whose output is never larger than the
// side they probe.
var joinTypesBounded = map[string]bool{
	"SEMI": true, "ANTI": true, "MARK": true, "SINGLE": true, "RIGHT_SEMI": true, "RIGHT_ANTI": true,
}

// judgedJoin says whether n is a join the check judges: a CROSS_PRODUCT or
// a join other than an as-of one, of two inputs, of a type whose output can
// be larger than the side it probes.
func judgedJoin(n *planNode) bool {
	cross := n.Name == "CROSS_PRODUCT"
	if !cross && (!strings.Contains(n.Name, "JOIN") || strings.Contains(n.Name, "ASOF")) {
		return false
	}
	if len(n.Children) != 2 {
		return false
	}
	t, _ := n.ExtraInfo["Join Type"].(string)
	return !joinTypesBounded[strings.ToUpper(t)]
}

// joinOutput is the check's own estimate of the rows join n gives from
// inputs of left and right rows, the rule of the file's comment: left x
// right over the product of max(ndv(a), ndv(b)) for each a = b of its
// conditions, that product (combo) capped at the larger input; left x right
// for a CROSS_PRODUCT with no condition. conds are its conditions. ok is
// false when there is no such estimate: a join of no condition that is not a
// CROSS_PRODUCT, or one none of whose conditions is a plain column = column.
func joinOutput(n *planNode, left, right float64, ndv map[string]float64) (out, combo float64, conds []string, ok bool) {
	conds = conditionsOf(n.ExtraInfo["Conditions"])
	if len(conds) == 0 {
		return left * right, 1, nil, n.Name == "CROSS_PRODUCT"
	}
	combo, pairs := 1.0, 0
	for _, c := range conds {
		a, b, ok := columnEquality(c)
		if !ok {
			continue
		}
		pairs++
		na, nb := ndv[a], ndv[b]
		if na <= 0 || nb <= 0 {
			// A column the check knows nothing of: taken as a selective
			// key, which caps the join at its larger input below.
			combo = math.Inf(1)
			break
		}
		// The larger of the two: each row of the side with fewer values
		// meets, on average, rows/ndv of the other, the usual estimate. The
		// smaller would make a column of few values joined to a key (every
		// amount = 1 against ids 1..n) look like a cross product.
		combo *= math.Max(math.Max(na, nb), 1)
	}
	if pairs == 0 {
		return 0, 0, conds, false
	}
	combo = math.Min(combo, math.Max(left, right))
	return left * right / combo, combo, conds, true
}

// judgeJoin is n alone as a dangerous join, the zero value when it is not
// one or not dangerous.
func judgeJoin(n *planNode, ndv map[string]float64) dangerJoin {
	if !judgedJoin(n) {
		return dangerJoin{}
	}
	left, right := n.Children[0].rows, n.Children[1].rows
	if left <= 0 || right <= 0 {
		return dangerJoin{}
	}
	out, combo, conds, ok := joinOutput(n, left, right, ndv)
	if !ok {
		return dangerJoin{}
	}
	larger := math.Max(left, right)
	if len(conds) == 0 {
		if out > joinBlowup*larger && out > crossProductFloor {
			return dangerJoin{fmt.Sprintf("%s of %.0f x %.0f estimated rows gives %.1e rows", n.Name, left, right, out), out}
		}
		return dangerJoin{}
	}
	if out > joinBlowup*larger && out > joinFloor {
		return dangerJoin{fmt.Sprintf("%s on %s of %.0f x %.0f estimated rows over %.0f distinct values gives %.1e rows",
			n.Name, strings.Join(conds, " AND "), left, right, combo, out), out}
	}
	return dangerJoin{}
}

// estimatedRows is a node's Estimated Cardinality, 0 when it has none or it
// cannot be read. DuckDB writes it as a string.
func estimatedRows(n *planNode) float64 {
	var s string
	switch v := n.ExtraInfo["Estimated Cardinality"].(type) {
	case string:
		s = v
	case float64:
		return v
	default:
		return 0
	}
	s = strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(s, ",", "")), "~")
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0
	}
	return f
}

// conditionsOf is a join's Conditions, which DuckDB writes as one string for
// one condition and as a list for several.
func conditionsOf(v any) []string {
	var out []string
	switch c := v.(type) {
	case string:
		for _, part := range strings.Split(c, " AND ") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	case []any:
		for _, e := range c {
			if s, ok := e.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
	}
	return out
}

// planIdent is one name of a column in a plan's condition, bare or quoted;
// planEquality a condition that is exactly one column, perhaps qualified,
// equal to another.
const planIdent = `(?:"(?:[^"]|"")+"|[\p{L}_][\p{L}\p{N}_$]*)`

var (
	planIdentRe  = regexp.MustCompile(planIdent)
	planEquality = regexp.MustCompile(`^\s*(` + planIdent + `(?:\.` + planIdent + `)*)\s*=\s*(` + planIdent + `(?:\.` + planIdent + `)*)\s*$`)
)

// columnEquality reads cond as a = b of two columns, each by its own
// lowercased name (the last part of a qualified one, unquoted).
func columnEquality(cond string) (a, b string, ok bool) {
	m := planEquality.FindStringSubmatch(cond)
	if m == nil {
		return "", "", false
	}
	return lastName(m[1]), lastName(m[2]), true
}

func lastName(qualified string) string {
	parts := planIdentRe.FindAllString(qualified, -1)
	p := parts[len(parts)-1]
	if strings.HasPrefix(p, `"`) {
		p = strings.ReplaceAll(p[1:len(p)-1], `""`, `"`)
	}
	return strings.ToLower(p)
}

// joinCheck is what the check decided for a statement in the worker.
type joinCheck struct {
	// written: run it in the order written.
	written bool
	// connected: run it in the order written, as this text, the statement
	// written again in a connected order of its tables (joinconnected.go),
	// whose order is order. Set with written.
	connected *connectedRewrite
	// connectedNote: why the connected order was tried and not used, with
	// a refusal.
	connectedNote connectedNote
	// err: the statement's context ended while the check ran; it is that
	// error, not a refusal.
	err error
	// refusal: do not run it, and why.
	refusal string
	// skipped: the check could not be made, and why; the statement runs as
	// it would without one.
	skipped string
}

// checkJoins runs the check on conn, the statement's session with its views
// and settings in place and not yet locked (the order written is a SET).
// skipCommonSubplan is the session's own (Session.SkipCommonSubplan), kept in
// the list the order written replaces. tryConnected is
// Session.TryConnectedJoinOrder: a statement dangerous in both orders is
// tried in a connected order of its tables before it is refused.
func checkJoins(ctx context.Context, conn *sql.Conn, statement string, ndv map[string]float64, skipCommonSubplan, tryConnected bool) joinCheck {
	plan, err := explainJSON(ctx, conn, statement)
	if err != nil {
		return joinCheck{skipped: "the copy's plan could not be had: " + firstLine(err.Error())}
	}
	first, err := joinDanger(plan, ndv)
	if err != nil {
		return joinCheck{skipped: err.Error()}
	}
	if first == "" {
		return joinCheck{}
	}
	// The order DuckDB picked is dangerous. Whatever happens next, the
	// statement does not run in it.
	refuse := func(written string) joinCheck {
		return joinCheck{refusal: "a join of the statement on the copy is estimated far past its inputs in the copy's join order (" + first +
			") and in the order written (" + written + "), so it was not run there"}
	}
	if _, err := conn.ExecContext(ctx, disabledOptimizersSQL(true, skipCommonSubplan)); err != nil {
		return refuse("it could not be planned: " + firstLine(err.Error()))
	}
	plan, err = explainJSON(ctx, conn, statement)
	if err != nil {
		return refuse("it could not be planned: " + firstLine(err.Error()))
	}
	second, err := joinDanger(plan, ndv)
	switch {
	case err != nil:
		return refuse(err.Error())
	case second != "":
		if tryConnected {
			rw, note := checkConnected(ctx, conn, statement, ndv, skipCommonSubplan)
			switch {
			case note.err != nil:
				// The statement's time is over: not a refusal of its joins.
				return joinCheck{err: note.err}
			case note.why == "":
				return joinCheck{written: true, connected: &rw}
			}
			refused := refuse(second)
			refused.connectedNote = note
			return refused
		}
		return refuse(second)
	}
	return joinCheck{written: true}
}

// checkConnected is the third order of checkJoins: the statement written
// again in a connected order of its tables (joinconnected.go), and planned in
// the order written, which is in place when it is called and when it
// returns. ok only when there is such an order and its plan has no dangerous
// join; otherwise nothing changes.
func checkConnected(ctx context.Context, conn *sql.Conn, statement string, ndv map[string]float64, skipCommonSubplan bool) (connectedRewrite, connectedNote) {
	failed := func(what string, err error) connectedNote {
		return connectedNote{why: what + ": " + firstLine(err.Error()), failed: true, err: ctx.Err()}
	}
	// The tables' estimates in the session's own order, then the order
	// written back in place for the plan of the new text and its run.
	if _, err := conn.ExecContext(ctx, ownOptimizersSQL(skipCommonSubplan)); err != nil {
		return connectedRewrite{}, failed("the session's own optimizers could not be set", err)
	}
	rw, note := connectedOrderSQL(ctx, conn, statement, sessionTableFacts(ctx, conn))
	if _, err := conn.ExecContext(ctx, disabledOptimizersSQL(true, skipCommonSubplan)); err != nil {
		return connectedRewrite{}, failed("the order written could not be set again", err)
	}
	if note.why != "" {
		note.err = ctx.Err()
		return connectedRewrite{}, note
	}
	plan, err := explainJSON(ctx, conn, rw.text)
	if err != nil {
		return connectedRewrite{}, failed("the statement in a connected order could not be planned", err)
	}
	third, err := joinDanger(plan, ndv)
	switch {
	case err != nil:
		return connectedRewrite{}, failed("the plan in a connected order could not be read", err)
	case third != "":
		return connectedRewrite{}, connectedNote{why: "a join is estimated far past its inputs in the connected order " + strings.Join(rw.order, ", ") + " too (" + third + ")"}
	}
	return rw, connectedNote{}
}

// checkJoinsWritten is checkJoins for a statement that runs in the order
// written already (Session.KeepJoinOrder, whose SET is in place): its plan in
// that order alone, refused when a join there is estimated far past its
// inputs. Nothing is planned in the copy's own order, and the statement is
// never moved to another: a pass runs it as it was going to run.
func checkJoinsWritten(ctx context.Context, conn *sql.Conn, statement string, ndv map[string]float64) joinCheck {
	plan, err := explainJSON(ctx, conn, statement)
	if err != nil {
		return joinCheck{skipped: "the copy's plan could not be had: " + firstLine(err.Error())}
	}
	danger, err := joinDanger(plan, ndv)
	switch {
	case err != nil:
		return joinCheck{skipped: err.Error()}
	case danger == "":
		return joinCheck{}
	}
	return joinCheck{refusal: "a join of the statement on the copy is estimated far past its inputs in the order written (" + danger +
		"), which the statement runs in, so it was not run there"}
}

// disabledOptimizersSQL is the session's one SET of DuckDB's
// disabled_optimizers, "" when it turns none off: join_order for the joins
// in the order written (Session.KeepJoinOrder, or the join check), and
// common_subplan for the PostgreSQL port (Session.SkipCommonSubplan). A SET
// replaces the whole list, so every writer of it goes through here.
func disabledOptimizersSQL(keepJoinOrder, skipCommonSubplan bool) string {
	var off []string
	if keepJoinOrder {
		off = append(off, "join_order")
	}
	if skipCommonSubplan {
		off = append(off, "common_subplan")
	}
	if len(off) == 0 {
		return ""
	}
	return "SET disabled_optimizers = '" + strings.Join(off, ",") + "'"
}

// explainJSON is DuckDB's plan of statement as EXPLAIN (FORMAT JSON) writes
// it: the value of its one row.
func explainJSON(ctx context.Context, conn *sql.Conn, statement string) ([]byte, error) {
	rows, err := conn.QueryContext(ctx, "EXPLAIN (FORMAT JSON) "+statement)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, errors.New("EXPLAIN answered no row")
	}
	cells := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range cells {
		ptrs[i] = &cells[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	// explain_key, explain_value: the plan is the value, the last column.
	for i, c := range cols {
		if c == "explain_value" {
			return []byte(cells[i].String), nil
		}
	}
	return []byte(cells[len(cells)-1].String), nil
}
