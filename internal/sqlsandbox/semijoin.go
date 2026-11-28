package sqlsandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The filters a join with a filtered small table implies (semijoin
// filters), added under the join check (Session.JoinNDV) when
// Session.ImpliedInFilters is on: the PostgreSQL port.
//
// The CH-benCHmark's Q9, Q5 and Q21 are the case. Each joins its largest
// tables (order_line, stock, customer) with a small one that a literal
// filters (item by i_data LIKE '%bb', 27 of 100,000 rows; nation by its
// name; region by its name), and the filter reaches the large tables only
// at the last join: 60 million rows of order_line went through every join
// of Q9 before the 27 items cut them to 16,128. With the filter the small
// side implies added to the large table it joins, the large table is cut as
// it is read:
//
//	Q9:  ... AND ol_i_id IN (SELECT i_id FROM item WHERE i_data LIKE '%bb')
//
// On a copy of 200 warehouses (DuckDB 1.5.6, 3 threads) Q9 went from 14.1
// to 6.9 s of CPU, Q5 from 14.4 to 9.4 s and Q21 from 14.6 to 11.7 s, with
// the same answers.
//
// The filter is implied: in a FROM of cross products every condition of
// WHERE is applied to the same rows, so a row of the large table that
// reaches the answer has, through col = small.key, a row of the small group
// that passes all of the group's own conditions; the IN keeps exactly the
// large table's rows that have one. An IN never repeats a row, and a NULL
// on either side is dropped by both (NULL = x is not true, nor is NULL IN
// (...)).
//
// The rule, for one SELECT of the shape joinconnected.go writes again (a
// FROM of plain tables listed with commas, a WHERE that is an AND, no *,
// COLUMNS(...), #n, WITH or SAMPLE), and only when the statement calls no
// function of a new value per call and has no parameter (either would be
// read twice):
//
//   - a table is small when DuckDB estimates it at most 1% of the rows of
//     the largest table of the FROM (semijoinSmallShare), and more than 0;
//   - the small tables an = joins among themselves form groups;
//     a group counts when one of its conditions names one table of it
//     alone (a filter), and no condition taken holds a subquery;
//   - each condition large.expr = small.expr, each side naming one table,
//     the large one not small and the small one in a group that counts,
//     gives large.expr IN (SELECT small.expr FROM the group WHERE the
//     group's own conditions), the group's tables in a connected order of
//     theirs (joinconnected.go), so the subquery has no cross product of
//     two of them;
//   - only when both sides are numbers (DESCRIBE): a text or a date is
//     compared under the rules of each side's type, and an IN that cast a
//     row the join never reached could fail on it;
//   - only when the group keeps at most half of the small table's rows
//     (count(DISTINCT small.expr) run on the group, small tables only): a
//     filter that keeps almost all of them (Q16's NOT LIKE 'zz%') would be
//     a second read of the small table for nothing.
//
// Where the filter goes depends on who orders the joins:
//
//   - in the copy's own order, beside the WHERE's other conditions, where
//     DuckDB places it as it places every filter: Q9 runs so;
//   - in a fixed order (the check's order written or connected order: Q5,
//     Q21; or the order written a statement asks for, Session.KeepJoinOrder,
//     which the PostgreSQL port sets for a shape it remembers), DuckDB does not move a filter past a join it does not reorder,
//     and the IN would sit above the whole chain; so the large table is
//     read through a subquery in its own place of the FROM, under its own
//     name: FROM l1, orders, (SELECT * FROM stock WHERE ... IN (...)) AS
//     stock, supplier, nation. Every join of the chain then gets a subset
//     of the rows it got, so no join gives more rows than before.
//
// After the order is picked, so a statement keeps the order the check
// picked from the statement itself (joinconnected.go does not take a FROM
// with a subquery), and before the lock. The new text's plan is judged by
// the join check like every other: a dangerous plan runs the statement as
// it was. The new text must parse back to the tree asked for and give the
// statement's own columns (DESCRIBE), as joinconnected.go asks of its own;
// when a step does not work the statement runs as it is, and the parent
// logs a warning with a fixed note that holds nothing of the statement. A
// statement whose own columns do not bind runs as it is with no note: its
// error is its own.
//
// Accepted: the IN computes large.expr on every row of the large table that
// passes its own filters, where the join computed it only on the rows that
// reached it. An expression that fails on a row the join never reached
// (s_w_id * s_i_id past an INTEGER, a cast) makes the copy fail the
// statement, and the port sends it to the source, as for any statement the
// copy does not answer. The answer itself never changes.

// semijoinSmallShare: a table is small when the largest table of the FROM
// has at least this many times its rows.
const semijoinSmallShare = 100

// semijoinFailedNote begins the note of a rewrite that did not work. The
// rest names the step, never the engine's text, which can quote a row's
// value or the statement's.
const semijoinFailedNote = "the filters a join with a filtered small table implies could not be added"

// semijoinRewrite is what the rule did with a statement: text is what runs
// (the statement itself unless filters were added), added how many; note
// says why a step that did not work left it as it is; err that the session
// could not be put back in the order written (the statement must not run).
type semijoinRewrite struct {
	text  string
	added int
	note  string
	err   error
	// leftOut: why filters that were made were left out (the join check
	// found the plan with them dangerous), a fixed text.
	leftOut string
}

// semijoinLeftOutDanger is semijoinRewrite.leftOut for a plan the join
// check found dangerous with the filters.
const semijoinLeftOutDanger = "with them a join is estimated far past its inputs"

// semijoinLeftOutCount is semijoinRewrite.leftOut when every filter was
// dropped because the plan of its count was found dangerous.
const semijoinLeftOutCount = "the count of a small side is estimated far past its inputs"

// semijoinCountTimeout bounds all the counts of small sides of one
// statement together (semijoinFilters): they run before the statement and
// are not the statement's.
const semijoinCountTimeout = 10 * time.Second

// sjCond is what the rule reads of one condition of the WHERE: the FROM
// tables it names (by index), whether it holds a subquery, and for an =
// the tables each side names.
type sjCond struct {
	tables      []int
	sub         bool
	eq          bool
	left, right []int
}

// semijoinPick is one filter to add: the large table filtered and the =
// (by index of the WHERE's conditions) that joins it to the group, the
// large table on its left side or not; the group's tables in the order the
// subquery reads them, the group's own conditions, and the small table the
// = names.
type semijoinPick struct {
	big        int
	cond       int
	bigLeft    bool
	group      []int
	groupConds []int
	small      int
}

// semijoinPicks is the filters the rule adds, by the tables' row estimates
// and the conditions, before any type or count is read.
func semijoinPicks(rows []float64, conds []sjCond) []semijoinPick {
	most := 0.0
	for _, r := range rows {
		most = max(most, r)
	}
	small := make([]bool, len(rows))
	for i, r := range rows {
		small[i] = r > 0 && r*semijoinSmallShare <= most
	}
	allSmall := func(ts []int) bool {
		for _, t := range ts {
			if !small[t] {
				return false
			}
		}
		return len(ts) > 0
	}
	// The groups: the small tables a condition among small tables alone
	// joins, by union-find.
	root := make([]int, len(rows))
	for i := range root {
		root[i] = i
	}
	var find func(int) int
	find = func(i int) int {
		for root[i] != i {
			i = root[i]
		}
		return i
	}
	// Only an = joins two small tables into a group: the group is read
	// and counted before the statement runs (semijoinFilters), and a
	// condition of another kind between two of them could be a cross
	// product.
	for _, c := range conds {
		if !c.eq || c.sub || len(c.tables) < 2 || !allSmall(c.tables) {
			continue
		}
		for _, t := range c.tables[1:] {
			root[find(t)] = find(c.tables[0])
		}
	}
	filtered := map[int]bool{}
	for _, c := range conds {
		if !c.sub && len(c.tables) == 1 && small[c.tables[0]] {
			filtered[find(c.tables[0])] = true
		}
	}
	var picks []semijoinPick
	for ci, c := range conds {
		if !c.eq || c.sub {
			continue
		}
		for _, bigLeft := range []bool{true, false} {
			big, sm := c.left, c.right
			if !bigLeft {
				big, sm = c.right, c.left
			}
			if len(big) != 1 || small[big[0]] || len(sm) != 1 || !small[sm[0]] || !filtered[find(sm[0])] {
				continue
			}
			g := find(sm[0])
			var members, own []int
			for t := range rows {
				if small[t] && find(t) == g {
					members = append(members, t)
				}
			}
			at := map[int]int{}
			for i, t := range members {
				at[t] = i
			}
			var local [][]int
			for i, gc := range conds {
				if gc.sub || len(gc.tables) == 0 {
					continue
				}
				in := true
				for _, t := range gc.tables {
					if _, ok := at[t]; !ok {
						in = false
					}
				}
				if !in {
					continue
				}
				own = append(own, i)
				l := make([]int, len(gc.tables))
				for j, t := range gc.tables {
					l[j] = at[t]
				}
				local = append(local, l)
			}
			sub := make([]float64, len(members))
			for i, t := range members {
				sub[i] = rows[t]
			}
			order, why := connectedOrder(sub, local)
			group := members
			switch why {
			case "", "one table", whyWrittenConnected:
				if why == "" {
					group = make([]int, len(order))
					for i, o := range order {
						group[i] = members[o]
					}
				}
			default:
				continue
			}
			sort.Ints(own)
			picks = append(picks, semijoinPick{big: big[0], cond: ci, bigLeft: bigLeft, group: group, groupConds: own, small: sm[0]})
		}
	}
	return picks
}

// semijoinTemplates are the nodes the rule builds from, as DuckDB's parse
// writes them, read from DuckDB itself so no field is written here by hand:
// an IN of a subquery, a table read through a subquery under a name, an
// AND, a SELECT of one column and a count of distinct values.
type semijoinTemplates struct {
	in, derived, and, probe, count map[string]any
}

func readSemijoinTemplates(ctx context.Context, conn *sql.Conn) (semijoinTemplates, bool) {
	var t semijoinTemplates
	node := func(text string) map[string]any {
		doc, err := serializeSQL(ctx, conn, text)
		if err != nil {
			return nil
		}
		st, _ := listOf(doc["statements"])[0].(map[string]any)
		n, _ := st["node"].(map[string]any)
		return n
	}
	n := node("SELECT 1 FROM (SELECT * FROM t WHERE a IN (SELECT b FROM c WHERE d) AND e) AS t")
	if n == nil {
		return t, false
	}
	t.derived, _ = n["from_table"].(map[string]any)
	if t.derived == nil || t.derived["type"] != "SUBQUERY" {
		return t, false
	}
	inner := subqueryNode(t.derived)
	if inner == nil {
		return t, false
	}
	t.and, _ = inner["where_clause"].(map[string]any)
	if t.and == nil || t.and["type"] != "CONJUNCTION_AND" || len(listOf(t.and["children"])) != 2 {
		return t, false
	}
	t.in, _ = listOf(t.and["children"])[0].(map[string]any)
	if t.in == nil || t.in["class"] != "SUBQUERY" || t.in["subquery_type"] != "ANY" || subqueryNode(t.in) == nil {
		return t, false
	}
	if t.probe, _ = serializeSQL(ctx, conn, "SELECT a FROM t WHERE b"); t.probe == nil {
		return t, false
	}
	if t.count, _ = serializeSQL(ctx, conn, "SELECT count(DISTINCT a) FROM t WHERE b"); t.count == nil {
		return t, false
	}
	return t, true
}

// subqueryNode is the SELECT node of a subquery expression or table, nil
// when it has none.
func subqueryNode(n map[string]any) map[string]any {
	sq, _ := n["subquery"].(map[string]any)
	if sq == nil {
		return nil
	}
	node, _ := sq["node"].(map[string]any)
	if node == nil || node["type"] != "SELECT_NODE" {
		return nil
	}
	return node
}

// andOf is the AND of conds (a copy of the template), or the one condition.
func andOf(and map[string]any, conds []any) any {
	if len(conds) == 1 {
		return conds[0]
	}
	out := cloneJSON(and).(map[string]any)
	out["children"] = conds
	return out
}

// holds reports whether e holds a node of class (SUBQUERY, PARAMETER)
// anywhere, its subqueries included.
func holds(e any, class string) bool {
	switch t := e.(type) {
	case map[string]any:
		if t["class"] == class || t["type"] == class {
			return true
		}
		for _, v := range t {
			if holds(v, class) {
				return true
			}
		}
	case []any:
		for _, v := range t {
			if holds(v, class) {
				return true
			}
		}
	}
	return false
}

// semijoinFilters adds, on conn (the statement's session, its views in
// place), the filters statement's joins with filtered small tables imply:
// in a fixed order (the order written is in place and the statement runs
// in it) each large table filtered is read through a subquery in its own
// place of the FROM, otherwise the filters join the WHERE. facts says what
// each FROM table holds, read in the session's own optimizers. It never
// fails: a statement it does not rewrite comes back byte for byte.
//
// danger, when not nil, judges the plan of each count of a small side
// before it runs (the join check's rule); nil runs them unjudged.
func semijoinFilters(ctx context.Context, conn *sql.Conn, statement string, fixed bool, facts func(ref string) (tableFacts, error), danger func(plan []byte) (string, error)) semijoinRewrite {
	keep := semijoinRewrite{text: statement}
	failed := func(step string) semijoinRewrite {
		return semijoinRewrite{text: statement, note: semijoinFailedNote + ": " + step}
	}
	doc, err := serializeSQL(ctx, conn, statement)
	if err != nil {
		return failed("the statement could not be parsed")
	}
	if callsVolatile(doc) || holds(doc, "PARAMETER") {
		return keep
	}
	node, why := connectedShape(doc)
	if why != "" {
		return keep
	}
	tables, why := fromTables(node["from_table"])
	if why != "" || len(tables) < 2 {
		return keep
	}
	conjuncts, why := whereConjuncts(node["where_clause"])
	if why != "" {
		return keep
	}
	// The statement's own columns: one that does not bind fails as it is,
	// and that is not this rule's failure to report.
	own, err := describeResult(ctx, conn, statement)
	if err != nil {
		return keep
	}
	info := make([]tableFacts, len(tables))
	read := map[string]tableFacts{}
	for i, t := range tables {
		f, ok := read[t.ref]
		if !ok {
			if f, err = facts(t.ref); err != nil {
				return failed("a table of the FROM could not be read")
			}
			read[t.ref] = f
		}
		info[i] = f
	}
	tablesOf := func(e any) ([]int, bool) {
		got, why := conditionTables([]any{e}, tables, info)
		if why != "" {
			return nil, false
		}
		return got[0], true
	}
	conds := make([]sjCond, len(conjuncts))
	for i, c := range conjuncts {
		ts, ok := tablesOf(c)
		if !ok {
			return keep
		}
		conds[i] = sjCond{tables: ts, sub: holds(c, "SUBQUERY")}
		m, _ := c.(map[string]any)
		if m["class"] == "COMPARISON" && m["type"] == "COMPARE_EQUAL" {
			l, lok := tablesOf(m["left"])
			r, rok := tablesOf(m["right"])
			if lok && rok {
				conds[i].eq, conds[i].left, conds[i].right = true, l, r
			}
		}
	}
	rows := make([]float64, len(info))
	for i := range info {
		rows[i] = info[i].rows
	}
	picks := semijoinPicks(rows, conds)
	// A large table named with its schema and no alias is left alone: in
	// a fixed order its subquery takes the table's name, and a column the
	// statement names schema.table.column would no longer bind.
	kept := picks[:0]
	for _, p := range picks {
		t := tables[p.big].node
		if a, _ := t["alias"].(string); a == "" {
			if s, _ := t["schema_name"].(string); s != "" {
				continue
			}
			if c, _ := t["catalog_name"].(string); c != "" {
				continue
			}
		}
		kept = append(kept, p)
	}
	picks = kept
	if len(picks) == 0 {
		return keep
	}
	tpl, ok := readSemijoinTemplates(ctx, conn)
	if !ok {
		return failed("the templates of the filter could not be parsed")
	}
	join, _ := node["from_table"].(map[string]any)
	// written is a statement doc of node as text; ok false when DuckDB
	// cannot write it.
	written := func(doc map[string]any) (string, bool) {
		raw, err := json.Marshal(doc)
		if err != nil {
			return "", false
		}
		var text string
		if err := conn.QueryRowContext(ctx, "SELECT json_deserialize_sql(?::JSON)::VARCHAR", string(raw)).Scan(&text); err != nil {
			return "", false
		}
		return text, true
	}
	// shaped is doc (probe or count) with its SELECT's one column e, its
	// FROM from and its WHERE where.
	shaped := func(doc map[string]any, e, from, where any) map[string]any {
		q := cloneJSON(doc).(map[string]any)
		st, _ := listOf(q["statements"])[0].(map[string]any)
		n, _ := st["node"].(map[string]any)
		if col := listOf(n["select_list"]); len(col) == 1 {
			if f, _ := col[0].(map[string]any); f != nil && f["class"] == "FUNCTION" {
				f["children"] = []any{cloneJSON(e)}
			} else {
				n["select_list"] = []any{cloneJSON(e)}
			}
		}
		n["from_table"] = cloneJSON(from)
		if where == nil {
			delete(n, "where_clause")
			n["where_clause"] = nil
		} else {
			n["where_clause"] = cloneJSON(where)
		}
		return q
	}
	typeOf := func(e, from, where any) (string, bool) {
		text, ok := written(shaped(tpl.probe, e, from, where))
		if !ok {
			return "", false
		}
		cols, err := describeResult(ctx, conn, text)
		if err != nil || len(cols) != 1 {
			return "", false
		}
		return cols[0][1], true
	}
	// The filters, by the large table each one filters.
	adds := map[int][]any{}
	var order []int
	// One time bound for all the counts, and each count once.
	cctx, cancel := context.WithTimeout(ctx, semijoinCountTimeout)
	defer cancel()
	counted := map[string]int64{}
	dangerousCounts := 0
	for _, p := range picks {
		cmp := conjuncts[p.cond].(map[string]any)
		bigSide, smallSide := cmp["left"], cmp["right"]
		if !p.bigLeft {
			bigSide, smallSide = smallSide, bigSide
		}
		from := crossChain(join, tables, p.group)
		if len(p.group) == 1 {
			from = tables[p.group[0]].node
		}
		from = cloneJSON(from).(map[string]any)
		var gc []any
		for _, i := range p.groupConds {
			gc = append(gc, cloneJSON(conjuncts[i]))
		}
		where := andOf(tpl.and, gc)
		bt, ok1 := typeOf(bigSide, tables[p.big].node, nil)
		st, ok2 := typeOf(smallSide, from, where)
		if !ok1 || !ok2 {
			return failed("the type of a side of a join could not be read")
		}
		if !numericTypes[baseType(bt)] || !numericTypes[baseType(st)] {
			continue
		}
		text, ok := written(shaped(tpl.count, smallSide, from, where))
		if !ok {
			return failed("the count of the small side could not be written")
		}
		// The count runs before the statement: judged first as the join
		// check judges a statement, and bounded in time.
		count, seen := counted[text]
		if !seen {
			if danger != nil {
				plan, err := explainJSON(ctx, conn, text)
				if err != nil {
					return failed("the count of the small side could not be planned")
				}
				if d, err := danger(plan); err != nil {
					return failed("the plan of the count of the small side could not be read")
				} else if d != "" {
					dangerousCounts++
					continue
				}
			}
			if err := conn.QueryRowContext(cctx, text).Scan(&count); err != nil {
				if cctx.Err() != nil {
					return failed("the counts of the small sides took longer than " + semijoinCountTimeout.String())
				}
				return failed("the small side could not be counted")
			}
			counted[text] = count
		}
		if float64(count)*2 > rows[p.small] {
			continue
		}
		in := cloneJSON(tpl.in).(map[string]any)
		in["child"] = cloneJSON(bigSide)
		sub := subqueryNode(in)
		sub["select_list"] = []any{cloneJSON(smallSide)}
		sub["from_table"] = from
		sub["where_clause"] = where
		if _, seen := adds[p.big]; !seen {
			order = append(order, p.big)
		}
		adds[p.big] = append(adds[p.big], in)
	}
	added := 0
	for _, b := range order {
		added += len(adds[b])
	}
	if added == 0 {
		if dangerousCounts > 0 {
			keep.leftOut = semijoinLeftOutCount
		}
		return keep
	}
	if fixed {
		for _, b := range order {
			t := tables[b].node
			inner := cloneJSON(t).(map[string]any)
			d := cloneJSON(tpl.derived).(map[string]any)
			name, _ := t["alias"].(string)
			if name == "" {
				name, _ = t["table_name"].(string)
			}
			d["alias"] = name
			dn := subqueryNode(d)
			dn["from_table"] = inner
			dn["where_clause"] = andOf(tpl.and, adds[b])
			// In place: the FROM's chain holds t itself.
			for k := range t {
				delete(t, k)
			}
			for k, v := range d {
				t[k] = v
			}
		}
	} else {
		all := append([]any{}, conjuncts...)
		for _, b := range order {
			all = append(all, adds[b]...)
		}
		node["where_clause"] = andOf(tpl.and, all)
	}
	want, err := json.Marshal(doc)
	if err != nil {
		return failed("the statement with the filters could not be written")
	}
	text, ok := written(doc)
	if !ok {
		return failed("the statement with the filters could not be written")
	}
	// The text DuckDB wrote must parse to the tree asked for.
	again, err := serializeSQL(ctx, conn, text)
	if err != nil {
		return failed("the statement with the filters could not be parsed")
	}
	var asked any
	if err := decodeNumbers(want, &asked); err != nil {
		return failed("the statement with the filters could not be read")
	}
	if !reflect.DeepEqual(withoutLocations(asked), withoutLocations(again)) {
		return failed("the statement with the filters does not parse to the same statement")
	}
	// And give the statement's own columns.
	theirs, err := describeResult(ctx, conn, text)
	if err != nil || !reflect.DeepEqual(own, theirs) {
		return failed("the statement with the filters does not give the statement's own columns")
	}
	return semijoinRewrite{text: text, added: added}
}

// checkSemijoins is semijoinFilters under the join check, on conn (the
// statement's session, not yet locked) after the check picked the order:
// fixed when the statement runs in the order written (the check's SET is in
// place), the copy's own order otherwise. The tables' estimates are read in
// the session's own optimizers, and the order written put back after. The
// new text's plan is judged as the check judged the statement's: a
// dangerous one, or one that cannot be read, runs the statement as it was.
func checkSemijoins(ctx context.Context, conn *sql.Conn, statement string, ndv map[string]float64, fixed, skipCommonSubplan bool) (out semijoinRewrite) {
	failed := func(step string) semijoinRewrite {
		return semijoinRewrite{text: statement, note: semijoinFailedNote + ": " + step}
	}
	if fixed {
		if _, err := conn.ExecContext(ctx, ownOptimizersSQL(skipCommonSubplan)); err != nil {
			// The order written is still in place: the statement runs in it.
			return failed("the session's own optimizers could not be set")
		}
	}
	rw := func() (rw semijoinRewrite) {
		// A panic of the rewrite is a step that did not work: the
		// statement runs as it came, in the order picked.
		defer func() {
			if r := recover(); r != nil {
				rw = failed(fmt.Sprintf("the rewrite stopped (%T at %s)", r, panicSite()))
			}
		}()
		return semijoinFilters(ctx, conn, statement, fixed, sessionTableFacts(ctx, conn),
			func(plan []byte) (string, error) { return joinDanger(plan, ndv) })
	}()
	if fixed {
		if _, err := conn.ExecContext(ctx, disabledOptimizersSQL(true, skipCommonSubplan)); err != nil {
			// Not in the order the check picked: the statement must not run.
			return semijoinRewrite{text: statement, err: err}
		}
	}
	if rw.added == 0 {
		return rw
	}
	plan, err := explainJSON(ctx, conn, rw.text)
	if err != nil {
		return failed("the statement with the filters could not be planned")
	}
	danger, err := joinDanger(plan, ndv)
	switch {
	case err != nil:
		return failed("the plan of the statement with the filters could not be read")
	case danger != "":
		return semijoinRewrite{text: statement, leftOut: semijoinLeftOutDanger}
	}
	return rw
}

// panicSite is the file and line of this package's code where the panic
// being recovered was raised: fixed text, nothing of the statement.
func panicSite() string {
	pc := make([]uintptr, 32)
	frames := runtime.CallersFrames(pc[:runtime.Callers(3, pc)])
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, "/internal/sqlsandbox.") && !strings.Contains(f.Function, "panicSite") &&
			!strings.Contains(f.Function, "checkSemijoins.func") {
			return filepath.Base(f.File) + ":" + strconv.Itoa(f.Line)
		}
		if !more {
			return "unknown"
		}
	}
}

// logSemijoinFilters says what the rule did with out's statement: a
// warning when a step did not work (its fixed note), info when the text
// with filters added failed in the engine (the count only: the engine's
// text can quote a row's value), debug when it added filters.
func logSemijoinFilters(out wireResult) {
	switch {
	case out.SemijoinFiltersNote != "":
		slog.Warn("sql on the copy: the filters a join with a filtered small table implies were not added; the statement ran as it was", "why", out.SemijoinFiltersNote)
	case out.SemijoinFilters > 0 && out.Error != nil && out.Error.Kind == errQuery:
		slog.Info("sql on the copy: a statement failed in the engine with the filters its joins with filtered small tables imply added", "added", out.SemijoinFilters)
	case out.SemijoinFilters > 0:
		slog.Debug("sql on the copy: added the filters the joins of a statement with filtered small tables imply", "added", out.SemijoinFilters)
	case out.SemijoinFiltersLeftOut != "":
		slog.Debug("sql on the copy: the filters a join with a filtered small table implies were left out", "why", out.SemijoinFiltersLeftOut)
	}
}
