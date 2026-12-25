package sqlsandbox

import (
	"maps"
	"slices"
)

// BinaryUse is where a statement turns a value into text, read from the
// parse (#3741). The copy turns a BLOB into text by writing each byte that is
// not printable as \x and two digits, and holds every binary column of the
// source in a BLOB (BINARY, VARBINARY, BIT and spatial ones too), where MySQL
// uses the bytes themselves. Most calls refuse a BLOB on the copy, and the
// statement is then MySQL's; these take one and answer something else. The
// walk does not know a column's type: the caller, which does, decides
// (Reads).
type BinaryUse struct {
	// Texted are the columns whose value goes into a call that joins or
	// compares it as text (textedFunctions) or into a CAST to anything but
	// BINARY, whole: through a CASE, a COALESCE, a MIN and the others that
	// return a value as it is (bytesFrom), not through a call that makes
	// something else of it (HEX). TextedBytes says one of them takes the
	// result of a call that returns bytes whatever it is given
	// (bytesFunctions).
	Texted      []ColumnRef `json:"texted,omitempty"`
	TextedBytes bool        `json:"texted_bytes,omitempty"`
	// Hexed are the columns whose value goes into HEX, whole. MySQL prints a
	// BIT there as a number (801), the copy as the bytes it holds (0801).
	Hexed []ColumnRef `json:"hexed,omitempty"`
	// Carried are the select items, at any depth, that return a value whole:
	// a name in Texted or Hexed may be one of these and not a column. Empty
	// when there is nothing in Texted and Hexed to tell.
	Carried []CarriedValue `json:"carried,omitempty"`
	// Renamed says a value can go under a name its select item does not
	// give: a set operation puts it under the first part's, and a WITH or a
	// derived table may list its columns' names (`q(a, b)`).
	Renamed bool `json:"renamed,omitempty"`
	// Compared are the places that compare values with each other, or put
	// them in one column of a set operation (#3802). MySQL reads a BIT there
	// as a number, and a string beside it as one too ('a' is 0); the copy
	// compares the bytes it holds. Only the places where a side may be a
	// column, whole.
	Compared []Comparison `json:"compared,omitempty"`
	// Returned are the columns whose value a select item gives back whole
	// through something that is not the column itself (#3816): a MIN or a
	// MAX, a window function, COALESCE, IFNULL, IF, a CASE, a scalar
	// subquery and the others of wholeFunctions. MySQL and MariaDB return a
	// BIT there as its number in some plans and as its bytes in others
	// (MariaDB's MIN(bt) is 2049 with no GROUP BY and the bytes with one;
	// MySQL's is the bytes, and its MAX(bt) OVER () the number), and the
	// copy always the bytes it holds. And every item of a SELECT DISTINCT
	// with an ORDER BY, the column itself too: both servers return a BIT
	// column as a number from the table they sort there. The items of the
	// statement and of the queries in its FROM and its WITH, at any depth;
	// not those of a subquery in an expression, whose value is compared or
	// counted and not returned, but for a scalar one inside an item.
	// ReturnedStar says such a SELECT DISTINCT has a star.
	Returned     []ColumnRef `json:"returned,omitempty"`
	ReturnedStar bool        `json:"returned_star,omitempty"`
}

// Comparison is one place that compares values: an operator (=, <, IN,
// BETWEEN, IS DISTINCT FROM, the WHEN of a CASE with an operand), a
// comparison with a subquery's rows, NULLIF, a join's USING column, or one
// column of a UNION, INTERSECT or EXCEPT. Rows are compared item by item.
type Comparison struct {
	Sides []ComparedSide `json:"sides"`
}

// ComparedSide is one of the values a Comparison compares: the columns it
// may be, whole (as in CarriedValue), and Column, the name of the one column
// it is when it is nothing else: a column reference, its MIN or MAX, or a
// subquery that returns one of those. Star says it is a star's columns, or
// the rows of a query the walk does not read.
type ComparedSide struct {
	Columns []ColumnRef `json:"columns,omitempty"`
	Column  string      `json:"column,omitempty"`
	Star    bool        `json:"star,omitempty"`
}

// CarriedValue is one select item that returns a value whole: the name it
// gives it ("" when it gives none), the columns the value may come from, and
// whether it may be the bytes of a call (BinaryUse.TextedBytes).
type CarriedValue struct {
	Name    string      `json:"name,omitempty"`
	Columns []ColumnRef `json:"columns,omitempty"`
	Bytes   bool        `json:"bytes,omitempty"`
}

// textedFunctions take a BLOB on the copy and answer otherwise than MySQL:
// CONCAT and CONCAT_WS write it as text, LEAST and GREATEST skip a NULL
// beside it. Measured over the string functions of MySQL 8.4 and MariaDB
// 11.4 (TestIntegrationBinaryToText); the rest refuse a BLOB, or answer as
// MySQL does (MD5, SHA1, TO_BASE64, REPEAT, HEX but of a BIT).
var textedFunctions = map[string]bool{"concat": true, "concat_ws": true, "||": true, "least": true, "greatest": true}

// hexFunctions are HEX's names on the copy.
var hexFunctions = map[string]bool{"hex": true, "to_hex": true}

// bytesFunctions return a BLOB on the copy whatever they are given.
var bytesFunctions = map[string]bool{"unhex": true, "from_hex": true, "from_base64": true, "encode": true}

// wholeFunctions return one of their arguments as it is, or bytes made of
// it alone (REPEAT).
var wholeFunctions = map[string]bool{
	"min": true, "max": true, "any_value": true, "first": true, "last": true, "arbitrary": true,
	"first_value": true, "last_value": true, "nth_value": true, "lag": true, "lead": true,
	"coalesce": true, "ifnull": true, "nullif": true, "if": true, "repeat": true,
}

// collectBinaryUse fills r.Binary from a statement tree.
func collectBinaryUse(stmt any, r *Refs) {
	u := &r.Binary
	walkBinary(stmt, u)
	walkReturned(stmt, u)
	if len(u.Texted) == 0 && len(u.Hexed) == 0 && len(u.Compared) == 0 && len(u.Returned) == 0 {
		// Nothing a name could stand for.
		u.Carried, u.Renamed = nil, false
	}
}

func walkBinary(node any, u *BinaryUse) {
	switch v := node.(type) {
	case []any:
		for _, e := range v {
			walkBinary(e, u)
		}
	case map[string]any:
		if v["type"] == "SET_OPERATION_NODE" {
			u.Renamed = true
		}
		if v["type"] == "SET_OPERATION_NODE" || v["type"] == "RECURSIVE_CTE_NODE" {
			u.compare(rowsOf(v["left"]), rowsOf(v["right"]))
		}
		if names, _ := v["using_columns"].([]any); v["type"] == "JOIN" {
			for _, n := range names {
				col := map[string]any{"class": "COLUMN_REF", "column_names": []any{n}}
				u.compare(col, col)
			}
		}
		for _, k := range []string{"aliases", "column_name_alias"} {
			if names, _ := v[k].([]any); len(names) > 0 {
				u.Renamed = true
			}
		}
		if v["type"] == "SELECT_NODE" {
			items, _ := v["select_list"].([]any)
			for _, it := range items {
				carriedBy(it, u)
			}
		}
		switch v["class"] {
		case "CAST":
			if !castToBytes(v) {
				u.text(v["child"])
			}
		case "COMPARISON":
			u.compare(v["left"], v["right"])
		case "BETWEEN":
			u.compare(v["input"], v["lower"], v["upper"])
		case "OPERATOR":
			if t := v["type"]; t == "COMPARE_IN" || t == "COMPARE_NOT_IN" {
				operands, _ := v["children"].([]any)
				u.compare(operands...)
			}
		case "SUBQUERY":
			// IN (SELECT ...), = ANY and, under a NOT, ALL.
			if v["subquery_type"] == "ANY" {
				q, _ := v["subquery"].(map[string]any)
				u.compare(v["child"], rowsOf(q["node"]))
			}
		case "FUNCTION":
			f, _ := v["function_name"].(string)
			switch {
			case f == "nullif":
				operands, _ := v["children"].([]any)
				u.compare(operands...)
			case textedFunctions[f]:
				u.text(v["children"])
			case hexFunctions[f]:
				var from CarriedValue
				bytesFrom(v["children"], &from)
				u.Hexed = append(u.Hexed, from.Columns...)
			}
		}
		for _, k := range slices.Sorted(maps.Keys(v)) {
			walkBinary(v[k], u)
		}
	}
}

// walkReturned fills u.Returned and u.ReturnedStar from a statement tree.
func walkReturned(node any, u *BinaryUse) {
	switch v := node.(type) {
	case []any:
		for _, e := range v {
			walkReturned(e, u)
		}
	case map[string]any:
		if v["class"] == "SUBQUERY" {
			// A subquery in an expression: what it returns goes into the
			// expression. The scalar one of a select item is read with the
			// item (bytesFrom).
			return
		}
		if v["type"] == "SELECT_NODE" {
			sorted := distinctAndOrdered(v)
			items, _ := v["select_list"].([]any)
			for _, it := range items {
				m, _ := it.(map[string]any)
				switch {
				case m["class"] == "STAR":
					u.ReturnedStar = u.ReturnedStar || sorted
				case m["class"] != "COLUMN_REF" || sorted:
					var from CarriedValue
					bytesFrom(it, &from)
					u.Returned = append(u.Returned, from.Columns...)
				}
			}
		}
		for _, k := range slices.Sorted(maps.Keys(v)) {
			walkReturned(v[k], u)
		}
	}
}

// distinctAndOrdered says a SELECT has both a DISTINCT and an ORDER BY of
// its own.
func distinctAndOrdered(sel map[string]any) bool {
	mods, _ := sel["modifiers"].([]any)
	distinct, ordered := false, false
	for _, e := range mods {
		m, _ := e.(map[string]any)
		distinct = distinct || m["type"] == "DISTINCT_MODIFIER"
		ordered = ordered || m["type"] == "ORDER_MODIFIER"
	}
	return distinct && ordered
}

// text records what is turned into text.
func (u *BinaryUse) text(n any) {
	var from CarriedValue
	bytesFrom(n, &from)
	u.Texted = append(u.Texted, from.Columns...)
	u.TextedBytes = u.TextedBytes || from.Bytes
}

// compare records that the values of nodes are compared with each other.
// Rows of one length are compared item by item, which is also how the parts
// of a set operation are given (rowsOf); otherwise every item of a row is a
// side of its own, which says more is compared than is.
func (u *BinaryUse) compare(nodes ...any) {
	rows, width := make([][]any, len(nodes)), -1
	for i, n := range nodes {
		items, isRow := rowItems(n)
		switch {
		case !isRow:
			width = 0
		case width == -1:
			width = len(items)
		case width != len(items):
			width = 0
		}
		rows[i] = items
	}
	if width > 0 {
		for i := range width {
			items := make([]any, len(rows))
			for j, row := range rows {
				items[j] = row[i]
			}
			u.compare(items...)
		}
		return
	}
	var c Comparison
	may := false
	for i, n := range nodes {
		sides := []any{n}
		if rows[i] != nil {
			sides = rows[i]
		}
		for _, n := range sides {
			if side, ok := comparedSide(n); ok {
				c.Sides = append(c.Sides, side)
				may = may || side.Star || len(side.Columns) > 0
			}
		}
	}
	if may && len(c.Sides) > 1 {
		u.Compared = append(u.Compared, c)
	}
}

// rowsOf is the rows of a query as compare takes them: a row of its select
// items, or the query's own node when the walk cannot list them (a star
// among them, a part of a set operation that lists another number).
func rowsOf(n any) any {
	node, _ := n.(map[string]any)
	switch node["type"] {
	case "SELECT_NODE":
		items, _ := node["select_list"].([]any)
		for _, it := range items {
			if m, _ := it.(map[string]any); m["class"] == "STAR" {
				return node
			}
		}
		return map[string]any{"class": "FUNCTION", "function_name": "row", "children": items}
	case "SET_OPERATION_NODE":
		left, lok := rowItems(rowsOf(node["left"]))
		right, rok := rowItems(rowsOf(node["right"]))
		if lok && rok && len(left) == len(right) {
			// One column of the set operation is either part's.
			items := make([]any, len(left))
			for i := range left {
				items[i] = map[string]any{"class": "OPERATOR", "type": "OPERATOR_COALESCE", "children": []any{left[i], right[i]}}
			}
			return map[string]any{"class": "FUNCTION", "function_name": "row", "children": items}
		}
	}
	return node
}

// rowItems is the items of a row constructor.
func rowItems(n any) ([]any, bool) {
	m, _ := n.(map[string]any)
	if f, _ := m["function_name"].(string); m["class"] != "FUNCTION" || f != "row" {
		return nil, false
	}
	items, _ := m["children"].([]any)
	return items, len(items) > 0
}

// comparedSide reads one compared value. A NULL is none: it compares the
// same on both sides.
func comparedSide(n any) (ComparedSide, bool) {
	m, _ := n.(map[string]any)
	switch {
	case m["class"] == "STAR" || m["class"] == nil:
		// A star, or a query's node (rowsOf).
		return ComparedSide{Star: true}, true
	case m["class"] == "CONSTANT":
		value, _ := m["value"].(map[string]any)
		if null, _ := value["is_null"].(bool); null {
			return ComparedSide{}, false
		}
	}
	var from CarriedValue
	bytesFrom(n, &from)
	return ComparedSide{Columns: from.Columns, Column: oneColumn(n)}, true
}

// oneColumn is the name of the column a value is, when it is one column and
// nothing else, and "" otherwise.
func oneColumn(n any) string {
	m, _ := n.(map[string]any)
	switch m["class"] {
	case "COLUMN_REF":
		ref, _ := columnRefOf(m)
		return ref.Name
	case "FUNCTION", "WINDOW":
		f, _ := m["function_name"].(string)
		if args, _ := m["children"].([]any); (f == "min" || f == "max") && len(args) == 1 {
			return oneColumn(args[0])
		}
	case "SUBQUERY":
		if m["subquery_type"] == "SCALAR" {
			q, _ := m["subquery"].(map[string]any)
			if items, ok := rowItems(rowsOf(q["node"])); ok && len(items) == 1 {
				return oneColumn(items[0])
			}
		}
	}
	return ""
}

// carriedBy records a select item that returns a value whole. One that is a
// column under its own name is recorded too: under a set operation the name
// is not the one it goes by.
func carriedBy(item any, u *BinaryUse) {
	var c CarriedValue
	bytesFrom(item, &c)
	if len(c.Columns) == 0 && !c.Bytes {
		return
	}
	m, _ := item.(map[string]any)
	c.Name, _ = m["alias"].(string)
	if c.Name == "" && m["class"] == "COLUMN_REF" && len(c.Columns) == 1 {
		c.Name = c.Columns[0].Name
	}
	u.Carried = append(u.Carried, c)
}

// castToBytes says a CAST is to BINARY, whose value is bytes on both sides.
func castToBytes(v map[string]any) bool {
	t, _ := v["cast_type"].(map[string]any)
	return t["id"] == "BLOB"
}

// bytesFrom adds to c what the value of an expression, or of any of a list,
// may be whole.
func bytesFrom(n any, c *CarriedValue) {
	switch v := n.(type) {
	case []any:
		for _, e := range v {
			bytesFrom(e, c)
		}
	case map[string]any:
		switch v["class"] {
		case "COLUMN_REF":
			if ref, ok := columnRefOf(v); ok {
				c.Columns = append(c.Columns, ref)
			}
		case "CAST":
			c.Bytes = c.Bytes || castToBytes(v)
		case "CASE":
			checks, _ := v["case_checks"].([]any)
			for _, e := range checks {
				check, _ := e.(map[string]any)
				bytesFrom(check["then_expr"], c)
			}
			bytesFrom(v["else_expr"], c)
		case "OPERATOR":
			if v["type"] == "OPERATOR_COALESCE" {
				bytesFrom(v["children"], c)
			}
		case "FUNCTION", "WINDOW":
			f, _ := v["function_name"].(string)
			switch {
			case bytesFunctions[f]:
				c.Bytes = true
			case wholeFunctions[f]:
				bytesFrom(v["children"], c)
				bytesFrom(v["default_expr"], c) // LAG's and LEAD's third argument
			}
		case "SUBQUERY":
			if v["subquery_type"] == "SCALAR" {
				q, _ := v["subquery"].(map[string]any)
				bytesFromNode(q["node"], c)
			}
		}
	}
}

// bytesFromNode is bytesFrom for the rows of a query.
func bytesFromNode(n any, c *CarriedValue) {
	node, _ := n.(map[string]any)
	switch node["type"] {
	case "SELECT_NODE":
		bytesFrom(node["select_list"], c)
	case "SET_OPERATION_NODE":
		bytesFromNode(node["left"], c)
		bytesFromNode(node["right"], c)
	}
}

// Reads says a value the statement turns into text (or, with hex, one it
// gives HEX) may be one of columns' (their names, in any case), and names
// the one it is: a column so called, or a name of the statement's own that
// carries one. stars says a star of the statement may stand for one of
// them. The result of a call that returns bytes is "" with ok true.
//
// By name alone, whatever its qualifier: a text column that shares its name
// with a binary one of another table the statement reads is taken for it,
// which costs a statement the copy could have answered.
func (u BinaryUse) Reads(columns []string, hex, stars bool) (name string, ok bool) {
	used := u.Texted
	if hex {
		used = u.Hexed
	}
	if !hex && u.TextedBytes {
		return "", true
	}
	return u.reads(used, columns, hex, stars)
}

// reads is Reads over the references a use lists.
func (u BinaryUse) reads(used []ColumnRef, columns []string, hex, stars bool) (name string, ok bool) {
	if len(used) == 0 {
		return "", false
	}
	// Each name to the column it may hold, a call's bytes as "".
	holds := make(map[string]string, len(columns))
	for _, c := range columns {
		holds[foldName(c)] = c
	}
	// A name can carry another name's value (a derived table over a derived
	// table), in any order: each new name is looked for among what the items
	// carry, once.
	carriers := map[string][]string{}
	var next []string
	hold := func(name, col string) {
		if _, held := holds[name]; !held {
			holds[name] = col
			next = append(next, name)
		}
	}
	for _, c := range u.Carried {
		name := foldName(c.Name)
		for _, ref := range c.Columns {
			carriers[foldName(ref.Name)] = append(carriers[foldName(ref.Name)], name)
		}
		if c.Bytes && !hex {
			hold(name, "")
		}
	}
	for name := range holds {
		next = append(next, name)
	}
	slices.Sort(next)
	for len(next) > 0 {
		name := next[0]
		next = next[1:]
		for _, carrier := range slices.Compact(carriers[name]) {
			hold(carrier, holds[name])
		}
	}
	for _, ref := range used {
		if col, held := holds[foldName(ref.Name)]; held {
			return col, true
		}
	}
	if u.Renamed {
		// Under another name than its item's: any name may be it.
		if stars && len(columns) > 0 {
			return columns[0], true
		}
		for _, c := range u.Carried {
			if c.Bytes && !hex {
				return "", true
			}
			for _, ref := range c.Columns {
				if col, held := holds[foldName(ref.Name)]; held {
					return col, true
				}
			}
		}
	}
	return "", false
}

// ComparesBit says the statement compares a BIT column with something that
// is not that same column, or puts the two in one column of a set operation,
// and names the column (#3802). bit are the BIT columns of the tables it
// reads, and same those among them that are one column: a name no other
// column of those tables has. Two BIT columns are not compared alike either
// when they are not as wide: the copy holds b'1' of a BIT(4) in one byte and
// of a BIT(12) in two.
//
// A comparison is left alone when each of its sides is one column
// (ComparedSide.Column) and all are the same one of same, under no name the
// statement gives. By name alone, as Reads.
func (r Refs) ComparesBit(bit, same []string) (name string, ok bool) {
	u := r.Binary
	if len(bit) == 0 || len(u.Compared) == 0 {
		return "", false
	}
	// A name the statement gives may stand for something else, a column
	// under a set operation's first name included: that part's item is the
	// column itself, compared here with the other parts', or carries an
	// alias.
	one := map[string]bool{}
	for _, c := range same {
		one[foldName(c)] = true
	}
	given := map[string]bool{}
	for _, a := range r.Text.Aliases {
		given[foldName(a)] = true
		delete(one, foldName(a))
	}
	stars := r.Star || r.StarNamedJoin || len(r.StarTables) > 0
	for _, c := range u.Compared {
		alike := true
		for _, side := range c.Sides {
			alike = alike && side.Column != "" && one[foldName(side.Column)] &&
				foldName(side.Column) == foldName(c.Sides[0].Column)
		}
		if alike {
			continue
		}
		for _, side := range c.Sides {
			if side.Star {
				return bit[0], true
			}
			// A name the statement does not give is a column's own: it is
			// under no other (Renamed).
			named := u
			named.Renamed = u.Renamed && slices.ContainsFunc(side.Columns, func(c ColumnRef) bool { return given[foldName(c.Name)] })
			if col, held := named.reads(side.Columns, bit, true, stars); held {
				return col, true
			}
		}
	}
	return "", false
}

// ReturnsBit says the statement returns the value of a BIT column through
// something that is not the column itself, or from a SELECT DISTINCT with an
// ORDER BY, and names the column (BinaryUse.Returned, #3816). bit are the
// BIT columns of the tables it reads. By name alone, as Reads, and under a
// name a subquery or a WITH gives the column too.
func (r Refs) ReturnsBit(bit []string) (name string, ok bool) {
	if len(bit) == 0 {
		return "", false
	}
	if r.Binary.ReturnedStar {
		return bit[0], true
	}
	return r.Binary.reads(r.Binary.Returned, bit, true, r.Star || r.StarNamedJoin || len(r.StarTables) > 0)
}
