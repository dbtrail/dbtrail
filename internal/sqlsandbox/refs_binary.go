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
	if len(u.Texted) == 0 && len(u.Hexed) == 0 {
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
		case "FUNCTION":
			f, _ := v["function_name"].(string)
			switch {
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

// text records what is turned into text.
func (u *BinaryUse) text(n any) {
	var from CarriedValue
	bytesFrom(n, &from)
	u.Texted = append(u.Texted, from.Columns...)
	u.TextedBytes = u.TextedBytes || from.Bytes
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
