package sqlsandbox

import (
	"fmt"
	"strings"
	"testing"
)

// #3741: which statements turn a binary column into text, from the parse.
// b is a binary column and bt a BIT one (binary too); t, u and n are neither.
func TestBinaryUse_reads(t *testing.T) {
	for _, tc := range []struct {
		sql string
		// want is the column found, "-" for none and "" for the bytes of a
		// call; hex the same of what HEX takes, over the BIT column.
		want, hex string
	}{
		{"SELECT CONCAT(b, 'x') FROM t", "b", "-"},
		{"SELECT concat_ws(',', t, B) FROM t", "b", "-"},
		{"SELECT b || 'x' FROM t", "b", "-"},
		{"SELECT CAST(t.b AS CHAR) FROM t", "b", "-"},
		{"SELECT CAST(b AS JSON) FROM t", "b", "-"},
		{"SELECT LEAST(b, 'x'), t FROM t", "b", "-"},
		{"SELECT GREATEST('x', bt) FROM t", "bt", "-"},
		{"SELECT id FROM t WHERE CONCAT(b, 'x') = 'y'", "b", "-"},
		{"SELECT id FROM t ORDER BY CONCAT(b, 'x')", "b", "-"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE CONCAT(b) = 'x')", "b", "-"},
		// Through what returns the value whole.
		{"SELECT CONCAT(COALESCE(b, 'x')) FROM t", "b", "-"},
		{"SELECT CONCAT(IFNULL(b, 'x')) FROM t", "b", "-"},
		{"SELECT CONCAT(NULLIF(b, 'x')) FROM t", "b", "-"},
		{"SELECT CONCAT(IF(n = 1, t, b)) FROM t", "b", "-"},
		{"SELECT CONCAT(CASE WHEN n = 1 THEN b END) FROM t", "b", "-"},
		{"SELECT CONCAT(MAX(b)) FROM t", "b", "-"},
		{"SELECT CONCAT(REPEAT(b, 2)) FROM t", "b", "-"},
		{"SELECT CONCAT(LAG(b) OVER (ORDER BY id)) FROM t", "b", "-"},
		{"SELECT CONCAT(LAG(t, 1, b) OVER (ORDER BY id)) FROM t", "b", "-"},
		{"SELECT CONCAT((SELECT b FROM u LIMIT 1)) FROM t", "b", "-"},
		{"SELECT CONCAT((SELECT t FROM u UNION ALL SELECT b FROM u)) FROM t", "b", "-"},
		// Under another name.
		{"SELECT CONCAT(x) FROM (SELECT b AS x FROM t) q", "b", "-"},
		{"SELECT CONCAT(y) FROM (SELECT x AS y FROM (SELECT b AS x FROM t) p) q", "b", "-"},
		{"SELECT CONCAT(t) FROM (SELECT b AS t FROM t) q", "b", "-"},
		{"WITH q AS (SELECT MAX(b) AS x FROM t) SELECT CONCAT(x) FROM q", "b", "-"},
		{"WITH q(x) AS (SELECT b FROM t) SELECT CONCAT(x) FROM q", "b", "-"},
		{"SELECT CONCAT(x) FROM (SELECT b FROM t) q(x)", "b", "-"},
		{"SELECT CONCAT(t) FROM (SELECT t FROM t UNION ALL SELECT b FROM t) q", "b", "-"},
		{"SELECT CONCAT(x) FROM (SELECT * FROM t) q(x)", "b", "-"},
		// The bytes of a call, whatever it takes.
		{"SELECT CONCAT(UNHEX(t)) FROM t", "", "-"},
		{"SELECT CAST(FROM_BASE64(t) AS CHAR) FROM t", "", "-"},
		{"SELECT CONCAT(CAST(t AS BINARY)) FROM t", "", "-"},
		{"SELECT CONCAT(x) FROM (SELECT UNHEX(t) AS x FROM t) q", "", "-"},
		{"SELECT CONCAT(t) FROM (SELECT t FROM t UNION ALL SELECT UNHEX(t) FROM t) q", "", "-"},
		// HEX of a BIT.
		{"SELECT HEX(bt), HEX(b) FROM t", "-", "bt"},
		{"SELECT HEX(MAX(bt)) FROM t", "-", "bt"},
		{"SELECT HEX(x) FROM (SELECT bt AS x FROM t) q", "-", "bt"},
		// What the copy answers as MySQL does.
		{"SELECT b, bt FROM t", "-", "-"},
		{"SELECT CONCAT(t, 'x'), CAST(n AS CHAR), LEAST(n, 2) FROM t", "-", "-"},
		{"SELECT b, CONCAT(t, 'x') FROM t", "-", "-"},
		{"SELECT CONCAT(HEX(b), MD5(b), TO_BASE64(b)) FROM t", "-", "-"},
		{"SELECT CONCAT(CASE WHEN b = 'x' THEN t END) FROM t", "-", "-"},
		{"SELECT CONCAT(IF(b IS NULL, 'x', t)) FROM t", "-", "-"},
		{"SELECT CAST(COUNT(b) AS CHAR), CAST(b AS BINARY) FROM t", "-", "-"},
		{"SELECT CONCAT(MAX(t) OVER (PARTITION BY b ORDER BY b)) FROM t", "-", "-"},
		{"SELECT CONCAT(h) FROM (SELECT HEX(b) AS h, b FROM t) q", "-", "-"},
		{"SELECT CONCAT(t) FROM (SELECT t FROM t UNION ALL SELECT HEX(b) FROM t) q", "-", "-"},
		{"SELECT HEX(b), HEX(t) FROM t", "-", "-"},
		{"SELECT b FROM t UNION ALL SELECT t FROM t", "-", "-"},
	} {
		refs := parseForRefs(t, tc.sql)
		stars := refs.Star || len(refs.StarTables) > 0
		for _, side := range []struct {
			columns []string
			hex     bool
			want    string
		}{{[]string{"b", "bt"}, false, tc.want}, {[]string{"bt"}, true, tc.hex}} {
			got, ok := refs.Binary.Reads(side.columns, side.hex, stars)
			if ok != (side.want != "-") || ok && got != side.want {
				t.Errorf("%s\n  hex %v: %q %v, want %q; %+v", tc.sql, side.hex, got, ok, side.want, refs.Binary)
			}
		}
		if got, ok := refs.Binary.Reads(nil, false, stars); ok && tc.want != "" {
			t.Errorf("%s over no binary column: %q, want nothing found", tc.sql, got)
		}
	}
}

// A long chain of names is followed once each: ten thousand derived names, in
// the order that would take a pass per name.
func TestBinaryUse_longChain(t *testing.T) {
	const n = 10000
	u := BinaryUse{Texted: []ColumnRef{{Name: fmt.Sprint("x", n)}}}
	for i := n; i > 0; i-- {
		u.Carried = append(u.Carried, CarriedValue{Name: fmt.Sprint("x", i), Columns: []ColumnRef{{Name: fmt.Sprint("x", i-1)}}})
	}
	if got, ok := u.Reads([]string{"X0"}, false, false); !ok || !strings.EqualFold(got, "x0") {
		t.Errorf("the end of the chain: %q %v, want X0", got, ok)
	}
	if _, ok := u.Reads([]string{"other"}, false, false); ok {
		t.Error("a chain from no binary column was taken for one")
	}
}
