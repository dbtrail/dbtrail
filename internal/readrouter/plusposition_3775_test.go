package readrouter

import "testing"

// #3775: MySQL reads +3 in ORDER BY and GROUP BY as the third column, and the
// copy as a constant, so it sorted by nothing. Each reading was measured on
// MySQL 8.0.46, 8.4.13 and 9.7.4; the integration battery
// (TestIntegrationSQLCompareOrderPosition) compares the answers.
func TestVeto_plusPosition(t *testing.T) {
	for stmt, want := range map[string]string{
		"SELECT a, b, c FROM t ORDER BY +3":                                 vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY + 3, a":                             vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY +\n\t3":                             vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY +/* c */3":                          vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY ++3":                                vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY +(3)":                               vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY (+3)":                               vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY ( + ( (3) ) ) DESC":                 vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY +03":                                vetoPlusPosition,
		"select a, b, c from t order\nby+3 desc limit 1":                    vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY +3;":                                vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY a, +3":                              vetoPlusPosition,
		"SELECT a, b, c FROM t ORDER BY COALESCE(a, b), `x,y`, +3 ASC, a":   vetoPlusPosition,
		"SELECT a, b, c FROM t WHERE a = ? ORDER BY +3 LIMIT ?":             vetoPlusPosition,
		"SELECT * FROM (SELECT a, b FROM t ORDER BY +2 LIMIT 5) d":          vetoPlusPosition,
		"SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY +1":             vetoPlusPosition,
		"SELECT a, COUNT(*) FROM t GROUP BY +1":                             vetoPlusPosition,
		"SELECT a, b, COUNT(*) FROM t GROUP BY a, (+2) HAVING COUNT(*) > 1": vetoPlusPosition,
		"SELECT a, ROW_NUMBER() OVER (ORDER BY +1) FROM t":                  vetoPlusPosition, // an error on MySQL
		// A position on both sides.
		"SELECT a, b, c FROM t ORDER BY 3":          "",
		"SELECT a, b, c FROM t ORDER BY (3), ((2))": "",
		"SELECT a, b, c FROM t ORDER BY 03 DESC":    "",
		"SELECT a, COUNT(*) FROM t GROUP BY 1, (2)": "",
		// A constant, or an expression, on both sides (the copy refuses -3).
		"SELECT a, b, c FROM t ORDER BY -3, a":       "",
		"SELECT a, b, c FROM t ORDER BY +-3, a":      "",
		"SELECT a, b, c FROM t ORDER BY -+3, a":      "",
		"SELECT a, b, c FROM t ORDER BY 3+0, a":      "",
		"SELECT a, b, c FROM t ORDER BY +3+0, a":     "",
		"SELECT a, b, c FROM t ORDER BY (+3)+0, a":   "",
		"SELECT a, b, c FROM t ORDER BY (+3+0), a":   "",
		"SELECT a, b, c FROM t ORDER BY +3.0, a":     "",
		"SELECT a, b, c FROM t ORDER BY +3e0, a":     "",
		"SELECT a, b, c FROM t ORDER BY +3 * a":      "",
		"SELECT a, b, c FROM t ORDER BY +a, +b":      "",
		"SELECT a, b, c FROM t ORDER BY a +3, b + 3": "",
		// Not an item of the list.
		"SELECT a, +3 FROM t ORDER BY a":                                     "",
		"SELECT a, b FROM t WHERE a IN (1, +3) ORDER BY a":                   "",
		"SELECT a, b FROM t ORDER BY COALESCE(a, +3)":                        "",
		"SELECT a, COUNT(*) FROM t GROUP BY a UNION ALL SELECT a, +3 FROM u": "",
		"SELECT a, (SELECT b FROM u ORDER BY b LIMIT 1), +3 FROM t":          "",
		"SELECT a FROM t WHERE note = 'ORDER BY +3'":                         "",
		"SELECT a FROM t /* ORDER BY +3 */ ORDER BY a":                       "",
	} {
		if got := Veto(stmt); got != want {
			t.Errorf("Veto(%q) = %q, want %q", stmt, got, want)
		}
		if got := HardVetoOpts(stmt, CopyOptions{}); got != want {
			t.Errorf("HardVetoOpts(%q) = %q, want %q: held whatever its plan", stmt, got, want)
		}
	}
}
