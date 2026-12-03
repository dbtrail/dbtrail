package readrouter

import "testing"

// The copy hint (#3436): which statements carry it, and the text the copy is
// sent without it.
func TestCopyHint_3436(t *testing.T) {
	cases := []struct {
		name, stmt string
		hinted     bool
		without    string // the statement with the hint's comment taken out
		timeTravel bool
	}{
		{name: "empty", stmt: ""},
		{name: "spaces only", stmt: "   \n\t "},
		{name: "plain", stmt: "SELECT /*+ DBTRAIL_COPY */ a FROM t", hinted: true, without: "SELECT a FROM t"},
		{name: "lower case", stmt: "select /*+ dbtrail_copy */ a from t", hinted: true, without: "select a from t"},
		{name: "mixed case", stmt: "SeLeCt /*+ DbTrail_Copy */ a FROM t", hinted: true, without: "SeLeCt a FROM t"},
		{name: "no spaces", stmt: "SELECT/*+DBTRAIL_COPY*/a FROM t", hinted: true, without: "SELECT a FROM t"},
		{name: "several lines", stmt: "SELECT\n  /*+\n    DBTRAIL_COPY\n  */\n  a\nFROM t", hinted: true, without: "SELECT a\nFROM t"},
		{name: "tabs and a vertical tab", stmt: "\v\tSELECT\t/*+\tDBTRAIL_COPY\t*/\ta FROM t", hinted: true, without: "\v\tSELECT a FROM t"},
		{name: "after a plain comment", stmt: "/* app=shop */ SELECT /*+ DBTRAIL_COPY */ a FROM t", hinted: true, without: "/* app=shop */ SELECT a FROM t"},
		{name: "after a -- comment", stmt: "-- report\nSELECT /*+ DBTRAIL_COPY */ a FROM t", hinted: true, without: "-- report\nSELECT a FROM t"},
		{name: "after a # comment", stmt: "# report\nSELECT /*+ DBTRAIL_COPY */ a FROM t", hinted: true, without: "# report\nSELECT a FROM t"},
		{name: "after an empty comment", stmt: "/**/SELECT /*+ DBTRAIL_COPY */ a FROM t", hinted: true, without: "/**/SELECT a FROM t"},
		{name: "first of other hints", stmt: "SELECT /*+ DBTRAIL_COPY MAX_EXECUTION_TIME(1000) */ a FROM t", hinted: true, without: "SELECT a FROM t"},
		{name: "last of other hints", stmt: "SELECT /*+ MAX_EXECUTION_TIME(1000) DBTRAIL_COPY */ a FROM t", hinted: true, without: "SELECT a FROM t"},
		{name: "beside a hint with a string argument", stmt: "SELECT /*+ SET_VAR(sql_mode='') DBTRAIL_COPY */ a FROM t", hinted: true, without: "SELECT a FROM t"},
		{name: "beside a hint whose argument closes a parenthesis in a string", stmt: "SELECT /*+ SET_VAR(x=')') DBTRAIL_COPY */ a FROM t", hinted: true, without: "SELECT a FROM t"},
		{name: "with time travel's hint", stmt: "SELECT /*+ DBTRAIL_COPY DBTRAIL_AT='2026-01-01 00:00:00' */ * FROM t", hinted: true, without: "SELECT * FROM t", timeTravel: true},

		// What does not carry it.
		{name: "a plain comment", stmt: "SELECT /* DBTRAIL_COPY */ a FROM t"},
		{name: "the plain word COPY", stmt: "SELECT /*+ COPY */ a FROM t"},
		{name: "a plain /* COPY */", stmt: "SELECT /* COPY */ a FROM t"},
		{name: "an executable comment", stmt: "SELECT /*!DBTRAIL_COPY */ a FROM t"},
		{name: "in a string literal", stmt: "SELECT '/*+ DBTRAIL_COPY */' FROM t"},
		{name: "in a string after the select list", stmt: "SELECT a FROM t WHERE b = '/*+ DBTRAIL_COPY */'"},
		{name: "after the first SELECT", stmt: "SELECT a FROM (SELECT /*+ DBTRAIL_COPY */ b FROM t) d"},
		{name: "after a plain comment after SELECT", stmt: "SELECT /* x */ /*+ DBTRAIL_COPY */ a FROM t"},
		{name: "after the select list", stmt: "SELECT a /*+ DBTRAIL_COPY */ FROM t"},
		{name: "a WITH statement", stmt: "WITH x AS (SELECT 1) SELECT /*+ DBTRAIL_COPY */ * FROM x"},
		{name: "in parentheses", stmt: "(SELECT /*+ DBTRAIL_COPY */ a FROM t)"},
		{name: "an UPDATE", stmt: "UPDATE /*+ DBTRAIL_COPY */ t SET a = 1"},
		{name: "a DELETE", stmt: "DELETE /*+ DBTRAIL_COPY */ FROM t"},
		{name: "a longer word", stmt: "SELECT /*+ DBTRAIL_COPYX */ a FROM t"},
		{name: "a word that ends in it", stmt: "SELECT /*+ NO_DBTRAIL_COPY */ a FROM t"},
		{name: "a word with a dollar", stmt: "SELECT /*+ DBTRAIL_COPY$ */ a FROM t"},
		{name: "written as a call", stmt: "SELECT /*+ DBTRAIL_COPY() */ a FROM t"},
		{name: "written as a call after a space", stmt: "SELECT /*+ DBTRAIL_COPY (x) */ a FROM t"},
		{name: "an argument of another hint", stmt: "SELECT /*+ QB_NAME(DBTRAIL_COPY) */ a FROM t"},
		{name: "a string of another hint", stmt: "SELECT /*+ SET_VAR(sql_mode='DBTRAIL_COPY') */ a FROM t"},
		{name: "quoted", stmt: "SELECT /*+ 'DBTRAIL_COPY' */ a FROM t"},
		{name: "backtick-quoted", stmt: "SELECT /*+ `DBTRAIL_COPY` */ a FROM t"},
		{name: "never closed", stmt: "SELECT /*+ DBTRAIL_COPY a FROM t"},
		{name: "a longer first word", stmt: "SELECTED /*+ DBTRAIL_COPY */ a FROM t"},
		{name: "inside a leading comment", stmt: "/* SELECT /*+ DBTRAIL_COPY */ a FROM t"},
		{name: "a leading comment never closed", stmt: "/* note SELECT 1"},
		{name: "a leading line comment never ended", stmt: "-- SELECT /*+ DBTRAIL_COPY */ 1"},
		{name: "after an executable comment", stmt: "/*!40101 SET x=1 */ SELECT /*+ DBTRAIL_COPY */ a FROM t"},
		{name: "a -- with no space is no comment", stmt: "--x\nSELECT /*+ DBTRAIL_COPY */ a FROM t"},
		{name: "time travel's hint alone", stmt: "SELECT /*+ DBTRAIL_AT='2026-01-01 00:00:00' */ * FROM t"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			without, hinted, timeTravel := CopyHint(tc.stmt)
			if hinted != tc.hinted {
				t.Fatalf("CopyHint(%q) hinted = %v, want %v", tc.stmt, hinted, tc.hinted)
			}
			if !tc.hinted {
				if without != tc.stmt || timeTravel {
					t.Errorf("CopyHint(%q) = %q, %v; want the statement as it is", tc.stmt, without, timeTravel)
				}
				return
			}
			if without != tc.without {
				t.Errorf("CopyHint(%q) without = %q, want %q", tc.stmt, without, tc.without)
			}
			if timeTravel != tc.timeTravel {
				t.Errorf("CopyHint(%q) timeTravel = %v, want %v", tc.stmt, timeTravel, tc.timeTravel)
			}
		})
	}
}
