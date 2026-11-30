package readrouter

import "strings"

// copyOnlyFunctions are functions of the copy's SQL (DuckDB) that neither
// MySQL nor MariaDB has as a built-in function: a statement that calls one
// was written for the copy. On a routed connection such a statement cannot
// be planned by the source (#3377: tplytics' DuckDB text of a sales trend,
// time_bucket(..., TIMESTAMP '1970-01-01'), was forwarded and failed with
// 1525 "Incorrect DATETIME value", MySQL refusing the date literal before it
// got to the function). CopyDialectCall names the call: the port's routing
// ladder then sends the statement to the copy, and when it still reaches the
// source, the source's error says why.
//
// Kept short on purpose, and each one a name no MySQL client writes for
// MySQL: TestIntegrationCopyDialectHint asks a real MySQL that each is not
// a function there, and the linked copy engine that each is one there.
var copyOnlyFunctions = wordSet(
	"arg_max", "arg_min", "count_if", "date_diff", "date_part", "date_trunc",
	"epoch", "epoch_ms", "list_value", "make_date", "make_timestamp",
	"regexp_matches", "strftime", "string_agg", "strptime", "time_bucket",
)

// CopyOnlyFunctions lists copyOnlyFunctions, sorted, for the tests that
// check it against the engines.
func CopyOnlyFunctions() []string { return sortedWords(copyOnlyFunctions) }

// CopyDialectCall names what in stmt is written in the copy's SQL and not in
// MySQL's: the first call of one of copyOnlyFunctions, as the client wrote
// its name, or "::" for the copy's cast. "" when there is none. Read as
// UnroutedFunctionVeto reads a statement: a name inside a string or a
// comment counts for nothing, nor one next to a dot (a function of the
// client's own, mydb.time_bucket(...)) or quoted (`time_bucket`(...)), nor a
// column of that name that is not called.
func CopyDialectCall(stmt string) string {
	bl := lineCommentTail.ReplaceAllString(quotedName.ReplaceAllString(scan(strings.ReplaceAll(stmt, `\`, " ")).blankedCopy, `""`), "")
	for i := 0; i < len(bl); {
		c := bl[i]
		switch {
		case c == '"':
			k := strings.IndexByte(bl[i+1:], '"')
			if k < 0 {
				return ""
			}
			i += k + 2
		case c == ':' && i+1 < len(bl) && bl[i+1] == ':':
			return "::"
		case wordByte(c):
			j := i
			for j < len(bl) && wordByte(bl[j]) {
				j++
			}
			if copyOnlyFunctions[strings.ToLower(bl[i:j])] && !namedByDot(bl, i, j-i) {
				if _, _, ok := callArgs(bl[j:]); ok {
					return bl[i:j]
				}
			}
			i = j
		default:
			i++
		}
	}
	return ""
}
