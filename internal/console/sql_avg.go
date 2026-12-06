package console

import (
	"fmt"
	"regexp"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// sqlAvgRefusalFor says why the copy must not answer a routed statement
// because of an AVG call, or "" when it can (#2920). Under routing the copy is
// sent AVG(x) as its exact average (sqlsandbox's avgMacros), MySQL's DECIMAL
// with the argument's decimals and four more. The rule is the routing
// layer's (readrouter.AvgVeto, asked through types) over the tables the
// statement reads, their columns split in two: the whole numbers and the
// DECIMALs (views.BaselineTable.DistinctSafe: TINYINT to BIGINT, BOOL and
// DECIMAL, none kept as text), and the rest.
//
// A table whose column types are not known can hold a DOUBLE under any name:
// refused when the statement calls AVG. With no reading of the statement
// (types is nil), a statement that may call AVG, or the copy's macros, is
// refused: not known is never "nothing to find".
func sqlAvgRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes) string {
	const refuse = "the copy does not answer this statement: "
	if !mayCallAvg.MatchString(statement) {
		return ""
	}
	if types == nil {
		return refuse + "it could not be searched for AVG"
	}
	if rawAvgCall.MatchString(statement) {
		// The text the copy is about to run still calls its own avg, a
		// DOUBLE: the routing port writes every AVG it lets through as the
		// macro, so this is a caller that did not. A string or a comment
		// that reads like the call is refused too, which costs only the
		// offload.
		return refuse + "an AVG is not written as the copy's exact average"
	}
	var whole, other []string
	for _, t := range narrowed.SelectedBaselines() {
		if !t.SchemaKnown {
			if why := types.AvgVeto(nil, nil); why != "" {
				return refuse + fmt.Sprintf("AVG over %s.%s, whose column types are not known", t.Schema, t.Table)
			}
			continue
		}
		whole = append(whole, t.DistinctSafe...)
		other = append(other, t.DistinctOther...)
	}
	if why := types.AvgVeto(whole, other); why != "" {
		return refuse + why
	}
	return ""
}

// sqlAvgDateRefusalFor says why the copy must not answer a routed statement
// because it averages arithmetic on dates (readrouter.AvgDateVeto), or "".
// With no reading of the statement it has nothing to add: one that may call
// AVG is refused by sqlAvgRefusalFor.
func sqlAvgDateRefusalFor(narrowed views.Input, types sqlsandbox.ColumnTypes) string {
	if types == nil {
		return ""
	}
	var dates []string
	for _, t := range narrowed.SelectedBaselines() {
		d, _ := t.TypedColumns()
		dates = append(dates, d...)
	}
	if why := types.AvgDateVeto(dates); why != "" {
		return "the copy does not answer this statement: AVG of arithmetic on a date (" + why + ")"
	}
	return ""
}

// rawAvgCall is AVG called as the copy's own function: the word, not after a
// letter, a digit, _ or $ (_bintrail_avg is the macro), then white space and
// a parenthesis or a comment.
var rawAvgCall = regexp.MustCompile(`(?i)(?:^|[^\pL\pN_$])avg[\s\v]*(?:\(|/\*|--|#)`)

// mayCallAvg is a word of AVG, or of the copy's macros the router writes it
// as, anywhere in a statement.
var mayCallAvg = regexp.MustCompile(`(?i)\b(avg|_bintrail_avg(?:_exact|_int)?(?:_round)?(?:_distinct)?)\b`)
