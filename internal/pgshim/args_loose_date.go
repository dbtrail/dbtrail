package pgshim

import (
	"fmt"
	"strings"
)

// A prepared statement's arguments are written into its text for the copy
// (template.fill), after the screen read the statement with each argument
// as a $n. A date or a time bound as text, or as a type PostgreSQL does not
// know yet, takes the type of what it is compared with on PostgreSQL, as a
// string literal does, and the copy reads it as it stands: '25-03-30' is
// the year 2025 against a timestamp on PostgreSQL, the year 25 on the copy,
// which answered no rows where PostgreSQL answered, or failed (measured
// through the port). A date or a time bound with its own type is cast to it
// on both sides, where each reads a loose form its own way too. Such an
// argument is judged as looseDate judges the literal it stands for.

const looseArgumentVeto = "a date or time argument not written as YYYY-MM-DD, HH:MM:SS with at most six decimals and an hour below 24 (PostgreSQL reads other forms differently)"

// looseText reports whether s starts like a date or a time and is not in a
// form PostgreSQL and the copy read alike (looseDate's rule).
func looseText(s string) bool {
	if !dateLike.MatchString(s) {
		return false
	}
	text := s
	if bare, utc := utcLiteral(s); utc {
		text = bare
	}
	return !strictTimestamp.MatchString(text) && !strictTime.MatchString(text)
}

// looseTypedArgument reports whether a, bound as a date, a time or a
// timestamp, is not written in the form both sides read alike for that type
// (a timestamp in UTC is judged without its zone).
func looseTypedArgument(a arg) bool {
	text := a.text
	switch a.cast {
	case "DATE":
		return !strictDate.MatchString(text)
	case "TIME":
		return !strictTime.MatchString(text)
	case "TIMESTAMP", "TIMESTAMPTZ":
		if bare, utc := utcLiteral(text); utc {
			text = bare
		}
		return !strictTimestamp.MatchString(text)
	}
	return false
}

// looseArguments is why the copy does not answer query with args as
// PostgreSQL does, "" when it does: an argument bound as a date, a time or a
// timestamp in a loose form, or one bound as text or unknown in a loose date
// form where the screen would refuse that string as a literal (compared with
// something that is not text). types are the columns' types the screen
// reads; nil when they cannot be read, and then any loose text argument is
// refused.
func looseArguments(query string, args []arg, types map[string][]string) string {
	for i, a := range args {
		if a.null {
			continue
		}
		switch a.kind {
		case argTyped:
			if looseTypedArgument(a) {
				return fmt.Sprintf("$%d, %s", i+1, looseArgumentVeto)
			}
		case argText:
			if looseText(a.text) && (types == nil || argInDateComparison(query, i+1, types)) {
				return fmt.Sprintf("$%d, %s", i+1, looseArgumentVeto)
			}
		}
	}
	return ""
}

// looseArgumentsOf is looseArguments with the columns' types of the copy,
// read as the screen reads them; when they cannot be read, every loose text
// argument is the source's.
func (s *session) looseArgumentsOf(query string, args []arg) string {
	loose := false
	for _, a := range args {
		loose = loose || !a.null && (a.kind == argText && looseText(a.text) || a.kind == argTyped && looseTypedArgument(a))
	}
	if !loose {
		return ""
	}
	types, unread := s.columnTypes(query)
	if unread {
		types = nil
	}
	return looseArguments(query, args, types)
}

// argInDateComparison reports whether the screen refuses query with $n
// written as a loose date literal for a reason of dates: the argument is
// compared there with something that is not text.
func argInDateComparison(query string, n int, types map[string][]string) bool {
	toks, spans, why := lexSQLSpans(query)
	if why != "" {
		return true
	}
	want := fmt.Sprintf("$%d", n)
	var b strings.Builder
	last := 0
	for i, t := range toks {
		if t.kind == rtParam && t.text == want {
			b.WriteString(query[last:spans[i][0]])
			b.WriteString("'25-03-30'")
			last = spans[i][1]
		}
	}
	b.WriteString(query[last:])
	veto := CopyScreen(b.String(), types)
	return strings.Contains(veto, looseTypedVeto) || strings.Contains(veto, zonedCompareVeto)
}
