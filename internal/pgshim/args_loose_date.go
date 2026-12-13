package pgshim

import (
	"fmt"
	"strconv"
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
// argument is judged as the screen judges the literal it stands for.

const looseArgumentVeto = "a date or time argument not written as YYYY-MM-DD, HH:MM:SS with at most six decimals and an hour below 24 (PostgreSQL reads other forms differently)"

// strictText reports whether s is a date, a time or a timestamp in the form
// both sides read alike (a timestamp in UTC without its zone).
func strictText(s string) bool {
	text := s
	if bare, utc := utcLiteral(s); utc {
		text = bare
	}
	return strictTimestamp.MatchString(text) || strictTime.MatchString(text)
}

// looseText reports whether s starts like a date or a time and is not in a
// form PostgreSQL and the copy read alike (looseDate's rule).
func looseText(s string) bool {
	return dateLike.MatchString(s) && !strictText(s)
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

// textArgumentToJudge reports whether a is bound as text or unknown and not
// in a strict form: a string the screen may refuse as a literal where a
// date, a time or a timestamp is compared ('20250330', 'today', '1030').
func textArgumentToJudge(a arg) bool {
	return !a.null && a.kind == argText && !strictText(a.text)
}

// looseArguments is why the copy does not answer query with args as
// PostgreSQL does, "" when it does: an argument bound as a date, a time or a
// timestamp in a loose form, or one bound as text or unknown that the
// screen refuses as the literal it is written as (the statement screened
// with that argument in place of its $n refuses what it did not with the
// $n). types are the columns' types the screen reads; nil when they cannot
// be read, and then a text argument in a loose date form is refused.
func looseArguments(query string, args []arg, types map[string][]string) string {
	base, screened := "", false
	for i, a := range args {
		if a.null {
			continue
		}
		switch {
		case a.kind == argTyped && looseTypedArgument(a):
			return fmt.Sprintf("$%d, %s", i+1, looseArgumentVeto)
		case types == nil:
			if a.kind == argText && looseText(a.text) {
				return fmt.Sprintf("$%d, %s", i+1, looseArgumentVeto)
			}
		case textArgumentToJudge(a):
			if !screened {
				base, screened = CopyScreen(query, types), true
			}
			if veto := CopyScreen(withArgument(query, i+1, quoteStandard(a.text)), types); veto != "" && veto != base {
				return fmt.Sprintf("$%d, %s", i+1, veto)
			}
		}
	}
	return ""
}

// looseArgumentsOf is looseArguments with the columns' types of the copy,
// read as the screen reads them; when they cannot be read, a text argument
// in a loose date form is the source's.
func (s *session) looseArgumentsOf(query string, args []arg) string {
	judge := false
	for _, a := range args {
		judge = judge || !a.null && (textArgumentToJudge(a) || a.kind == argTyped && looseTypedArgument(a))
	}
	if !judge {
		return ""
	}
	types, unread := s.columnTypes(query)
	if unread {
		types = nil
	}
	return looseArguments(query, args, types)
}

// withArgument is query with every placeholder of argument n ($n, $0n, as
// PostgreSQL and splitParams read its number) written as lit.
func withArgument(query string, n int, lit string) string {
	toks, spans, why := lexSQLSpans(query)
	if why != "" {
		return query
	}
	var b strings.Builder
	last := 0
	for i, t := range toks {
		if t.kind != rtParam {
			continue
		}
		if k, err := strconv.Atoi(t.text[1:]); err != nil || k != n {
			continue
		}
		b.WriteString(query[last:spans[i][0]])
		b.WriteString(lit)
		last = spans[i][1]
	}
	b.WriteString(query[last:])
	return b.String()
}
