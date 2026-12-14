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

// textArgumentToJudge reports whether a is bound as text or unknown, a
// string the screen may refuse as a literal: with the columns' types every
// such string is judged ('2025-03-30 10:00:00' against a date, '20250330',
// 'today'); without them only one in a loose date form (typed false).
func textArgumentToJudge(a arg, typed bool) bool {
	return !a.null && a.kind == argText && (typed || looseText(a.text))
}

// maxNarrowedArguments is how many arguments are screened one by one, once
// the arguments together are refused, to name the one refused; past it they
// are refused together.
const maxNarrowedArguments = 16

// looseArguments is why the copy does not answer query with args as
// PostgreSQL does, "" when it does: an argument bound as a date, a time or a
// timestamp in a loose form, or arguments bound as text or unknown that the
// screen refuses as the literals they are written as (the statement
// screened with them in place of their $n refuses what it did not with the
// $n). types are the columns' types the screen reads; nil when they cannot
// be read, and then a text argument in a loose date form is refused. The
// text arguments are screened together, in one pass; only when that is
// refused are they screened one by one, up to maxNarrowedArguments, to name
// the one. A statement refused with its $n already, or one the screen does
// not read, has a text argument in a loose date form refused.
func looseArguments(query string, args []arg, types map[string][]string) string {
	lits := map[int]string{}
	var judged []int
	for i, a := range args {
		switch {
		case a.null:
		case a.kind == argTyped && looseTypedArgument(a):
			return fmt.Sprintf("$%d, %s", i+1, looseArgumentVeto)
		case types == nil:
			if textArgumentToJudge(a, false) {
				return fmt.Sprintf("$%d, %s", i+1, looseArgumentVeto)
			}
		case textArgumentToJudge(a, true):
			lits[i+1] = quoteStandard(a.text)
			judged = append(judged, i+1)
		}
	}
	if len(judged) == 0 {
		return ""
	}
	base := CopyScreen(query, types)
	all, read := withArguments(query, lits)
	if base != "" || !read {
		// The statement is refused with its $n already (a server whose copy
		// answers alone runs it all the same), or not read: an argument's
		// own refusal is not told from it. A loose date's form is refused,
		// as without the columns' types.
		for _, n := range judged {
			if looseText(args[n-1].text) {
				return fmt.Sprintf("$%d, %s", n, looseArgumentVeto)
			}
		}
		if !read {
			return ""
		}
	}
	veto := CopyScreen(all, types)
	if veto == "" || veto == base {
		return ""
	}
	if len(judged) <= maxNarrowedArguments {
		for _, n := range judged {
			one, _ := withArguments(query, map[int]string{n: lits[n]})
			if v := CopyScreen(one, types); v != "" && v != base {
				return fmt.Sprintf("$%d, %s", n, v)
			}
		}
	}
	return "the arguments together, " + veto
}

// argumentReason is the route reason of a refusal looseArguments gave:
// loose_argument for a date or a time the copy reads otherwise, which is
// decided again at the next execution; any other refusal an argument
// brings (a char(n) compared, a construct the copy answers otherwise) is a
// veto, as the same literal written in the statement is.
func argumentReason(why string) string {
	if strings.HasSuffix(why, looseArgumentVeto) {
		return ReasonLooseArgument
	}
	for _, v := range dateTimeVetoes {
		if strings.HasSuffix(why, v) {
			return ReasonLooseArgument
		}
	}
	return ReasonVeto
}

// looseArgumentsOf is looseArguments with the columns' types of the copy,
// read as the screen reads them; when they cannot be read, a text argument
// in a loose date form is the source's.
func (s *session) looseArgumentsOf(query string, args []arg) string {
	judge := false
	for _, a := range args {
		judge = judge || textArgumentToJudge(a, true) || !a.null && a.kind == argTyped && looseTypedArgument(a)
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

// withArguments is query with every placeholder of an argument in lits
// ($n, $0n, as PostgreSQL and splitParams read its number) written as that
// argument's literal, in one pass over the statement; false, with query as
// it is, when the statement is not read (a dollar-quoted string).
func withArguments(query string, lits map[int]string) (string, bool) {
	toks, spans, why := lexSQLSpans(query)
	if why != "" {
		return query, false
	}
	var b strings.Builder
	last := 0
	for i, t := range toks {
		if t.kind != rtParam {
			continue
		}
		k, err := strconv.Atoi(t.text[1:])
		lit, ok := lits[k]
		if err != nil || !ok {
			continue
		}
		b.WriteString(query[last:spans[i][0]])
		b.WriteString(lit)
		last = spans[i][1]
	}
	b.WriteString(query[last:])
	return b.String(), true
}
