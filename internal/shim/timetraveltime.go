package shim

import (
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// timeKind is the family of a temporal column of a time-travel answer.
type timeKind int

const (
	kindDate     timeKind = iota + 1 // DATE
	kindDatetime                     // DATETIME and TIMESTAMP
	kindTime                         // TIME
)

// timePrint is how a DATE, DATETIME, TIMESTAMP or TIME column of a
// `_snapshot` or `_flashback` answer prints (#3594): MySQL prints every
// value of a DATETIME(n), TIMESTAMP(n) or TIME(n) with exactly n
// fractional digits. digits is that n, -1 when the schema snapshot did not
// record the declaration or it does not read as one.
type timePrint struct {
	kind   timeKind
	digits int
}

// timePrintOf reads c's declaration at AS OF. DATA_TYPE says the family;
// COLUMN_TYPE says the digits ("datetime(6)"; the bare type is 0). A
// COLUMN_TYPE this cannot read, such as one naming another type, counts as
// not recorded: read as 0 it would drop a fraction. false for a column
// that is no date or time.
func timePrintOf(c metadata.ColumnMeta) (timePrint, bool) {
	word := strings.ToLower(strings.TrimSpace(c.DataType))
	var p timePrint
	switch word {
	case "date":
		return timePrint{kind: kindDate}, true
	case "datetime", "timestamp":
		p.kind = kindDatetime
	case "time":
		p.kind = kindTime
	default:
		return timePrint{}, false
	}
	p.digits = declaredFractionDigits(strings.ToLower(strings.TrimSpace(c.ColumnType)), word)
	return p, true
}

// declaredFractionDigits is the n of decl, "<word>" or "<word>(n)" with n
// from 0 to 6, or -1.
func declaredFractionDigits(decl, word string) int {
	if decl == word {
		return 0
	}
	rest, ok := strings.CutPrefix(decl, word+"(")
	if !ok {
		return -1
	}
	n, ok := strings.CutSuffix(rest, ")")
	if !ok {
		return -1
	}
	d, err := strconv.Atoi(n)
	if err != nil || d < 0 || d > 6 || len(n) != 1 {
		return -1
	}
	return d
}

// cell is v printed as MySQL prints it under p, and true; false leaves v
// to the caller.
//
// A time.Time is a baseline's DATETIME, TIMESTAMP or DATE (the file holds
// microseconds, and DuckDB hands them over as a time): printed in UTC, the
// zone the baseline stores, with the declared digits, a DATE with none. A
// digit past the declaration that is not zero is printed anyway (see
// mysqlDateTimeText), and so is a time of day in a DATE: a declaration that
// says less than the value holds is a declaration read wrong, and dropping
// the rest would change the value.
//
// Text is a captured value, or a baseline's TIME. It is filled with zeros
// up to the declared digits when it has fewer: the capture writes a TIME(n)
// that is exactly zero as "00:00:00" (MySQL sends "00:00:00.000" for a
// TIME(3)), and a value captured before the column was altered to more
// digits is printed by MySQL with the new count. Text with as many digits
// or more, or that does not read as a date and time or a time, is left as
// it is.
func (p timePrint) cell(v any) ([]byte, bool) {
	switch x := v.(type) {
	case time.Time:
		t := x.UTC()
		if p.kind == kindDate && t.Equal(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)) {
			return []byte(t.Format("2006-01-02")), true
		}
		digits := p.digits
		if p.kind != kindDatetime {
			digits = -1
		}
		return []byte(mysqlDateTimeText(t, digits)), true
	case string:
		return p.padFraction(x)
	case []byte:
		return p.padFraction(string(x))
	}
	return nil, false
}

// padFraction is s with zeros added up to p.digits fractional digits, when
// s reads as p's text and has fewer.
func (p timePrint) padFraction(s string) ([]byte, bool) {
	if p.digits <= 0 || p.kind == kindDate {
		return nil, false
	}
	whole, frac, dot := strings.Cut(s, ".")
	if (dot && frac == "") || len(frac) >= p.digits || !allASCIIDigits(frac) {
		return nil, false
	}
	if (p.kind == kindDatetime && !isDatetimeText(whole)) || (p.kind == kindTime && !isTimeText(whole)) {
		return nil, false
	}
	if !dot {
		s += "."
	}
	return []byte(s + strings.Repeat("0", p.digits-len(frac))), true
}

// isDatetimeText: "YYYY-MM-DD hh:mm:ss".
func isDatetimeText(s string) bool {
	return len(s) == 19 && s[4] == '-' && s[7] == '-' && s[10] == ' ' && s[13] == ':' && s[16] == ':' &&
		allASCIIDigits(s[0:4]+s[5:7]+s[8:10]+s[11:13]+s[14:16]+s[17:19])
}

// isTimeText: "hh:mm:ss" or "hhh:mm:ss", with or without a leading minus.
func isTimeText(s string) bool {
	s = strings.TrimPrefix(s, "-")
	h, rest, ok := strings.Cut(s, ":")
	return ok && (len(h) == 2 || len(h) == 3) && len(rest) == 5 && rest[2] == ':' &&
		allASCIIDigits(h+rest[0:2]+rest[3:5])
}

func allASCIIDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
