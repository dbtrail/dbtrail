package baseline

import (
	"log/slog"
	"strings"
	"sync"
)

// A fold writes a PostgreSQL table again from PostgreSQL's text (the base
// read through PGAllTextSQL, its changes as they are), and stores typed the
// columns a snapshot of the table would store typed (#3315): the engine
// reads each one's text as its type with PGTypedFromTextSQL, under the same
// rules as the snapshot's writer (pgTypedValueOf), and a value those rules
// do not take stops the statement with PGNotTypedMark, which the fold reads
// as "write the table as text", as a snapshot does.

// PGNotTypedMark is in the error of a statement that read, with
// PGTypedFromTextSQL, a value whose type does not hold it with the same text.
const PGNotTypedMark = "bintrail: a value that is not stored typed"

// PGTypedFromTextSQL is the SQL that reads q, a column of PostgreSQL's text,
// as as, a type a column is stored as (PGTypedAs): NULL for a NULL, the value
// when the value's text (PGTextSQL) is q, and an error naming PGNotTypedMark
// for any other text. So it takes exactly what the snapshot's writer takes:
// the cast would also take text PostgreSQL does not write (" 1", "true",
// "2024-01-02 03:04:05+05:30") and read it as a value whose text is another.
// The two refusals before it are of text the cast reads back the same and
// the copy does not read (its views refuse them): 24:00:00, and a date
// before the common era.
//
// The error names the column (q), never its value: a row's contents do not
// go into a log.
func PGTypedFromTextSQL(q, as string) string {
	notTyped := "error(" + sqlQuoteLiteral(PGNotTypedMark+": column "+q) + ")"
	var refuse string
	switch kind, _ := pgTypedKindOf(as); kind {
	case pgKindDate, pgKindTimestamp, pgKindTimestamptz:
		refuse = " WHEN ends_with(" + q + ", ' BC') THEN " + notTyped
	case pgKindTime:
		refuse = " WHEN starts_with(" + q + ", '24:') THEN " + notTyped
	}
	v := "TRY_CAST(" + q + " AS " + as + ")"
	return "CASE WHEN " + q + " IS NULL THEN NULL" + refuse +
		" WHEN " + PGTextSQL(v) + " IS NOT DISTINCT FROM " + q + " THEN " + v +
		" ELSE " + notTyped + " END"
}

var pgTypedCopyWarn sync.Once

// PGTypedCopyOn reads BINTRAIL_PG_TYPED_COPY (PGTypedDisableEnv): on unless
// 0, false, no or off. Another value keeps it on, with one warning.
func PGTypedCopyOn(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0", "false", "no", "off":
		return false
	case "", "1", "true", "yes", "on":
		return true
	}
	pgTypedCopyWarn.Do(func() {
		slog.Warn(PGTypedDisableEnv+" is not one of 0, false, no, off, 1, true, yes or on; PostgreSQL snapshots store columns as their type, as by default",
			"value", raw)
	})
	return true
}
