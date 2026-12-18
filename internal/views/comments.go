package views

import (
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/archive"
)

// The COMMENT ON statements a file carries when Input.Comments is set: one
// on the events view and its main columns, one on each state view. DuckDB
// keeps them in its catalog (duckdb_views().comment, duckdb_columns().comment),
// and a tool or assistant that reads the catalog to write SQL reads them too.
// Without them the events view is a table of opaque names: asked how many rows
// were deleted, a reader that sees only the table views looks for a status
// column there and answers zero.
//
// Every sentence here is shared by every source family the index takes, so it
// states nothing only one of them does. Three facts drive the wording:
//
//   - The row images are JSON, and a number inside them is a JSON number on one
//     family and a JSON string on another (and on both for some column types),
//     so the text says ->> returns text and to cast, which holds either way.
//   - The columns that hold source coordinates (file and position, transaction
//     id, connection, statement text) mean different things per family, so they
//     carry no comment rather than a sentence that is false for one of them.
//   - A source can send only part of an earlier row; the columns it did not send
//     hold a marker object. Said once, without naming the setting behind it.

// eventColumnComments are the events view's commented columns, keyed by the
// OUTPUT column name. A source column the projection renders as two outputs
// (event_type, commit_ts_us) is mapped in eventCommentColumns below.
var eventColumnComments = map[string]string{
	"event_timestamp": "When the change happened at the source, as a timestamp with time zone. " +
		"Filter and order by time with this column.",
	"schema_name": "Schema of the source table the change was made in.",
	"table_name":  "Name of the source table the change was made in, without its schema.",
	"event_type": "Kind of change: 'INSERT', 'UPDATE' or 'DELETE'. " +
		"A code this file does not name shows as its number.",
	"event_type_code": "Numeric form of event_type: 1 INSERT, 2 UPDATE, 3 DELETE.",
	"pk_values": "Primary key of the changed row, as text. A key of several columns joins " +
		"its values with '|', in the order the key columns appear in the table (not the order " +
		"the key declares them), and a '|' or '\\' inside a value is preceded by '\\'. " +
		"Compare it as text, for example pk_values = '42' or pk_values = '7|2'. " +
		"Empty when no primary key was known for the table.",
	"changed_columns": "For an UPDATE, a JSON array of the names of the columns whose value changed. " +
		"NULL for an INSERT or a DELETE, and when it could not be worked out.",
	"row_before": "The row before the change, as a JSON object of column name to value: " +
		"the deleted row for a DELETE, the earlier values for an UPDATE, NULL for an INSERT. " +
		"row_before->>'column_name' returns the value as text; cast it before comparing or adding " +
		"numbers, for example CAST(row_before->>'column_name' AS DECIMAL(18,2)). " +
		"A column the source did not send holds a marker object instead of its value.",
	"row_after": "The row after the change, as a JSON object of column name to value: " +
		"the new row for an INSERT, the new values for an UPDATE, NULL for a DELETE. " +
		"Read it like row_before: row_after->>'column_name' returns text.",
	"commit_time": "When the change's transaction committed, to the microsecond, as a UTC timestamp " +
		"without time zone, if the source records it; NULL otherwise. Use event_timestamp to filter by time.",
}

// eventCommentColumns lists, in the view's column order, the output columns a
// source column of archive.BinlogEventColumns produces, for the ones that carry
// a comment. Walked over BinlogEventColumns minus ExcludeEventColumns, the same
// way writeEventSelect walks it, so a comment is never written for a column the
// view does not have: COMMENT ON COLUMN over a missing column is an error.
var eventCommentColumns = map[string][]string{
	"event_timestamp": {"event_timestamp"},
	"schema_name":     {"schema_name"},
	"table_name":      {"table_name"},
	"event_type":      {"event_type_code", "event_type"},
	"pk_values":       {"pk_values"},
	"changed_columns": {"changed_columns"},
	"row_before":      {"row_before"},
	"row_after":       {"row_after"},
	"commit_ts_us":    {"commit_time"},
}

// eventsScope is which legs the events view of this file reads, for the
// sentence that says what it may be missing.
type eventsScope int

const (
	eventsAbsent   eventsScope = iota // the file defines no events view
	eventsArchives                    // archived files only
	eventsIndex                       // the index only
	eventsBoth                        // archived files and the index
)

// eventsScopeOf answers for the events view this render wrote: events is
// writeEventsView's own answer, and the legs are read the way it reads them.
func eventsScopeOf(in Input, events bool) eventsScope {
	if !events {
		return eventsAbsent
	}
	cold := !in.ArchiveDiscoveryFailed && len(in.ArchiveSources) > 0
	switch {
	case in.LiveIndex != nil && cold:
		return eventsBoth
	case in.LiveIndex != nil:
		return eventsIndex
	default:
		return eventsArchives
	}
}

// scopeCaveat is what a partial events view may be missing, said of subject
// ("It", "That view"). Empty when the view reads both legs.
func scopeCaveat(scope eventsScope, subject string) string {
	switch scope {
	case eventsArchives:
		return " " + subject + " holds archived changes only, so the most recent ones may be missing."
	case eventsIndex:
		return " " + subject + " holds only the changes the index still keeps, so older ones may be missing."
	}
	return ""
}

// eventsViewComment is the comment on the events view itself. tables says
// the file also defines table views, the only case in which the comment may
// point at them.
//
// Deletions are qualified: a row removed by TRUNCATE, or by a foreign-key
// cascade on a source that does not log the cascaded rows, has no row here,
// and an unqualified "a deleted row is found here" would turn that absence
// into "nothing was deleted".
func eventsViewComment(scope eventsScope, tables bool) string {
	s := "History of row changes captured from the source database: one row per captured " +
		"INSERT, UPDATE or DELETE of one row, named by schema_name, table_name and pk_values. "
	if tables {
		s += "The table views hold rows at one point in time and no history, so a row removed by " +
			"a DELETE statement is found here: "
	} else {
		s += "A row removed by a DELETE statement is found here: "
	}
	s += "event_type = 'DELETE', with the row as it was in row_before. " +
		"Rows removed by TRUNCATE, or by a foreign-key cascade on some sources, are not here. " +
		"Read a value with row_before->>'column_name' or row_after->>'column_name', which return text."
	return s + scopeCaveat(scope, "It")
}

// stateViewComment is the comment on one state view. events is the events
// view's name as a reader can type it from any current database, or empty
// when this file has none.
func stateViewComment(t BaselineTable, events string, scope eventsScope) string {
	s := fmt.Sprintf("Rows of the source table %s.%s at one point in time (the snapshot this "+
		"file reads), not its history. A row deleted before that point is not here.",
		t.Schema, t.Table)
	if events == "" {
		return s + " The change history is not in this file."
	}
	return s + fmt.Sprintf(" Its changes, including rows removed by a DELETE statement, are in "+
		"the %s view: WHERE schema_name = %s AND table_name = %s.",
		events, sqlString(t.Schema), sqlString(t.Table)) + scopeCaveat(scope, "That view")
}

// eventsCommentName is the events view's name as written inside a comment:
// three parts under a database, as viewRef creates it. Two parts (db.events)
// would read as schema db of the CURRENT database first, and after USE <db>
// with a source schema of the same name that is the wrong place. Database is
// validated to a bare lowercase identifier, so no part needs quoting.
func (in Input) eventsCommentName() string {
	if in.Database == "" {
		return eventsViewName
	}
	return in.Database + ".main." + eventsViewName
}

// writeViewComments writes the COMMENT ON statements for the views this render
// created. events says the events view was written; it is passed in, not
// re-derived, so a comment is never aimed at a view that is not there.
//
// It runs LAST, after every CREATE VIEW. `duckdb -init` stops at the first
// failing statement and keeps what ran before it, so a COMMENT that fails can
// cost the comments after it and never a view. Its producers are files a
// person loads; a caller that executes the render from Go leaves Comments off,
// where one failing statement would fail the whole Exec.
func writeViewComments(b *strings.Builder, in Input, events bool) {
	if !in.Comments {
		return
	}
	var plans []statePlan
	if len(in.Baselines) > 0 {
		plans = selectedStatePlans(in)
	}
	if !events && len(plans) == 0 {
		return
	}
	b.WriteString("-- Descriptions of the views above, for tools and assistants that read DuckDB\n")
	b.WriteString("-- comments (duckdb_views().comment, duckdb_columns().comment). They come after\n")
	b.WriteString("-- every view on purpose: a COMMENT that fails costs no view. The view comments\n")
	b.WriteString("-- come before the column comments, which an older DuckDB may refuse on a view.\n")
	scope := eventsScopeOf(in, events)
	ref := in.viewRef(eventsViewName)
	if events {
		fmt.Fprintf(b, "COMMENT ON VIEW %s IS %s;\n", ref, sqlString(eventsViewComment(scope, len(plans) > 0)))
	}
	name := ""
	if events {
		name = in.eventsCommentName()
	}
	for _, p := range plans {
		fmt.Fprintf(b, "COMMENT ON VIEW %s IS %s;\n", in.stateRef(p), sqlString(stateViewComment(p.table, name, scope)))
	}
	if events {
		exclude := make(map[string]bool, len(in.ExcludeEventColumns))
		for _, c := range in.ExcludeEventColumns {
			exclude[strings.ToLower(c)] = true
		}
		for _, c := range archive.BinlogEventColumns {
			if exclude[strings.ToLower(c.Name)] {
				continue
			}
			for _, out := range eventCommentColumns[c.Name] {
				fmt.Fprintf(b, "COMMENT ON COLUMN %s.%s IS %s;\n", ref, quoteIdent(out), sqlString(eventColumnComments[out]))
			}
		}
	}
	b.WriteString("\n")
}
