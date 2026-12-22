package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A MySQL table capture leaves out: one with no primary key, or not on
// InnoDB. A full read holds its rows, and no later change of it reaches the
// index, so an update has nothing to lay over them. Refusing it refused the
// whole update, at every slot, for every table of the server (#3621). The
// update publishes it as its full read left it, and says so
// (TableReport.NotCovered); a new full read brings it up to date.

// quotedInDDL is the quoted text of a CREATE TABLE: strings (a comment, a
// default) and backquoted names.
var quotedInDDL = regexp.MustCompile("(?s)'(?:[^'\\\\]|\\\\.|'')*'|`(?:[^`]|``)*`")

var (
	primaryKeyInDDL = regexp.MustCompile(`(?i)\bPRIMARY\s+KEY\b`)
	uniqueInDDL     = regexp.MustCompile(`(?i)\bUNIQUE\b`)
	notNullInDDL    = regexp.MustCompile(`(?i)\bNOT\s+NULL\b`)
	innerParens     = regexp.MustCompile(`\([^()]*\)`)
	engineInDDL     = regexp.MustCompile(`(?i)\bENGINE\s*=?\s*(\w+)`)
	// A unique index as SHOW CREATE TABLE writes it, on a line of its own:
	// what follows the opening parenthesis is its columns.
	uniqueIndexLine = regexp.MustCompile("(?i)^\\s*UNIQUE\\s+(?:KEY|INDEX)\\s+`(?:[^`]|``)*`\\s*\\((.*)$")
	// One column of an index, with what follows its name: a length when the
	// index holds only a prefix.
	indexColumn = regexp.MustCompile("^\\s*(`(?:[^`]|``)*`)(\\(\\d+\\))?(?:\\s+(?:ASC|DESC))?\\s*([,)])")
)

// UncapturedDefinition says why capture leaves out a table created by
// createSQL (a snapshot file's own CREATE TABLE), "" when nothing in it says
// so. No definition (a PostgreSQL file) says nothing.
//
// The key is the one capture goes by, information_schema's COLUMN_KEY 'PRI':
// a table with no PRIMARY KEY has one when a unique index is on whole columns
// that are all NOT NULL. A unique index that cannot be read as either kind
// counts as a key, so the table is treated as any other.
func UncapturedDefinition(createSQL string) string {
	// Strings go first, so that the text of a comment is never read.
	withNames := quotedInDDL.ReplaceAllStringFunc(createSQL, func(q string) string {
		if q[0] == '`' {
			return q
		}
		return "''"
	})
	bare := quotedInDDL.ReplaceAllString(createSQL, "''")
	if strings.TrimSpace(bare) == "" {
		return ""
	}
	if !primaryKeyInDDL.MatchString(bare) && !uniqueStandsForKey(withNames) {
		return "it has no primary key"
	}
	if m := engineInDDL.FindStringSubmatch(bare); m != nil && !strings.EqualFold(m[1], "InnoDB") {
		return "it is not on InnoDB"
	}
	return ""
}

// uniqueStandsForKey says whether a unique index of the table may be what
// MySQL takes for its key.
func uniqueStandsForKey(ddl string) bool {
	lines := strings.Split(ddl, "\n")
	nullable := make(map[string]bool)
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if name := quotedInDDL.FindString(l); name != "" && strings.HasPrefix(l, name) {
			l = quotedInDDL.ReplaceAllString(l, "''")
			// Not the NOT NULL of an expression (a generated column, a check).
			for prev := ""; l != prev; {
				prev, l = l, innerParens.ReplaceAllString(l, "")
			}
			nullable[strings.ToLower(name)] = !notNullInDDL.MatchString(l)
		}
	}
	for _, l := range lines {
		if !uniqueInDDL.MatchString(quotedInDDL.ReplaceAllString(l, "''")) {
			continue
		}
		m := uniqueIndexLine.FindStringSubmatch(l)
		if m == nil {
			return true // not as SHOW CREATE TABLE writes it
		}
		if !hasNullablePart(m[1], nullable) {
			return true
		}
	}
	return false
}

// hasNullablePart says whether one of an index's columns rules it out as the
// table's key: it accepts NULL, or the index holds a prefix or an expression.
func hasNullablePart(cols string, nullable map[string]bool) bool {
	for {
		m := indexColumn.FindStringSubmatch(cols)
		if m == nil {
			return strings.HasPrefix(strings.TrimSpace(cols), "(")
		}
		if m[2] != "" || nullable[strings.ToLower(m[1])] {
			return true
		}
		if m[3] == ")" {
			return false
		}
		cols = cols[len(m[0]):]
	}
}

// carryUncaptured publishes schema.table as its full read left it when the
// newest schema snapshot leaves it out, ok false when that is not this table
// or it cannot be: the caller goes on, and refuses as before.
//
// Only a file whose own definition is of a table capture leaves out: then it
// was left out all along, and the file is a full read with no change folded
// in. One that had a key when it was read lost it since, and its captured
// changes stop at an unknown point.
//
// A statement that changed the table since the read refuses the update, as
// for any table: the file would no longer have the table's columns, or would
// bring removed rows back, and one full read cures it.
func carryUncaptured(ctx context.Context, cfg FullTableConfig, db *sql.DB, resolver *metadata.Resolver, schema, table, basePath string, snapshotTime time.Time, bmeta baseline.DumpMetadata, rep *TableReport, start time.Time) (ok bool, err error) {
	if cfg.OutputFormat != OutputFormatParquet || resolver == nil {
		return false, nil
	}
	reason, left := resolver.ExclusionReason(schema, table)
	if !left || metadata.IsExtensionTypeReason(reason) || !carriesAsRead(basePath) {
		return false, nil
	}
	why := UncapturedDefinition(bmeta.CreateTableSQL)
	if why == "" {
		return false, nil
	}
	// The read's own time, from its footer: snapshotTime is the folder's, and
	// moves at every update that carries the file.
	readAt := bmeta.SnapshotTimestamp
	if readAt.IsZero() || snapshotTime.Before(readAt) {
		readAt = snapshotTime
	}
	w := DDLWindow{Since: readAt, Until: cfg.At, Anchor: AnchorOf(bmeta), Cut: cfg.cut, Mark: ParseDDLMark(bmeta.DDLMark)}
	if err := CheckDestructiveDDL(ctx, db, schema, table, w); err != nil {
		return false, err
	}
	if err := checkNoDDLSinceRead(ctx, db, schema, table, w); err != nil {
		return false, err
	}
	linked, err := carryForward(ctx, basePath, cfg.snapshotDir, schema, table)
	if err != nil {
		return false, fmt.Errorf("carry %s.%s forward as its full read left it: %w", schema, table, err)
	}
	rep.CarriedForward, rep.CarriedByLink = true, linked
	rep.Files = []string{filepath.Join(schema, table+".parquet")}
	rep.NotCovered = fmt.Sprintf("%s, so its changes are not captured; it is as it was read from the source at %s, and a new full read brings it up to date",
		why, readAt.UTC().Format(time.RFC3339))
	rep.Duration = time.Since(start)
	level := slog.LevelInfo
	if waitWarnDue(schema+"."+table, readAt, time.Now()) {
		level = slog.LevelWarn
	}
	slog.Log(ctx, level, "table published as its last full read left it, not brought up to date: "+why+", so its changes are not captured",
		"schema", schema, "table", table, "read_at", readAt.UTC().Format(time.RFC3339), "linked", linked)
	return true, nil
}

// checkNoDDLSinceRead refuses with ErrSchemaChanged when the index records
// any statement on the table inside the window. An index with no record of
// statements has nothing to check, as for CheckDestructiveDDL.
func checkNoDDLSinceRead(ctx context.Context, db *sql.DB, schema, table string, w DDLWindow) error {
	rows, err := loadWindowDDLs(ctx, db, schema, table, w)
	if errors.Is(err, errSchemaChangesMissing) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check schema_changes for a change of %s.%s: %w", schema, table, err)
	}
	if w, err = windowWithUsableMark(ctx, db, rows, w); err != nil {
		return fmt.Errorf("check schema_changes for a change of %s.%s: %w", schema, table, err)
	}
	for _, d := range rows {
		if w.place(d.destructiveDDL) != ddlOutside {
			return fmt.Errorf("%w: %s.%s: %s was recorded at %s, after the table was read; a new full snapshot of the table is needed",
				ErrSchemaChanged, schema, table, d.Type, d.at())
		}
	}
	return nil
}

// checkCapturedSinceRead refuses with ErrSchemaChanged a table capture
// records now but did not when its file was read: the changes between that
// read and the ALTER TABLE that gave it a key (or moved it to InnoDB) were
// left out of the index for good, so laying the later ones over the file
// would publish rows the source does not have.
func checkCapturedSinceRead(schema, table, createSQL string) error {
	why := UncapturedDefinition(createSQL)
	if why == "" {
		return nil
	}
	return fmt.Errorf("%w: %s.%s: by the definition its snapshot was read with, %s, so its changes were not captured then; a new full snapshot of the table is needed",
		ErrSchemaChanged, schema, table, why)
}
