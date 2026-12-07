package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
)

// Columns of a type a server extension defines (#3467). VillageSQL reports
// such a column in information_schema.COLUMNS with DATA_TYPE spelled
// `extension.type` (vsql_uuid.uuid, vsql_complex.COMPLEX,
// vsql_network_address.INET), and its binlog carries the value as bytes that
// look like any VARBINARY. DBTrail does not read those values: stored as text
// they were silently corrupted, a key of such a type stopped capture of the
// whole server, and the copy mixed text and broken bytes. So a table with one
// is left out of capture and of the copy, with a reason that names the column
// and its type, the same way a table with no primary key is left out.
//
// The dot is the whole signal: no built-in MySQL or MariaDB DATA_TYPE holds
// one (MariaDB's own uuid and inet6 do not), and a PostgreSQL snapshot stores
// an empty data_type. DATA_TYPE only, never COLUMN_TYPE: an ENUM or SET label
// can hold a dot.

// ExclusionReasonExtensionType starts the reason recorded for a table left
// out for a column of an extension type. Persisted vocabulary, like the other
// ExclusionReason constants: the status report recognizes it by this prefix.
const ExclusionReasonExtensionType = "extension type"

// snapshotExclusionReasonMax is the width of snapshot_exclusions.reason
// (VARCHAR(64), counted in characters). A reason longer than that would fail
// the whole snapshot's transaction under a strict sql_mode, which is the DDL
// hook failing and capture stopping: so the writer cuts it to fit.
const snapshotExclusionReasonMax = 64

// ExtensionColumn is one column of an extension type, as the source reports it.
type ExtensionColumn struct {
	Name string
	Type string
}

// IsExtensionType reports whether a DATA_TYPE names a type a server extension
// defines: two non-empty parts around a dot. Surrounding spaces are ignored.
func IsExtensionType(dataType string) bool {
	t := strings.TrimSpace(dataType)
	i := strings.IndexByte(t, '.')
	return i > 0 && i < len(t)-1
}

// IsExtensionTypeReason reports whether a recorded exclusion reason includes
// the extension-type reason, alone or joined with others.
func IsExtensionTypeReason(reason string) bool {
	for p := range strings.SplitSeq(reason, strings.TrimSpace(ExclusionReasonSeparator)) {
		if strings.HasPrefix(strings.TrimSpace(p), ExclusionReasonExtensionType+":") {
			return true
		}
	}
	return false
}

// ExtensionTypeReason is the reason for a table whose columns of an extension
// type are cols, in column order: the first one by name and type, and how
// many more there are. Empty for no columns.
func ExtensionTypeReason(cols []ExtensionColumn) string {
	if len(cols) == 0 {
		return ""
	}
	s := ExclusionReasonExtensionType + ": column " + cols[0].Name + " is " + strings.TrimSpace(cols[0].Type)
	switch n := len(cols) - 1; n {
	case 0:
	case 1:
		s += ", and 1 more column"
	default:
		s += ", and " + strconv.Itoa(n) + " more columns"
	}
	return s
}

// fitExclusionReason cuts a reason to what snapshot_exclusions.reason holds,
// on a character boundary, ending in "..." when cut.
func fitExclusionReason(reason string) string {
	if utf8.RuneCountInString(reason) <= snapshotExclusionReasonMax {
		return reason
	}
	r := []rune(reason)
	return string(r[:snapshotExclusionReasonMax-3]) + "..."
}

// extensionColumnsByTable collects, per "schema.table", the columns whose
// DATA_TYPE is an extension type, in the order the rows come (ordinal order).
func extensionColumnsByTable(columns []columnRow) map[string][]ExtensionColumn {
	var out map[string][]ExtensionColumn
	for _, c := range columns {
		if !IsExtensionType(c.dataType) {
			continue
		}
		if out == nil {
			out = make(map[string][]ExtensionColumn)
		}
		key := c.schemaName + "." + c.tableName
		out[key] = append(out[key], ExtensionColumn{Name: c.columnName, Type: strings.TrimSpace(c.dataType)})
	}
	return out
}

// extensionTablesLine is the line the snapshot's refusals give for tables with
// a column of an extension type, "" when there are none: each table with
// every such column and its type, sorted by table.
func extensionTablesLine(ext map[string][]ExtensionColumn) string {
	if len(ext) == 0 {
		return ""
	}
	keys := make([]string, 0, len(ext))
	for key := range ext {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key+" ("+DescribeExtensionColumns(ext[key])+")")
	}
	return "tables with a column of a type a server extension defines, which DBTrail does not capture: " + strings.Join(parts, ", ")
}

// DescribeExtensionColumns renders columns as "u vsql_uuid.uuid, c
// vsql_complex.COMPLEX", every one, for the surfaces that are not limited to
// the recorded reason's width (doctor, the snapshot's refusals).
func DescribeExtensionColumns(cols []ExtensionColumn) string {
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		parts = append(parts, c.Name+" "+c.Type)
	}
	return strings.Join(parts, ", ")
}

// excludeExtensionTypedTables moves out of r every table holding a column of
// an extension type, recording it as excluded with the extension-type reason.
// This is for snapshots written before #3467, which still hold such tables:
// without it, a capture upgraded onto one would keep corrupting their values
// (and stop on a key of such a type) until the next schema change.
func (r *Resolver) excludeExtensionTypedTables() {
	for key, tm := range r.tables {
		var cols []ExtensionColumn
		for _, c := range tm.Columns {
			if IsExtensionType(c.DataType) {
				cols = append(cols, ExtensionColumn{Name: c.Name, Type: strings.TrimSpace(c.DataType)})
			}
		}
		if len(cols) == 0 {
			continue
		}
		delete(r.tables, key)
		if r.excluded == nil {
			r.excluded = make(map[string]string)
		}
		reason := ExtensionTypeReason(cols)
		if prev := r.excluded[key]; prev != "" && !IsExtensionTypeReason(prev) {
			reason = prev + ExclusionReasonSeparator + reason
		}
		r.excluded[key] = reason
	}
}

// ExtensionTypeRefusal reports why schema.table must not be read back from
// the index, or "" when nothing stops it: the table is recorded as left out
// for a column of an extension type, or a snapshot still holds such a column
// for it. It reads the newest snapshot and every snapshot in also (the ones
// the events at hand were captured under), so an event a build before #3467
// stored with such a column is refused too, not turned into a wrong value.
//
// Recovery and reconstruction call it before they build anything: neither
// can write a value of such a type back, and the bytes such a build stored
// are not the value.
func ExtensionTypeRefusal(ctx context.Context, db *sql.DB, schema, table string, also ...int) (string, error) {
	var latest int
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&latest); err != nil {
		// No schema_snapshots at all: nothing was ever snapshotted, so
		// nothing records such a column. Any other error is said.
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1146 {
			return "", nil
		}
		return "", fmt.Errorf("metadata: read the newest schema snapshot: %w", err)
	}
	ids := []any{}
	seen := map[int]bool{}
	for _, id := range append([]int{latest}, also...) {
		if id > 0 && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return "", nil
	}
	in := strings.TrimRight(strings.Repeat("?,", len(ids)), ",")
	args := append(append([]any{}, ids...), schema, table)

	var hasExclusions bool
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) > 0 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'snapshot_exclusions'",
	).Scan(&hasExclusions); err != nil {
		return "", fmt.Errorf("metadata: check snapshot_exclusions table: %w", err)
	}
	if hasExclusions {
		rows, err := db.QueryContext(ctx,
			"SELECT reason FROM snapshot_exclusions WHERE snapshot_id IN ("+in+") AND schema_name = ? AND table_name = ?", args...)
		if err != nil {
			return "", fmt.Errorf("metadata: read snapshot_exclusions for %s.%s: %w", schema, table, err)
		}
		defer rows.Close()
		for rows.Next() {
			var reason string
			if err := rows.Scan(&reason); err != nil {
				return "", fmt.Errorf("metadata: scan snapshot_exclusions row: %w", err)
			}
			if IsExtensionTypeReason(reason) {
				return reason, nil
			}
		}
		if err := rows.Err(); err != nil {
			return "", fmt.Errorf("metadata: iterate snapshot_exclusions: %w", err)
		}
	}

	rows, err := db.QueryContext(ctx,
		"SELECT column_name, data_type FROM schema_snapshots WHERE snapshot_id IN ("+in+") AND schema_name = ? AND table_name = ? AND data_type LIKE '%_._%' ORDER BY snapshot_id DESC, ordinal_position",
		args...)
	if err != nil {
		return "", fmt.Errorf("metadata: read the snapshot columns of %s.%s: %w", schema, table, err)
	}
	defer rows.Close()
	var cols []ExtensionColumn
	names := map[string]bool{}
	for rows.Next() {
		var name, dataType string
		if err := rows.Scan(&name, &dataType); err != nil {
			return "", fmt.Errorf("metadata: scan snapshot column: %w", err)
		}
		if IsExtensionType(dataType) && !names[name] {
			names[name] = true
			cols = append(cols, ExtensionColumn{Name: name, Type: strings.TrimSpace(dataType)})
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("metadata: iterate snapshot columns: %w", err)
	}
	return ExtensionTypeReason(cols), nil
}

// ErrExtensionType matches (errors.Is) every ExtensionTypeRefusalError, so a
// caller can tell the refusal from a failure to read the index.
var ErrExtensionType = errors.New("the table has a column of a type a server extension defines")

// extensionTypeError is the refusal; see ExtensionTypeRefusalError.
type extensionTypeError struct{ schema, table, reason, what string }

func (e *extensionTypeError) Error() string {
	return fmt.Sprintf("%s.%s has a column of a type a server extension defines (%s): DBTrail does not capture or read values of such types, "+
		"and any it stored before this check are not the real values, so %s for this table", e.schema, e.table, e.reason, e.what)
}

func (e *extensionTypeError) Is(target error) bool { return target == ErrExtensionType }

// ExtensionTypeRefusalError is the refusal recovery and reconstruction give
// for a table ExtensionTypeRefusal names. what is the thing not done
// ("no reversal SQL is generated", "the row is not reconstructed").
func ExtensionTypeRefusalError(schema, table, reason, what string) error {
	return &extensionTypeError{schema: schema, table: table, reason: reason, what: what}
}

// DDLSnapshotExcludedWarning is the log line for the tables a snapshot taken
// after a schema change left out, logged with metadata.DescribeExcluded so
// each table carries its reason: a column of an extension type is fixed
// differently from a missing key, and its reason names the column and type.
// Shared by the stream's DDL hook and `bintrail index`.
const DDLSnapshotExcludedWarning = "auto-snapshot EXCLUDED tables that are not InnoDB, lack an explicit primary key, or have a column of a type a server extension defines: " +
	"their row events are not captured and they are absent from this snapshot; every other table is captured. " +
	"Add a primary key (and use InnoDB) to capture a table left out for those; one with a column of an extension type stays out until that column is gone"

// ExtensionTypeExcludedTables returns the tables ("schema.table" → reason) the
// newest schema snapshot leaves out for a column of an extension type, and
// those it still holds with such a column (a snapshot a build before #3467
// wrote). The copy's check for tables new since its snapshot reads it: such a
// table is absent from the copy on purpose, and counting it as new would ask
// for a full read at every update that leaves it out again. An index with no
// snapshot gives none.
func ExtensionTypeExcludedTables(ctx context.Context, db *sql.DB) (map[string]string, error) {
	var latest int
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&latest); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1146 {
			return nil, nil
		}
		return nil, fmt.Errorf("metadata: read the newest schema snapshot: %w", err)
	}
	if latest == 0 {
		return nil, nil
	}
	out := map[string]string{}
	excluded, err := loadSnapshotExclusions(db, latest)
	if err != nil {
		return nil, err
	}
	for key, reason := range excluded {
		if IsExtensionTypeReason(reason) {
			out[key] = reason
		}
	}
	rows, err := db.QueryContext(ctx,
		"SELECT schema_name, table_name, column_name, data_type FROM schema_snapshots WHERE snapshot_id = ? AND data_type LIKE '%_._%' ORDER BY schema_name, table_name, ordinal_position", latest)
	if err != nil {
		return nil, fmt.Errorf("metadata: read the snapshot columns: %w", err)
	}
	defer rows.Close()
	legacy := map[string][]ExtensionColumn{}
	for rows.Next() {
		var s, t, c, d string
		if err := rows.Scan(&s, &t, &c, &d); err != nil {
			return nil, fmt.Errorf("metadata: scan snapshot column: %w", err)
		}
		if IsExtensionType(d) {
			legacy[s+"."+t] = append(legacy[s+"."+t], ExtensionColumn{Name: c, Type: strings.TrimSpace(d)})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("metadata: iterate snapshot columns: %w", err)
	}
	for key, cols := range legacy {
		if _, ok := out[key]; !ok {
			out[key] = ExtensionTypeReason(cols)
		}
	}
	return out, nil
}

// WarnDDLExclusions logs DDLSnapshotExcludedWarning for the tables a snapshot
// taken after a schema change left out, each with its reason, and nothing
// when none was. The stream's DDL hook and `bintrail index` both call it.
func WarnDDLExclusions(stats SnapshotStats) {
	if len(stats.Excluded) == 0 {
		return
	}
	slog.Warn(DDLSnapshotExcludedWarning,
		"excluded_tables", DescribeExcluded(stats.Excluded),
		"snapshot_id", stats.SnapshotID)
}
