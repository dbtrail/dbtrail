package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/latin1"
)

// latestPerTableLoadTimeout bounds NewLatestPerTableResolver's union query.
// 15s sits comfortably under the shim's 30s resolverCacheTTL (the natural
// ceiling: a load slower than the TTL can never keep the cache fresh) while
// leaving generous headroom over the milliseconds a healthy index answers in
// — only a genuinely hung or drowning index DB trips it.
const latestPerTableLoadTimeout = 15 * time.Second

// ErrNoSnapshots signals "schema_snapshots is queryable but empty"
// — a benign first-install state, not a real failure. Callers that
// degrade gracefully when no snapshot exists (e.g. the shim's
// columnOrderFor falling back to alphabetical column ordering) can
// errors.Is against this sentinel to distinguish "operator hasn't
// run `bintrail snapshot` yet" from a genuine DB-side failure
// (table dropped post-upgrade, permissions revoked, connection
// lost) — which deserve a louder log channel.
//
// It is a comparable value, not an errors.New sentinel, so it can declare its
// usage-telemetry class (not_found: the snapshot the command needs does not
// exist yet) while errors.Is(err, ErrNoSnapshots) keeps working.
var ErrNoSnapshots error = noSnapshotsError{}

type noSnapshotsError struct{}

func (noSnapshotsError) Error() string { return "no snapshots found; run `bintrail snapshot` first" }

// TelemetryClass implements telemetry.Classed.
func (noSnapshotsError) TelemetryClass() string { return "not_found" }

// ─── Types ───────────────────────────────────────────────────────────────────

// ColumnMeta holds metadata for a single table column.
type ColumnMeta struct {
	Name            string
	OrdinalPosition int
	IsPK            bool
	DataType        string // e.g. "int", "datetime", "varchar" (information_schema.COLUMNS.DATA_TYPE)
	ColumnType      string // full type declaration, e.g. "int(11) unsigned", "datetime(6)" (COLUMN_TYPE). Empty on pre-#212 snapshots.
	IsGenerated     bool   // true for STORED or VIRTUAL generated columns
	// CharacterSet is information_schema.COLUMNS.CHARACTER_SET_NAME (#756).
	// Only meaningful for CHAR/VARCHAR — MySQL reports NULL for BINARY/
	// VARBINARY/BLOB/numeric columns (absorbed here as ""), and coerceTextEncoding
	// only consults it for those two types. Empty on pre-#756 snapshots (re-run
	// `bintrail snapshot` to capture it) and on PostgreSQL snapshots (#533 has no
	// MySQL-style charset concept), in which case an invalid-UTF-8 CHAR/VARCHAR
	// value cannot be safely transcoded and MapRow fails loud on it rather than
	// let json.Marshal replace it with U+FFFD.
	CharacterSet string
	// IsNullable is information_schema.COLUMNS.IS_NULLABLE as the snapshot
	// stored it: "YES", "NO", or "" when not known (a PostgreSQL snapshot).
	// The backup refresh compares it with the carried CREATE TABLE (#1665).
	IsNullable string
	// IsIdentityAlways marks a PostgreSQL GENERATED ALWAYS AS IDENTITY column (#557).
	// Recovery keeps it on a reverse-INSERT (with OVERRIDING SYSTEM VALUE) but omits
	// it from a reverse-UPDATE SET (PostgreSQL rejects SET on it). Always false for
	// MySQL/MariaDB snapshots (AUTO_INCREMENT accepts explicit values freely).
	IsIdentityAlways bool
	// NotRecorded marks a column whose place in the row is known and whose
	// definition is not (#3851): one that existed only between two ALTER
	// TABLE a capture read late, so that no schema snapshot ever showed it.
	// MapRow leaves its value out of the row. Only a capture's own resolver
	// holds such a column, in memory; no snapshot stores one.
	NotRecorded bool
}

// TableMeta holds the column mapping for a table, derived from a schema snapshot.
// Columns are in ordinal_position order (matching the binlog row value order).
type TableMeta struct {
	Schema    string
	Table     string
	Columns   []ColumnMeta // ordered by ordinal_position
	PKColumns []string     // PK column names in ordinal order
}

// PKColumnMetas returns the ColumnMeta entries for primary key columns,
// preserving their ordinal order. Used by BuildPKValues.
func (t *TableMeta) PKColumnMetas() []ColumnMeta {
	var pks []ColumnMeta
	for _, c := range t.Columns {
		if c.IsPK {
			pks = append(pks, c)
		}
	}
	return pks
}

// SnapshotStats is returned by TakeSnapshot with counts of what was captured.
type SnapshotStats struct {
	SnapshotID  int
	TableCount  int
	ColumnCount int
	FKCount     int
	// ExcludedTables lists "schema.table" names that failed validation
	// (non-InnoDB or no explicit primary key) and were left OUT of the
	// snapshot by TakeSnapshotExcludingInvalid (#1051) or TakeCaptureSnapshot
	// (#3369). Sorted. Always nil from the strict TakeSnapshot, which errors
	// on the same condition.
	ExcludedTables []string
	// Excluded is ExcludedTables with each table's names kept apart (a name
	// may itself hold a dot, so "schema.table" cannot be split back), the
	// reason recorded in snapshot_exclusions, and the free column name a
	// primary key would take. Same order as ExcludedTables.
	Excluded []ExcludedTable
}

// ExcludedTable is one table a snapshot left out, as snapshot_exclusions
// records it.
type ExcludedTable struct {
	Schema, Table string
	// Reason is the recorded reason: ExclusionReasonNotInnoDB,
	// ExclusionReasonNoPrimaryKey, or both joined by ExclusionReasonSeparator.
	Reason string
	// PKColumn is a column name the table does not already use, for the
	// primary key it would take; empty when only its engine is wrong.
	PKColumn string
}

// ─── Resolver ────────────────────────────────────────────────────────────────

// Resolver provides table metadata lookups from a single schema snapshot.
// It holds the full snapshot in memory for fast per-event lookups during indexing.
type Resolver struct {
	snapshotID int
	// snapshotTime is the snapshot's creation time (schema_snapshots.
	// snapshot_time, stamped from the bintrail host clock by TakeSnapshot
	// and WritePGSnapshot). Zero = unknown: any constructor that does not
	// set it — NewResolverFromTables without the At variant — which the
	// #700 drift guard treats as strict. The guard uses it to tell a STALE
	// snapshot (event at-or-after the snapshot) from a routine HISTORICAL
	// event (before it).
	snapshotTime time.Time
	tables       map[string]*TableMeta // key: "schema.table"
	// tableTimes is when each table ("schema.table") was read from the source,
	// for a snapshot that added schemas to an earlier one (#3780); nil when
	// every table was read at snapshotTime. See SnapshotTimeOf.
	tableTimes map[string]time.Time
	// excluded maps "schema.table" → validation reason for tables a DEGRADED
	// snapshot (TakeSnapshotExcludingInvalid, #1051) deliberately left out.
	// It lets consumers tell "excluded by validation — re-snapshotting
	// excludes it again, the table itself must change" apart from "absent
	// because the snapshot is stale — `bintrail snapshot` converges" (#1199).
	// Nil when the snapshot recorded no exclusions (strict snapshots always)
	// or the constructor has no index DB to read them from.
	excluded map[string]string
	// skipLogged holds the excluded tables whose skipped row events were
	// already logged under this snapshot (FirstExcludedSkip, #3369).
	// skipLoggedMu protects it and only it; nothing else is locked while it
	// is held, so it has no place in any lock order.
	skipLoggedMu sync.Mutex
	skipLogged   map[string]bool
}

// FirstExcludedSkip reports whether this is the first skipped row event of
// the validation-excluded table schema.table under this resolver, and records
// that it was seen. The parser logs the skip of an excluded table only then
// (#3369): since the first snapshot leaves such tables out, a busy log table
// without a key is the common case, and one warning per row event would flood
// the capture log from the first minute. Every skip is still counted in the
// capture ledger. A new snapshot is a new resolver, so the table is logged
// again once per snapshot. Safe for concurrent use.
func (r *Resolver) FirstExcludedSkip(schema, table string) bool {
	key := schema + "." + table
	r.skipLoggedMu.Lock()
	defer r.skipLoggedMu.Unlock()
	if r.skipLogged[key] {
		return false
	}
	if r.skipLogged == nil {
		r.skipLogged = make(map[string]bool)
	}
	r.skipLogged[key] = true
	return true
}

// NewResolver loads all table metadata for the given snapshot from the index
// database. Pass snapshotID=0 to load the most recent snapshot automatically.
func NewResolver(db *sql.DB, snapshotID int) (*Resolver, error) {
	if snapshotID == 0 {
		row := db.QueryRow("SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots")
		if err := row.Scan(&snapshotID); err != nil {
			return nil, fmt.Errorf("failed to query latest snapshot ID: %w", err)
		}
		if snapshotID == 0 {
			return nil, ErrNoSnapshots
		}
	}

	// column_type was added in #212; existing snapshots may lack the column
	// entirely. COALESCE handles the post-ALTER default empty string; for
	// databases still on the pre-ALTER schema, the caller must run
	// indexer.EnsureSchema first.
	rows, err := db.Query(`
		SELECT schema_name, table_name, column_name, ordinal_position,
		       column_key, data_type, COALESCE(column_type, '') AS column_type,
		       is_generated, is_identity_always,
		       COALESCE(character_set_name, '') AS character_set_name,
		       is_nullable
		FROM schema_snapshots
		WHERE snapshot_id = ?
		ORDER BY schema_name, table_name, ordinal_position`,
		snapshotID)
	if err != nil {
		return nil, fmt.Errorf("failed to query snapshot %d: %w", snapshotID, err)
	}
	defer rows.Close()

	r := &Resolver{snapshotID: snapshotID, tables: make(map[string]*TableMeta)}

	// Snapshot creation time. All rows of one snapshot share it, except in one
	// that added schemas to an earlier snapshot (#3780): there it is the
	// earlier one's, and tableTimes has each table's own. Best-effort: a failure leaves it zero (unknown), which the
	// #700 drift guard treats as STRICT — silently flipping historical
	// events from warn-and-proceed to hard-error — so the cause must be in
	// the logs, never swallowed.
	var snapTime, lastTime sql.NullTime
	if err := db.QueryRow(
		"SELECT MIN(snapshot_time), MAX(snapshot_time) FROM schema_snapshots WHERE snapshot_id = ?",
		snapshotID).Scan(&snapTime, &lastTime); err != nil {
		slog.Warn("could not read the snapshot's creation time — the schema-drift guard will treat ALL diverging events as stale (hard error), including historical ones",
			"snapshot_id", snapshotID, "error", err)
	} else if snapTime.Valid {
		r.snapshotTime = snapTime.Time
		if lastTime.Time.After(snapTime.Time) {
			if r.tableTimes, err = snapshotTableTimes(db, snapshotID); err != nil {
				return nil, fmt.Errorf("failed to read when the tables of snapshot %d were read: %w", snapshotID, err)
			}
		}
	}

	// Validation exclusions of a degraded snapshot (#1051). Best-effort like
	// the snapshot time, but the failure must be in the logs: without them an
	// excluded table's skips are misdiagnosed as a stale snapshot, and file
	// mode marks files failed with a remediation ("run `bintrail snapshot`")
	// that cannot converge (#1199).
	if excluded, exErr := loadSnapshotExclusions(db, snapshotID); exErr != nil {
		slog.Warn("could not read snapshot_exclusions — skips on a validation-excluded table will be misdiagnosed as a stale snapshot (file mode may fail files with a non-converging remediation)",
			"snapshot_id", snapshotID, "error", exErr)
	} else {
		r.excluded = excluded
	}

	stats, err := scanSnapshotRows(rows, r.tables)
	if err != nil {
		return nil, err
	}
	// A snapshot written before #3467 still holds tables with a column of an
	// extension type: they are left out here as a new snapshot leaves them out.
	r.excludeExtensionTypedTables()

	// Pre-#212 snapshots have no column_type, so coerceUnsigned cannot tell which
	// integer columns are UNSIGNED and silently indexes them as-is. Warn once (not
	// per row) so an operator who upgraded for the unsigned fix (#490) isn't misled
	// into thinking a stale snapshot is corrected.
	//
	// Gate on sawDataType so this MySQL-only warning never fires for a PostgreSQL
	// snapshot (#533): WritePGSnapshot leaves both data_type AND column_type empty
	// (PG carries no MySQL DATA_TYPE/COLUMN_TYPE, and UNSIGNED sign-correction is a
	// MySQL-only concern coerceUnsigned never runs for PG rows). A genuine pre-#212
	// MySQL snapshot always has a non-empty data_type (from information_schema), so
	// it still trips the warning; only the all-empty-data_type PG signature is
	// suppressed.
	if len(r.tables) > 0 && stats.sawDataType && !stats.sawColumnType {
		slog.Warn("snapshot predates column_type capture (#212); UNSIGNED integer "+
			"columns cannot be sign-corrected and are indexed with the wrong value when "+
			"the high bit is set (unsigned PKs also corrupt pk_hash) — re-run "+
			"`bintrail snapshot` to enable the fix",
			"snapshot_id", snapshotID)
	}

	return r, nil
}

// snapshotScanStats is what scanSnapshotRows learned about the rows it
// consumed, feeding the callers' pre-#212 warnings.
type snapshotScanStats struct {
	sawColumnType bool // any row carried a non-empty column_type
	sawDataType   bool // any row carried a non-empty data_type
	// pre212Tables lists (sorted, "schema.table") the tables whose rows carry
	// a data_type but NO column_type anywhere — the pre-#212 MySQL-snapshot
	// signature, tracked PER TABLE so a mixed per-table-newest union (one
	// post-#212 table alongside a retained pre-#212 one) still names the
	// affected tables instead of one table's freshness silencing the rest.
	// All-empty-data_type tables (the PG signature, #533) are never listed.
	pre212Tables []string
}

// scanSnapshotRows consumes a schema_snapshots result set (the 10-column
// SELECT shared by NewResolver and NewLatestPerTableResolver) into tables,
// keyed "schema.table", and reports the pre-#212 signals callers warn on.
func scanSnapshotRows(rows *sql.Rows, tables map[string]*TableMeta) (snapshotScanStats, error) {
	var stats snapshotScanStats
	tableSawColumnType := make(map[string]bool)
	tableSawDataType := make(map[string]bool)
	dupRows := make(map[string]int) // "schema.table" → identical duplicate rows dropped

	for rows.Next() {
		var schemaName, tableName, columnName, columnKey, dataType, columnType, characterSet, isNullable string
		var ordinalPosition int
		var isGenerated, isIdentityAlways bool

		if err := rows.Scan(&schemaName, &tableName, &columnName, &ordinalPosition, &columnKey, &dataType, &columnType, &isGenerated, &isIdentityAlways, &characterSet, &isNullable); err != nil {
			return stats, fmt.Errorf("failed to scan snapshot row: %w", err)
		}

		key := schemaName + "." + tableName
		tm, ok := tables[key]
		if !ok {
			tm = &TableMeta{Schema: schemaName, Table: tableName}
			tables[key] = tm
		}

		col := ColumnMeta{
			Name:             columnName,
			OrdinalPosition:  ordinalPosition,
			IsPK:             columnKey == "PRI",
			DataType:         dataType,
			ColumnType:       columnType,
			IsGenerated:      isGenerated,
			IsIdentityAlways: isIdentityAlways,
			CharacterSet:     characterSet,
			IsNullable:       isNullable,
		}
		// Duplicate (schema, table, ordinal_position) rows within one snapshot:
		// pre-#844 concurrent snapshot writers could share a snapshot_id and
		// re-insert every column (doubled or worse). Loading them verbatim
		// inflates the column count, and the parser's column-count guard then
		// skips every row event for the table ("column count mismatch") until
		// an operator re-snapshots (#1033). Rows arrive ordered by ordinal
		// (both callers' SELECTs ORDER BY ends with ordinal_position — any new
		// caller must preserve that), so duplicates are adjacent to the last
		// kept column.
		if n := len(tm.Columns); n > 0 && tm.Columns[n-1].OrdinalPosition == ordinalPosition {
			if tm.Columns[n-1] == col {
				dupRows[key]++
				continue
			}
			return stats, fmt.Errorf("snapshot is corrupt: %s has two different columns at ordinal_position %d (%q %s nullable=%s vs %q %s nullable=%s) — re-run `bintrail snapshot` to write a clean snapshot; if the table no longer exists at the source, delete that snapshot's rows from schema_snapshots instead",
				key, ordinalPosition, tm.Columns[n-1].Name, tm.Columns[n-1].ColumnType, tm.Columns[n-1].IsNullable, columnName, columnType, isNullable)
		}

		if columnType != "" {
			stats.sawColumnType = true
			tableSawColumnType[key] = true
		}
		if dataType != "" {
			stats.sawDataType = true
			tableSawDataType[key] = true
		}
		tm.Columns = append(tm.Columns, col)
		if col.IsPK {
			tm.PKColumns = append(tm.PKColumns, columnName)
		}
	}

	if err := rows.Err(); err != nil {
		return stats, fmt.Errorf("failed to iterate snapshot rows: %w", err)
	}

	for key := range tableSawDataType {
		if !tableSawColumnType[key] {
			stats.pre212Tables = append(stats.pre212Tables, key)
		}
	}
	sort.Strings(stats.pre212Tables)

	if len(dupRows) > 0 {
		names := make([]string, 0, len(dupRows))
		total := 0
		for k, n := range dupRows {
			names = append(names, k)
			total += n
		}
		sort.Strings(names)
		const nameCap = 20
		if len(names) > nameCap {
			names = names[:nameCap]
		}
		slog.Warn("snapshot contains duplicated column rows (typically pre-#844 concurrent snapshot writers); "+
			"loaded deduplicated — re-run `bintrail snapshot` to write a clean snapshot",
			"duplicate_rows", total,
			"table_count", len(dupRows),
			"tables", strings.Join(names, ", "))
	}

	return stats, nil
}

// NewLatestPerTableResolver loads, for EVERY (schema, table) present anywhere
// in schema_snapshots, that table's NEWEST snapshot rows — a whole-schema
// union view that is correct for both snapshot layouts (#603):
//
//   - MySQL/MariaDB: TakeSnapshot writes the whole schema under one
//     snapshot_id, so for every table present in the latest snapshot the
//     per-table-newest rows ARE the latest snapshot — a strict
//     generalization of NewResolver(db, 0).
//   - PostgreSQL: WritePGSnapshot writes ONE table per snapshot_id (a fresh
//     MAX+1 on every pgoutput RelationMessage), so "latest snapshot" is just
//     the last table that saw DML. The per-table-newest union is the only
//     whole-schema view a PG index has.
//
// Deliberate semantic (both source families): a table that appears ONLY in
// older snapshots — dropped (or renamed) at the source and re-snapshotted
// since — is still included, under its last-known shape. Its indexed history
// remains addressable (`SELECT * FROM _flashback.dropped AS OF <ts>` works
// off binlog_events, not the live schema), so hiding it from SHOW TABLES /
// column-order lookups would be the table-level analog of the dropped-column
// view bug fixed in #600. A re-created table resolves to its newest shape
// (last-write-wins per table).
//
// Scope: read/list surfaces only (the shim's SHOW TABLES, columnOrderFor and
// PK validation). Do NOT hand this resolver to the indexing/stream paths:
// SnapshotID() is 0 (the union spans many snapshot_ids, so there is no
// single id to stamp schema_version with) and SnapshotTime() is zero, which
// the #700 drift guard treats as strict.
//
// Returns ErrNoSnapshots when schema_snapshots is empty — same benign
// first-install sentinel as NewResolver.
func NewLatestPerTableResolver(db *sql.DB) (*Resolver, error) {
	// Bound the load: schema_snapshots grows without bound on a PG source (a
	// fresh snapshot per RelationMessage per stream restart), and the shim's
	// FIRST load after start runs inline in a customer's connection — an
	// unbounded query against a hung/slow index DB would freeze that mysql
	// session with nothing logged. On timeout we fail loud; the shim's
	// resolverCache surfaces the error with attribution (or serves its
	// sticky stale copy on later refreshes).
	ctx, cancel := context.WithTimeout(context.Background(), latestPerTableLoadTimeout)
	defer cancel()

	// The derived table groups on (schema_name, table_name) — not a leftmost
	// prefix of idx_snapshot_table (snapshot_id, schema_name, table_name), so
	// MySQL does a covering scan of that index plus a temp-table group-by.
	// Acceptable: callers cache the resolver (the shim's 30s resolverCache),
	// so the scan cost is bounded per TTL window, not per query.
	rows, err := db.QueryContext(ctx, `
		SELECT s.schema_name, s.table_name, s.column_name, s.ordinal_position,
		       s.column_key, s.data_type, COALESCE(s.column_type, '') AS column_type,
		       s.is_generated, s.is_identity_always,
		       COALESCE(s.character_set_name, '') AS character_set_name,
		       s.is_nullable
		FROM schema_snapshots s
		JOIN (
			SELECT schema_name, table_name, MAX(snapshot_id) AS snapshot_id
			FROM schema_snapshots
			GROUP BY schema_name, table_name
		) latest
		  ON latest.schema_name = s.schema_name
		 AND latest.table_name  = s.table_name
		 AND latest.snapshot_id = s.snapshot_id
		ORDER BY s.schema_name, s.table_name, s.ordinal_position`)
	if err != nil {
		return nil, fmt.Errorf("failed to query per-table-newest snapshots: %w", err)
	}
	defer rows.Close()

	r := &Resolver{tables: make(map[string]*TableMeta)}
	stats, err := scanSnapshotRows(rows, r.tables)
	if err != nil {
		return nil, err
	}
	if len(r.tables) == 0 {
		return nil, ErrNoSnapshots
	}
	// The union can hold a table's shape from a snapshot written before
	// #3467, with a column of an extension type: left out, as NewResolver
	// leaves it out.
	r.excludeExtensionTypedTables()
	// And a table the NEWEST snapshot leaves out for such a column (#3467):
	// the union still holds its shape from an older snapshot, from before an
	// ALTER TABLE added the column, and nothing after that ALTER is captured.
	// Resolved, it would answer any later moment with the state before it.
	// Best effort, like NewResolver's exclusions, and loud when it fails.
	if left, exErr := ExtensionTypeExcludedTables(context.Background(), db); exErr != nil {
		slog.Warn("could not read which tables the newest schema snapshot leaves out for a column of an extension type; such a table may be answered as it was before that column was added",
			"error", exErr)
	} else {
		for key, reason := range left {
			delete(r.tables, key)
			if r.excluded == nil {
				r.excluded = make(map[string]string)
			}
			r.excluded[key] = reason
		}
	}

	// Same pre-#212 stale-snapshot warning as NewResolver (see the rationale
	// there, including the PG all-empty-data_type suppression from #533), but
	// evaluated PER TABLE: the union can retain an old table's pre-#212 shape
	// next to freshly-snapshotted post-#212 tables, and a global saw-flag
	// would let the fresh ones silence the warning. Name the affected tables
	// (capped) so the operator knows what to re-snapshot or stop trusting.
	if n := len(stats.pre212Tables); n > 0 {
		names := stats.pre212Tables
		const nameCap = 20
		if len(names) > nameCap {
			names = names[:nameCap]
		}
		slog.Warn("some tables' newest snapshot predates column_type capture (#212); their "+
			"UNSIGNED integer columns cannot be sign-corrected and are indexed with the wrong "+
			"value when the high bit is set (unsigned PKs also corrupt pk_hash) — re-run "+
			"`bintrail snapshot` to enable the fix",
			"table_count", n,
			"tables", strings.Join(names, ", "))
	}

	return r, nil
}

// NewResolverFromTables creates a Resolver directly from a pre-built table map.
// The map key must be "schema.table". Primarily useful for testing. The
// snapshot time is left zero (unknown) — use NewResolverFromTablesAt to set it.
func NewResolverFromTables(snapshotID int, tables map[string]*TableMeta) *Resolver {
	return &Resolver{snapshotID: snapshotID, tables: tables}
}

// NewResolverFromTablesAt is NewResolverFromTables with an explicit snapshot
// creation time, for tests exercising the #700 historical-event distinction.
func NewResolverFromTablesAt(snapshotID int, snapshotTime time.Time, tables map[string]*TableMeta) *Resolver {
	return &Resolver{snapshotID: snapshotID, snapshotTime: snapshotTime, tables: tables}
}

// NewResolverFromTablesAtExcluding is NewResolverFromTablesAt with the
// snapshot's validation exclusions ("schema.table" → reason, #1051), for tests
// exercising the excluded-table skip diagnosis (#1199). Production resolvers
// load exclusions from snapshot_exclusions in NewResolver.
func NewResolverFromTablesAtExcluding(snapshotID int, snapshotTime time.Time, tables map[string]*TableMeta, excluded map[string]string) *Resolver {
	return &Resolver{snapshotID: snapshotID, snapshotTime: snapshotTime, tables: tables, excluded: excluded}
}

// WithTables returns a resolver equal to r except for the tables given
// ("schema.table" → its columns), which replace r's. r is not changed.
func (r *Resolver) WithTables(tables map[string]*TableMeta) *Resolver {
	out := &Resolver{snapshotID: r.snapshotID, snapshotTime: r.snapshotTime, tableTimes: r.tableTimes, excluded: r.excluded,
		tables: make(map[string]*TableMeta, len(r.tables)+len(tables))}
	for k, tm := range r.tables {
		out.tables[k] = tm
	}
	for k, tm := range tables {
		out.tables[k] = tm
	}
	return out
}

// SnapshotColumnFrom names one column as a snapshot stores it.
type SnapshotColumnFrom struct {
	SnapshotID int
	Column     string
}

// RewriteSnapshotTable replaces what snapshot snapshotID holds of
// schema.table with the columns cols name, in that order, each copied as
// its own snapshot stores it and renumbered (#3851). All in one transaction:
// on any error the snapshot is as it was. A column that is not stored exactly
// once under its name is an error.
//
// For a capture that reads a statement late: the snapshot it just took shows
// every table as the source has it now, and a table whose columns a later
// statement changed must be stored as it was at the statement being read.
func RewriteSnapshotTable(db *sql.DB, snapshotID int, schema, table string, cols []SnapshotColumnFrom) (err error) {
	if len(cols) == 0 {
		return fmt.Errorf("rewrite %s.%s in snapshot %d: no columns", schema, table, snapshotID)
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	var maxID sql.NullInt64
	var at sql.NullTime
	if err = tx.QueryRow(`SELECT MAX(id), MIN(snapshot_time) FROM schema_snapshots WHERE snapshot_id = ? AND schema_name = ? AND table_name = ?`,
		snapshotID, schema, table).Scan(&maxID, &at); err != nil {
		return err
	}
	if !maxID.Valid || !at.Valid {
		return fmt.Errorf("rewrite %s.%s in snapshot %d: the snapshot does not hold the table", schema, table, snapshotID)
	}
	for i, c := range cols {
		// id <= maxID: never a row this loop wrote.
		res, ierr := tx.Exec(`INSERT INTO schema_snapshots
			    (snapshot_id, snapshot_time, schema_name, table_name, column_name,
			     ordinal_position, column_key, data_type, column_type, character_set_name, is_nullable, column_default, is_generated)
			SELECT ?, ?, schema_name, table_name, column_name,
			       ?, column_key, data_type, column_type, character_set_name, is_nullable, column_default, is_generated
			FROM schema_snapshots
			WHERE snapshot_id = ? AND schema_name = ? AND table_name = ? AND BINARY column_name = ? AND id <= ?`,
			snapshotID, at.Time, i+1, c.SnapshotID, schema, table, c.Column, maxID.Int64)
		if ierr != nil {
			return ierr
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return fmt.Errorf("rewrite %s.%s in snapshot %d: snapshot %d stores column %q %d times, not once", schema, table, snapshotID, c.SnapshotID, c.Column, n)
		}
	}
	if _, err = tx.Exec(`DELETE FROM schema_snapshots WHERE snapshot_id = ? AND schema_name = ? AND table_name = ? AND id <= ?`,
		snapshotID, schema, table, maxID.Int64); err != nil {
		return err
	}
	return tx.Commit()
}

// SnapshotID returns the snapshot ID this resolver was loaded from.
func (r *Resolver) SnapshotID() int { return r.snapshotID }

// SnapshotTime returns the snapshot's creation time; zero when unknown
// (resolvers built by NewResolverFromTables without an explicit time).
func (r *Resolver) SnapshotTime() time.Time { return r.snapshotTime }

// SnapshotTimeOf is when the definition of schema.table the snapshot holds was
// read from the source. It differs from SnapshotTime only in a snapshot that
// added schemas to an earlier one (#3780). For a table the snapshot does not
// hold it is SnapshotTime.
func (r *Resolver) SnapshotTimeOf(schema, table string) time.Time {
	if t, ok := r.tableTimes[schema+"."+table]; ok {
		return t
	}
	return r.snapshotTime
}

// TableCount returns the number of tables in this resolver.
func (r *Resolver) TableCount() int { return len(r.tables) }

// Tables returns every TableMeta whose schema matches the argument,
// sorted by table name for deterministic output. Used by the shim to
// answer SHOW TABLES FROM _flashback/_diff/_snapshot (#315) and by
// any future caller needing a list view of the snapshot.
//
// Returns an empty slice (not nil) when the schema is unknown — that's
// the same shape MySQL itself returns for SHOW TABLES FROM <empty db>,
// so callers can treat it as "nothing to display" without a nil check.
func (r *Resolver) Tables(schema string) []*TableMeta {
	out := make([]*TableMeta, 0)
	for _, t := range r.tables {
		if t.Schema == schema {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Table < out[j].Table })
	return out
}

// AllTables returns every TableMeta in the snapshot, sorted by schema then
// table for deterministic output. Used by verify's baseline-anchored mode to
// enumerate the full table universe, so a snapshot table with no baseline
// surfaces in the report instead of silently producing no row.
func (r *Resolver) AllTables() []*TableMeta {
	out := make([]*TableMeta, 0, len(r.tables))
	for _, t := range r.tables {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Table < out[j].Table
	})
	return out
}

// Resolve returns metadata for a given schema.table.
// Returns an error if the table is not found in the snapshot.
func (r *Resolver) Resolve(schema, table string) (*TableMeta, error) {
	key := schema + "." + table
	tm, ok := r.tables[key]
	if !ok {
		// A validation-excluded table (#1051) is absent ON PURPOSE, and
		// re-snapshotting excludes it again — suggesting `bintrail snapshot`
		// here would send the operator down a remediation that can never
		// converge (#1199). Tell the truth: the table itself must change.
		if reason, excludedByValidation := r.excluded[key]; excludedByValidation {
			if IsExtensionTypeReason(reason) {
				// No statement makes such a column capturable, so the
				// primary-key advice below would be wrong (#3467).
				return nil, fmt.Errorf("table %s.%s is excluded from snapshot %d (%s): DBTrail does not capture a table with a column of a type a server extension defines, and re-snapshotting excludes it again; every other table is captured as usual",
					schema, table, r.snapshotID, reason)
			}
			return nil, fmt.Errorf("table %s.%s is excluded from snapshot %d (%s) — the table is not capturable as-is and re-snapshotting excludes it again; to capture it, add an explicit primary key and use InnoDB, then re-run `bintrail snapshot`; otherwise leave it out of --schemas/--tables",
				schema, table, r.snapshotID, reason)
		}
		if r.snapshotID == 0 {
			// Per-table-newest union resolvers (NewLatestPerTableResolver)
			// span many snapshot_ids; "snapshot 0" would misread as a real id.
			return nil, fmt.Errorf("table %s.%s not found in any schema snapshot; consider re-running `bintrail snapshot`",
				schema, table)
		}
		return nil, fmt.Errorf("table %s.%s not found in snapshot %d; consider re-running `bintrail snapshot`",
			schema, table, r.snapshotID)
	}
	return tm, nil
}

// ExclusionReason reports whether schema.table was deliberately excluded from
// this resolver's snapshot by validation (no explicit PK / non-InnoDB,
// TakeSnapshotExcludingInvalid #1051) and, if so, why. Consumers use it to
// tell a non-converging permanent skip apart from a stale snapshot (#1199):
// for an excluded table, re-running `bintrail snapshot` excludes it again.
func (r *Resolver) ExclusionReason(schema, table string) (string, bool) {
	reason, ok := r.excluded[schema+"."+table]
	return reason, ok
}

// MapRow maps a binlog row ([]any in column ordinal order) to a named
// map using column metadata from the snapshot. The binlog provides values by
// position — MapRow attaches the correct column names.
//
// Returns an error if the row length does not match the snapshot column count.
func (r *Resolver) MapRow(schema, table string, row []any) (map[string]any, error) {
	tm, err := r.Resolve(schema, table)
	if err != nil {
		return nil, err
	}
	if len(row) != len(tm.Columns) {
		return nil, fmt.Errorf(
			"column count mismatch for %s.%s: binlog has %d columns, snapshot has %d — consider re-running `bintrail snapshot`",
			schema, table, len(row), len(tm.Columns))
	}
	named := make(map[string]any, len(row))
	for i, col := range tm.Columns {
		if col.NotRecorded {
			continue
		}
		v, err := coerceTextEncoding(coerceUnsigned(row[i], col), col)
		if err != nil {
			return nil, fmt.Errorf("%s.%s.%s: %w", schema, table, col.Name, err)
		}
		named[col.Name] = v
	}
	return named, nil
}

// coerceTextEncoding closes the byte-corruption gap left by go-mysql's
// no-transcoding delivery of BINARY/VARBINARY/CHAR/VARCHAR (#756): go-mysql
// hands back the column's exact source bytes as a Go string, with no charset
// applied. marshalRow then JSON-marshals that string, and encoding/json
// silently replaces every invalid-UTF-8 byte with U+FFFD instead of
// erroring — silent, at-rest data loss. Two distinct fixes, by DataType:
//
//   - BINARY/VARBINARY: reinterpreted as []byte, which routes the value
//     through marshalRow's existing []byte-to-base64 path — the same one
//     BLOB/TEXT already use (base64StoredKind in the recover/reconstruct/shim
//     decode paths is updated alongside this to recognize the two new
//     DataTypes). Byte-perfect regardless of content, since a BINARY/
//     VARBINARY value (an MD5 digest, a binary UUID...) has no text
//     semantics to preserve.
//   - CHAR/VARCHAR: passed through unchanged when already valid UTF-8 — the
//     overwhelming common case (utf8/utf8mb4/ascii columns, and any other
//     charset whose actual bytes happen to be 7-bit ASCII). An invalid-UTF-8
//     value is transcoded from latin1 when the snapshot recorded that
//     charset — MySQL's "latin1" is actually cp1252/Windows-1252, not the
//     ISO-8859-1 the name suggests (documented in the MySQL reference manual's
//     West European character set chapter) — or rejected with an error for
//     any other/unknown charset (including a
//     pre-#756 snapshot, which never captured CharacterSet): MapRow fails the
//     row rather than let json.Marshal corrupt it. Callers (parser.go's
//     emitInserts/emitUpdates/emitDeletes) already warn-and-skip on a MapRow
//     error, the same handling as a column-count mismatch, so this turns
//     silent corruption into a loud, actionable warning instead.
//
// TEXT/BLOB/JSON/GEOMETRY arrive from go-mysql as []byte, never as a string.
// A latin1 TEXT is decoded to UTF-8 and kept []byte (#2634); the others pass
// through unchanged.
//
// MariaDB's UUID/INET4/INET6 take the BINARY route plus a width pad (see
// padFixedBinary), and VECTOR takes the BINARY route when it arrives as a
// string (MySQL 9's VECTOR already arrives as []byte, so this is a no-op there).
//
// A latin1 CHAR/VARCHAR is decoded always, not only when its bytes are not
// UTF-8 (#2634): the character set is known, so latin1 bytes that also read
// as UTF-8 (C3 A9, "Ã©" on MySQL) decode as MySQL reads them.
//
// Charset support beyond latin1 is deliberately out of scope too: the issue
// this closes only reports latin1, and its accepted "at minimum" fallback is
// exactly the fail-loud default branch below — not silent corruption, and
// not a guess at an unverified charset.
func coerceTextEncoding(v any, col ColumnMeta) (any, error) {
	switch dt := strings.ToLower(col.DataType); dt {
	case "binary", "varbinary", "vector":
		if s, ok := v.(string); ok {
			return []byte(s), nil
		}
		return v, nil
	case "uuid", "inet4", "inet6":
		return padFixedBinary(v, mariaDBFixedWidth[dt]), nil
	case "tinytext", "text", "mediumtext", "longtext":
		// A latin1 TEXT arrives as its stored bytes (#2634). Decoded to UTF-8
		// like CHAR/VARCHAR above, but always: the character set is known
		// here, and every byte has a latin1 character (latin1.Decode is
		// total, matching MySQL's own conversion). Kept []byte, so it is
		// stored base64 as every TEXT value is and its readers do not change.
		if b, ok := v.([]byte); ok && latin1.IsLatin1(col.CharacterSet) {
			return []byte(latin1.Decode(string(b))), nil
		}
		return v, nil
	case "char", "varchar":
		s, ok := v.(string)
		if ok && latin1.IsLatin1(col.CharacterSet) {
			// Always decoded, whatever the bytes (#2634): go-mysql hands back
			// the stored latin1 bytes, and a full read decodes them the same
			// way. Decoding only invalid UTF-8 left latin1 bytes C3 A9 ("Ã©"
			// on MySQL) as "é" here and "Ã©" in the snapshot, so the same
			// row had two keys and two values. latin1.Decode is total and
			// matches MySQL for the five bytes Windows-1252 leaves empty,
			// which the older decoder refused (the row was skipped).
			return latin1.Decode(s), nil
		}
		if !ok || utf8.ValidString(s) {
			return v, nil
		}
		switch strings.ToLower(col.CharacterSet) {
		case "":
			return nil, fmt.Errorf(
				"value is not valid UTF-8 and the schema snapshot has no captured character set for this column (pre-#756 snapshot) — re-run `bintrail snapshot` to enable safe decoding")
		default:
			return nil, fmt.Errorf(
				"value is not valid UTF-8 under charset %q, which bintrail cannot yet safely transcode (only latin1 is supported today) — indexing it as-is would silently corrupt it",
				col.CharacterSet)
		}
	default:
		return v, nil
	}
}

// mariaDBFixedWidth is the storage width in bytes of MariaDB's fixed binary
// types (UUID 10.7+, INET4 10.10+, INET6 10.5+).
var mariaDBFixedWidth = map[string]int{"uuid": 16, "inet4": 4, "inet6": 16}

// padFixedBinary turns a MariaDB UUID/INET4/INET6 value into []byte of the
// type's full width. go-mysql delivers these as a raw Go string (the binlog
// types them as a binary STRING), so they need the same []byte treatment as
// BINARY (#756). And MariaDB's row image trims their trailing zero bytes, the
// way it does for BINARY(n): INET4 10.0.0.0 arrives as the single byte 0x0a and
// the nil UUID as an empty string. BINARY(n) pads a short value back on write,
// but a UUID/INET column rejects it (ER 1292), so the zeros are restored here.
// The bytes are in text order for UUID (verified against MariaDB 11.4 binlogs),
// which is also the order an X'..' literal assigned to a UUID column is read in.
// A value longer than the width cannot come from a row image; it is returned
// unchanged rather than truncated.
func padFixedBinary(v any, width int) any {
	var b []byte
	switch val := v.(type) {
	case string:
		b = []byte(val)
	case []byte:
		b = val
	default:
		return v
	}
	if len(b) >= width {
		return b
	}
	padded := make([]byte, width)
	copy(padded, b)
	return padded
}

// coerceUnsigned reinterprets an integer value decoded by go-mysql into the
// correct unsigned value. go-mysql always decodes INT-family columns as SIGNED
// (int8/int16/int32/int64) — it parses the TABLE_MAP SIGNEDNESS bitmap but never
// applies it (UnsignedMap is used only in its Dump output). So a column declared
// UNSIGNED whose value has the high bit set comes back negative (e.g.
// BIGINT UNSIGNED 18446744073709551615 → int64(-1)). Left uncorrected, the wrong
// value lands in the index and, for unsigned PKs, corrupts pk_values/pk_hash.
//
// Signedness is taken from the snapshot's ColumnType ("... unsigned"), NOT the
// TABLE_MAP SIGNEDNESS bitmap: coerceUnsigned runs inside MapRow, which works
// only off the resolver's snapshot and never sees the live TableMapEvent, so the
// bitmap is not reachable at this layer (and go-mysql would not apply it anyway —
// see above). ColumnType is always loaded by the resolver, independent of the
// source's binlog_row_metadata setting. Width is taken from DataType so the
// reinterpretation masks to the column's real size — MEDIUMINT is 3 bytes but
// go-mysql returns it as int32, so it must be masked to 24 bits (else
// MEDIUMINT UNSIGNED -1 would become 2^32-1 instead of 2^24-1).
//
// No-op when the column is not unsigned, when ColumnType is empty (pre-#212
// snapshots can't express signedness — NewResolver warns once in that case), or
// when the value is not a signed integer (NULL, string, and DECIMAL/FLOAT/DOUBLE
// UNSIGNED — which go-mysql returns as string/float — are returned unchanged).
// BIT and SET are also reinterpreted here: go-mysql decodes both as a signed
// int64, so a BIT(64) — or a 64-member SET with member 64 active — comes back
// negative; both are mapped to uint64 (#497, #846).
func coerceUnsigned(v any, col ColumnMeta) any {
	// BIT is an unsigned bit string and SET an unsigned member bitmask. go-mysql
	// decodes both as int64 (littleDecodeBit), so BIT(64) — or a SET of exactly
	// 64 members with member 64 active — comes back negative; reinterpret as
	// uint64 — identity for smaller widths (the value is non-negative as int64,
	// so uint64() preserves it). Neither ColumnType contains "unsigned"
	// ("bit(N)" / "set('a',…)"), so handle them before the unsigned gate below.
	// BIT was fixed in #497; SET is the same class (#846).
	switch strings.ToLower(col.DataType) {
	case "bit", "set":
		if i, ok := v.(int64); ok {
			return uint64(i)
		}
		// A NULL arrives as nil and passes through here. Otherwise go-mysql
		// always decodes BIT/SET as int64, so a non-nil non-int64 value can't
		// occur today; if a future go-mysql/MariaDB path delivered []byte/string,
		// leave it uninterpreted rather than mis-coerce — the original value.
		return v
	}
	if !strings.Contains(strings.ToLower(col.ColumnType), "unsigned") {
		return v
	}
	var signed int64
	switch x := v.(type) {
	case int8:
		signed = int64(x)
	case int16:
		signed = int64(x)
	case int32:
		signed = int64(x)
	case int64:
		signed = x
	default:
		return v // not a signed integer (NULL/string/decimal/...) — leave as-is
	}
	switch strings.ToLower(col.DataType) {
	case "tinyint":
		return uint8(signed)
	case "smallint":
		return uint16(signed)
	case "mediumint":
		return uint32(signed) & 0xFFFFFF
	case "int":
		return uint32(signed)
	case "bigint":
		return uint64(signed)
	default:
		return v
	}
}

// ─── PostgreSQL schema oracle (#533) ─────────────────────────────────────────

// PGRelationColumn is one column of a PostgreSQL relation's shape, decoded in-band
// from a pgoutput RelationMessage (no information_schema). Ordinal is the 1-based
// table-column position; IsPK marks a primary-key column; TypeOID/TypeMod are the
// pg_type OID and atttypmod, persisted now for the (deferred #533) type-faithful
// renderer even though slice-1 stores values as text and does not read them.
type PGRelationColumn struct {
	Name    string
	Ordinal int
	IsPK    bool
	TypeOID uint32
	TypeMod int32
	// IsIdentityAlways = GENERATED ALWAYS AS IDENTITY; IsGenerated = STORED generated
	// column. From a catalog lookup (the RelationMessage carries neither); they drive
	// #557 recovery (OVERRIDING SYSTEM VALUE + the per-operation skip-sets). The two are
	// mutually exclusive (a column is identity OR generated, never both).
	IsIdentityAlways bool
	IsGenerated      bool
}

// PGRelationSchema is a PostgreSQL relation's shape as seen on the logical-
// replication stream — the in-band, source-neutral payload an event.EventRelation
// carries from the pgcapture decoder to the consumer, which persists it via
// WritePGSnapshot. Columns are in table-ordinal order (so a primary key declared
// out of column order still yields ordinal-order pk_values matching the resolver —
// the pgcapture decoder reorders its catalog-key-order PK to match).
//
// It lives here, not in internal/event, because event imports metadata (so the
// reverse would be an import cycle) and because WritePGSnapshot — its only
// consumer — belongs next to TakeSnapshot.
type PGRelationSchema struct {
	// OID is the relation's pg_class OID (the RelationMessage's RelationID),
	// which survives a rename (#2441). 0 = unknown, stored as NULL.
	OID     uint32
	Schema  string
	Table   string
	Columns []PGRelationColumn // table-ordinal order
	// SeenLSN/SeenAt: the commit of the transaction the shape was described
	// in (#2441). 0/zero = unknown, stored as NULL.
	SeenLSN uint64
	SeenAt  time.Time
}

// WritePGSnapshot persists one PostgreSQL relation's shape as a schema_snapshots
// snapshot and returns the allocated snapshot_id. It is the PostgreSQL,
// stream-time sibling of TakeSnapshot: where TakeSnapshot reads MySQL
// information_schema for a whole schema, WritePGSnapshot takes one relation's
// in-band shape (decoded from a pgoutput RelationMessage) so the offline recover
// path can build a PK-scoped WHERE without a live PostgreSQL connection — closing
// the remainder of #531 (PK-aware recovery on the PG path).
//
// Each call writes ONE table under a fresh snapshot_id (MAX+1), unlike MySQL where
// one snapshot covers a whole schema: PostgreSQL relations arrive one
// RelationMessage at a time, interleaved with rows, so each is its own snapshot and
// each PG row is stamped (by the consumer) with its table's snapshot_id.
// Consequence to respect in later slices: NewResolver(db, 0) (latest) yields a
// SINGLE table for a PG index, not a whole-schema view — recovery is unaffected (it
// loads each row's own snapshot_id), but a whole-schema consumer (console Tables(),
// shim SHOW TABLES) must not assume MAX(snapshot_id) is the full schema; use
// NewLatestPerTableResolver instead (#603 — the shim does).
//
// PG columns leave the MySQL-only fields empty/NULL: data_type and is_nullable are
// the empty string (both NOT NULL columns, so empty string not NULL), column_type and
// column_default NULL, is_generated 0. The PostgreSQL type identity rides the nullable
// pg_type_oid/pg_type_mod columns for the deferred type-faithful renderer.
// Every write here is a bounded autocommit statement carrying the caller's ctx
// (indexer.WriteTimeout) — ensureSnapshotIDSeqTable's checks, allocateSnapshotID's
// counter INSERT, and the single multi-row schema INSERT — so a mid-statement
// stall on the index link is cut at that deadline rather than freezing the PG
// stream loop on kernel TCP retransmission (~13-16 min) (#959). No explicit
// transaction is used, deliberately: the counter INSERT is concurrency-safe on
// its own (AUTO_INCREMENT, and its value is never reclaimed on failure anyway)
// and the schema rows are one atomic multi-row INSERT, so a tx bought no
// atomicity — only an unbounded tx.Commit() round-trip (database/sql has no
// CommitContext; BeginTx's ctx watcher is per-statement, not per-commit) that
// reopened exactly this freeze window.
func WritePGSnapshot(ctx context.Context, db *sql.DB, rel *PGRelationSchema) (int, error) {
	if rel == nil || len(rel.Columns) == 0 {
		return 0, fmt.Errorf("metadata: WritePGSnapshot requires a relation with at least one column")
	}

	if err := ensureSnapshotIDSeqTable(ctx, db); err != nil {
		return 0, err
	}

	// Allocate the next snapshot_id from the dedicated AUTO_INCREMENT counter
	// (MySQL and PG snapshots coexist in one table with distinct ids; see
	// DDLSnapshotIDSeq for why this beats a MAX(snapshot_id)+1 FOR UPDATE read,
	// #844). Autocommit is safe: LastInsertId comes from this INSERT's own OK
	// packet, with no dependency on a follow-up read hitting the same connection.
	nextID, err := allocateSnapshotID(ctx, db)
	if err != nil {
		return 0, fmt.Errorf("metadata: WritePGSnapshot allocate snapshot_id: %w", err)
	}

	snapshotTime := time.Now().UTC()
	valClause := strings.TrimRight(strings.Repeat("(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?),", len(rel.Columns)), ",")
	insertSQL := "INSERT INTO schema_snapshots " +
		"(snapshot_id, snapshot_time, schema_name, table_name, column_name, " +
		"ordinal_position, column_key, data_type, column_type, is_nullable, column_default, is_generated, " +
		"pg_type_oid, pg_type_mod, is_identity_always, pg_relation_oid, pg_seen_lsn, pg_seen_at) VALUES " + valClause

	var relOID any // NULL when unknown, never a fake 0
	if rel.OID != 0 {
		relOID = rel.OID
	}
	var seenLSN, seenAt any
	if rel.SeenLSN != 0 {
		seenLSN = rel.SeenLSN
	}
	if rel.SeenLSN != 0 && !rel.SeenAt.IsZero() {
		seenAt = rel.SeenAt.UTC()
	}
	args := make([]any, 0, len(rel.Columns)*18)
	for _, c := range rel.Columns {
		columnKey := ""
		if c.IsPK {
			columnKey = "PRI"
		}
		args = append(args,
			nextID, snapshotTime, rel.Schema, rel.Table, c.Name,
			c.Ordinal, columnKey, "", nil, "", nil, c.IsGenerated,
			c.TypeOID, c.TypeMod, c.IsIdentityAlways, relOID, seenLSN, seenAt,
		)
	}
	if _, err = db.ExecContext(ctx, insertSQL, args...); err != nil {
		return 0, fmt.Errorf("metadata: WritePGSnapshot insert %s.%s: %w", rel.Schema, rel.Table, err)
	}
	return nextID, nil
}

// ─── TakeSnapshot ────────────────────────────────────────────────────────────

// columnRow holds a single row from information_schema.COLUMNS as fetched by TakeSnapshot.
type columnRow struct {
	schemaName, tableName, columnName string
	ordinalPosition                   int
	columnKey, dataType, isNullable   string
	columnType                        string // full COLUMN_TYPE (e.g. "datetime(6)"); needed by full-table reconstruct for PK precision
	generationExpression              sql.NullString
	columnDefault                     sql.NullString
	// characterSet is CHARACTER_SET_NAME (#756): NULL for BINARY/VARBINARY/BLOB/
	// numeric columns, populated for CHAR/VARCHAR/TEXT. Only CHAR/VARCHAR consult
	// it (coerceTextEncoding) — it enables safe latin1-to-UTF8 transcoding of an
	// invalid-UTF-8 value instead of json.Marshal silently corrupting it to U+FFFD.
	characterSet sql.NullString
}

// fkRow holds a single foreign key column mapping as fetched from
// INFORMATION_SCHEMA.KEY_COLUMN_USAGE joined with REFERENTIAL_CONSTRAINTS.
type fkRow struct {
	constraintName       string
	schemaName           string
	tableName            string
	columnName           string
	ordinalPosition      int
	referencedSchemaName string
	referencedTableName  string
	referencedColumnName string
	deleteRule           string // ON DELETE rule (CASCADE/RESTRICT/SET NULL/NO ACTION)
	updateRule           string // ON UPDATE rule
}

// TakeSnapshot reads column metadata and foreign key constraints from
// information_schema on the source server and writes them atomically into
// schema_snapshots and fk_constraints in the index database.
//
// If schemas is empty, all non-system schemas are captured. The new snapshot_id
// is allocated inside the transaction from the dedicated snapshot_id_seq
// AUTO_INCREMENT counter table (see DDLSnapshotIDSeq), so concurrent snapshot
// writers (watch DDL hook, manual snapshot, console baseline trigger) can't
// merge their rows under one id (#844) — and, unlike an earlier
// MAX(snapshot_id)+1 FOR UPDATE design, can't deadlock each other either.
func TakeSnapshot(sourceDB, indexDB *sql.DB, schemas []string) (SnapshotStats, error) {
	stats, err := takeSnapshot(sourceDB, indexDB, schemas, snapshotStrict)
	if err == nil {
		recordSourceFKLoggingBestEffort(sourceDB, indexDB)
	}
	return stats, err
}

// addImplicitPeriodColumns appends synthetic columnRow entries for the HIDDEN
// system-versioning period columns of MariaDB tables versioned WITHOUT
// explicitly declared period columns (#1272) — `CREATE TABLE t (...) WITH
// SYSTEM VERSIONING`, the shortest spelling.
//
// Why this must exist: for the implicit form, information_schema.COLUMNS does
// not list row_start/row_end at all, but the binlog ROW image carries them —
// so a snapshot built from COLUMNS alone undercounts the table by two and the
// indexer's column-count-mismatch guard silently skips EVERY row event of the
// table (zero deltas indexed; a full-table reconstruct then returns
// baseline-only state with no refusal anywhere). Synthesizing the two columns
// makes the implicit form behave exactly like the explicit one: capture
// works, pk_values carries the extended key, and the #1266 generated-PK gates
// fire where they must.
//
// Every synthesized fact below is empirical, measured on MariaDB 11.4:
//
//   - Detection: information_schema.TABLES reports TABLE_TYPE = 'SYSTEM
//     VERSIONED' (MySQL never emits this value, so the whole function is a
//     no-op against a MySQL source).
//   - The hidden columns are named row_start/row_end — the TABLE_MAP optional
//     metadata (binlog_row_metadata=FULL) names them exactly that, so the
//     #700 drift guard agrees with the synthesized names; a user column named
//     row_start on an implicitly versioned table is impossible (MariaDB
//     refuses it with ER_DUP_FIELDNAME), so the names cannot collide.
//   - They are TIMESTAMP(6) NOT NULL, and they sit LAST in the row image —
//     ordinals max+1/max+2 — a position they keep even after ALTER TABLE ADD
//     COLUMN (the new visible column lands BEFORE them).
//   - KEY_COLUMN_USAGE shows the server extends the PRIMARY KEY with row_end
//     (never row_start), same as the explicit form (#1266).
//
// The synthetic rows carry GENERATION_EXPRESSION = "ROW START"/"ROW END" — the
// literal MariaDB stores for the explicit form — so the existing is_generated
// derivation at the insert (and everything downstream of it: recovery's
// generated-column skip, the #1266 gates) treats implicit and explicit period
// columns identically, with no new code path.
//
// An explicitly-versioned table (its period columns already present in
// COLUMNS with the ROW START/ROW END expressions, #863) is detected and left
// untouched. Runs after the #1051 exclusion filter on purpose: an excluded
// table has no rows in `columns`, is skipped as unseen, and must not re-enter
// the snapshot through synthesis. The versioned list comes from the SAME
// information_schema.TABLES scan validation runs (invalidTables) — versioned
// tables no longer bypass the InnoDB/no-PK checks, and detection costs no
// extra source round trip.
func addImplicitPeriodColumns(columns []columnRow, versioned []tableRef) []columnRow {
	if len(versioned) == 0 {
		return columns
	}
	type periodScan struct {
		seen     bool
		explicit bool
		hasPK    bool
		maxOrd   int
	}
	scans := make(map[string]*periodScan, len(versioned))
	for _, ref := range versioned {
		scans[ref.schema+"."+ref.table] = &periodScan{}
	}
	for _, c := range columns {
		s, ok := scans[c.schemaName+"."+c.tableName]
		if !ok {
			continue
		}
		s.seen = true
		if c.columnKey == "PRI" {
			s.hasPK = true
		}
		if c.generationExpression.Valid {
			switch strings.ToUpper(strings.TrimSpace(c.generationExpression.String)) {
			case "ROW START", "ROW END":
				s.explicit = true
			}
		}
		if c.ordinalPosition > s.maxOrd {
			s.maxOrd = c.ordinalPosition
		}
	}
	// Slice order = the detection query's ORDER BY: deterministic snapshot
	// content across runs without a re-sort.
	for _, ref := range versioned {
		s := scans[ref.schema+"."+ref.table]
		if !s.seen || s.explicit {
			continue
		}
		rowEndKey := ""
		if s.hasPK {
			// MariaDB only EXTENDS an existing PK with row_end; a PK-less
			// versioned table gets no key at all. Validation refuses (strict)
			// or excludes (#1051) PK-less tables before this runs, so a
			// !hasPK table should never reach here — but stamping "PRI"
			// unconditionally would FABRICATE a one-column generated PK whose
			// sentinel row_end ('2038-01-19 03:14:07.999999' on every live
			// row) collapses the whole table onto one pk_values, making a
			// reversal's WHERE match every live row. Belt, not the gate.
			rowEndKey = "PRI"
		}
		columns = append(columns,
			columnRow{
				schemaName: ref.schema, tableName: ref.table, columnName: implicitRowStartName,
				ordinalPosition: s.maxOrd + 1, dataType: implicitPeriodDataType,
				columnType: implicitPeriodColumnType, isNullable: "NO",
				generationExpression: sql.NullString{Valid: true, String: "ROW START"},
			},
			columnRow{
				schemaName: ref.schema, tableName: ref.table, columnName: implicitRowEndName,
				ordinalPosition: s.maxOrd + 2, columnKey: rowEndKey, dataType: implicitPeriodDataType,
				columnType: implicitPeriodColumnType, isNullable: "NO",
				generationExpression: sql.NullString{Valid: true, String: "ROW END"},
			},
		)
		slog.Info("snapshot: synthesized hidden period columns for implicitly system-versioned table",
			"table", ref.schema+"."+ref.table, "columns", implicitRowStartName+","+implicitRowEndName)
	}
	return columns
}

// tableRef names one source table. The pair is joined for map keys but never
// split back: a schema name may itself contain a dot, so a joined string
// cannot be decomposed unambiguously — the authoritative halves stay here.
type tableRef struct{ schema, table string }

// The shape of MariaDB's hidden implicit period columns, shared by the two
// synthesis surfaces (takeSnapshot's addImplicitPeriodColumns and the agent's
// AddImplicitPeriodColumns) so they cannot drift. Empirical, 11.4: the
// TABLE_MAP FULL metadata names them exactly row_start/row_end, TIMESTAMP(6)
// NOT NULL, always last in the row image.
const (
	implicitRowStartName     = "row_start"
	implicitRowEndName       = "row_end"
	implicitPeriodDataType   = "timestamp"
	implicitPeriodColumnType = "timestamp(6)"
)

// AddImplicitPeriodColumns is the capture-surface sibling of takeSnapshot's
// synthesis (#1272), for callers that build an in-memory resolver straight
// from information_schema.COLUMNS instead of a snapshot — the agent BYOS path.
// Without it, an implicitly system-versioned MariaDB table's resolver holds N
// columns while the row image carries N+2, and the parser's
// column-count-mismatch guard silently skips every event of the table.
//
// It appends the two hidden period columns to each implicitly-versioned table
// present in tables, extending PKColumns with row_end ONLY when the table has
// an existing PK (MariaDB extends, never creates — see the belt note in
// addImplicitPeriodColumns). Explicitly-versioned tables are detected via
// GENERATION_EXPRESSION and left untouched. One to two source round trips,
// at startup only: on MySQL the first (TABLE_TYPE probe) returns empty and
// the second (GENERATION_EXPRESSION probe) never runs. Note the agent's
// EXTRA-based IsGenerated derivation already marks EXPLICIT period columns
// (MariaDB reports EXTRA "STORED GENERATED" for them — same 11.4 run as the
// facts above), so both spellings reach the #1266 gates on this surface too.
func AddImplicitPeriodColumns(sourceDB *sql.DB, schemas []string, tables map[string]*TableMeta) error {
	versioned, err := implicitlyVersionedTables(sourceDB, schemas)
	if err != nil {
		return err
	}
	if len(versioned) == 0 {
		return nil
	}
	explicit, err := explicitPeriodTables(sourceDB, schemas)
	if err != nil {
		return err
	}
	for _, ref := range versioned {
		key := ref.schema + "." + ref.table
		if explicit[key] {
			continue
		}
		tm, ok := tables[key]
		if !ok || len(tm.Columns) == 0 {
			continue
		}
		maxOrd := 0
		for _, c := range tm.Columns {
			if c.OrdinalPosition > maxOrd {
				maxOrd = c.OrdinalPosition
			}
		}
		hasPK := len(tm.PKColumns) > 0
		tm.Columns = append(tm.Columns,
			ColumnMeta{Name: implicitRowStartName, OrdinalPosition: maxOrd + 1,
				DataType: implicitPeriodDataType, ColumnType: implicitPeriodColumnType, IsGenerated: true},
			ColumnMeta{Name: implicitRowEndName, OrdinalPosition: maxOrd + 2, IsPK: hasPK,
				DataType: implicitPeriodDataType, ColumnType: implicitPeriodColumnType, IsGenerated: true},
		)
		if hasPK {
			tm.PKColumns = append(tm.PKColumns, implicitRowEndName)
		}
		slog.Info("resolver: synthesized hidden period columns for implicitly system-versioned table",
			"table", key, "columns", implicitRowStartName+","+implicitRowEndName)
	}
	return nil
}

// implicitlyVersionedTables lists the in-scope tables MariaDB reports as
// TABLE_TYPE 'SYSTEM VERSIONED' (MySQL never emits this value). Used by the
// agent path; takeSnapshot gets the same list from invalidTables' scan.
func implicitlyVersionedTables(sourceDB *sql.DB, schemas []string) ([]tableRef, error) {
	var (
		q    string
		args []any
	)
	if len(schemas) == 0 {
		q = `SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES
			WHERE TABLE_TYPE = 'SYSTEM VERSIONED'
			  AND TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')
			ORDER BY TABLE_SCHEMA, TABLE_NAME`
	} else {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		q = fmt.Sprintf(`SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES
			WHERE TABLE_TYPE = 'SYSTEM VERSIONED' AND TABLE_SCHEMA IN (%s)
			ORDER BY TABLE_SCHEMA, TABLE_NAME`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	}
	rows, err := sourceDB.Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query information_schema.TABLES for system-versioned tables: %w", err)
	}
	defer rows.Close()
	var out []tableRef
	for rows.Next() {
		var r tableRef
		if err := rows.Scan(&r.schema, &r.table); err != nil {
			return nil, fmt.Errorf("failed to scan system-versioned table row: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate system-versioned tables: %w", err)
	}
	return out, nil
}

// explicitPeriodTables lists the tables whose period columns are EXPLICITLY
// declared — they appear in information_schema.COLUMNS with the literal
// GENERATION_EXPRESSION 'ROW START'/'ROW END' (#863) — so the agent-path
// synthesis leaves them alone. Empty on MySQL (no such expressions).
func explicitPeriodTables(sourceDB *sql.DB, schemas []string) (map[string]bool, error) {
	var (
		q    string
		args []any
	)
	if len(schemas) == 0 {
		q = `SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS
			WHERE GENERATION_EXPRESSION IN ('ROW START', 'ROW END')
			  AND TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')`
	} else {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		q = fmt.Sprintf(`SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS
			WHERE GENERATION_EXPRESSION IN ('ROW START', 'ROW END') AND TABLE_SCHEMA IN (%s)`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	}
	rows, err := sourceDB.Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query information_schema.COLUMNS for explicit period columns: %w", err)
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var s, t string
		if err := rows.Scan(&s, &t); err != nil {
			return nil, fmt.Errorf("failed to scan explicit period column row: %w", err)
		}
		out[s+"."+t] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate explicit period columns: %w", err)
	}
	return out, nil
}

// TakeSnapshotExcludingInvalid is the degraded-validation variant of
// TakeSnapshot used by the stream's DDL auto-snapshot hook (#1051), the
// file-mode DDL hook and the console's schema re-read. Where
// TakeSnapshot rejects the whole snapshot when ANY base table in scope is not
// InnoDB or lacks an explicit primary key, this variant EXCLUDES those tables
// from the snapshot (their fk_constraints rows are kept — see the comment at
// the FK insert below), records each exclusion in snapshot_exclusions under
// the same snapshot_id, and reports them in SnapshotStats.ExcludedTables so
// the caller can warn loudly. Rationale: the
// parser already skips those tables' row events, so they contribute no
// recoverable data — failing the hook snapshot over them turns any DDL into an
// indefinite stream crash-loop (the #760 fail-loud abort keeps the checkpoint
// on the DDL, the restart re-reads it, validation fails again, forever).
//
// Every OTHER failure — source unreachable, empty scope, index write error,
// even "all tables in scope are invalid" — still errors, preserving the #760
// fail-loud contract for real snapshot failures. The first snapshot and
// `bintrail snapshot` use TakeCaptureSnapshot, which degrades the same way
// (#3369).
func TakeSnapshotExcludingInvalid(sourceDB, indexDB *sql.DB, schemas []string) (SnapshotStats, error) {
	stats, err := takeSnapshot(sourceDB, indexDB, schemas, snapshotExclude)
	if err == nil {
		recordSourceFKLoggingBestEffort(sourceDB, indexDB)
	}
	return stats, err
}

// TakeCaptureSnapshot is the snapshot capture starts from (#3369): the first
// one EnsureResolver takes, and the one `bintrail snapshot` takes. It leaves
// out the tables TakeSnapshotExcludingInvalid leaves out, records them the
// same way, and keeps the rest. Before #3369 the first snapshot was the strict
// TakeSnapshot, so one table without a primary key (often a log table nobody
// reads) kept capture from starting for every other table, while the snapshot
// after any schema change already left that table out.
//
// It is stricter than TakeSnapshotExcludingInvalid in one place: it refuses
// when no BASE table is left to capture, even if views are. A view has
// columns in information_schema.COLUMNS and so would keep the snapshot
// non-empty, but nothing is ever captured from one: written, that snapshot
// would start a capture that captures nothing, with no error anywhere. The
// DDL hook keeps the older rule on purpose, since refusing there stops a
// capture that is already running.
func TakeCaptureSnapshot(sourceDB, indexDB *sql.DB, schemas []string) (SnapshotStats, error) {
	stats, err := takeSnapshot(sourceDB, indexDB, schemas, snapshotForCapture)
	if err == nil {
		recordSourceFKLoggingBestEffort(sourceDB, indexDB)
	}
	return stats, err
}

// snapshotMode is how takeSnapshot treats a table it cannot capture.
type snapshotMode int

const (
	// snapshotStrict refuses the whole snapshot (TakeSnapshot).
	snapshotStrict snapshotMode = iota
	// snapshotExclude leaves the table out and refuses only when no column at
	// all is left (TakeSnapshotExcludingInvalid, the DDL hook).
	snapshotExclude
	// snapshotForCapture leaves the table out and refuses when no base table
	// is left (TakeCaptureSnapshot, #3369).
	snapshotForCapture
)

// TablesWithoutPrimaryKey reports the tables the snapshot would refuse (strict)
// or exclude (degraded) for having no primary key, as "schema.table", sorted.
//
// Exported so `doctor` can warn about them BEFORE capture hits the refusal,
// and deliberately implemented by calling the snapshot's own classifier rather
// than asking information_schema a similar question. Two oracles for "has a
// primary key" is how a preflight comes to disagree with the pipeline it is
// predicting: bintrail's row identity is COLUMN_KEY == "PRI" (see ColumnMeta),
// which MySQL also sets on a UNIQUE NOT NULL index with no declared PRIMARY
// KEY, so a TABLE_CONSTRAINTS-shaped question warns about tables the product
// keys perfectly well. The table-type filter has the same hazard in the other
// direction (#1272, see invalidTables).
func TablesWithoutPrimaryKey(sourceDB *sql.DB, schemas []string) ([]string, error) {
	noPK, _, err := TablesTheSnapshotRefuses(sourceDB, schemas)
	return noPK, err
}

// TablesTheSnapshotRefuses reports both kinds of table the snapshot refuses
// (strict) or excludes (degraded), each as "schema.table", sorted: those with
// no primary key and those not on InnoDB. The same classifier call as
// TablesWithoutPrimaryKey, for `doctor` to grade the second kind too (#1766).
func TablesTheSnapshotRefuses(sourceDB *sql.DB, schemas []string) (noPK, nonInnoDB []string, err error) {
	columns, err := fetchColumnRows(sourceDB, schemas)
	if err != nil {
		return nil, nil, err
	}
	if len(columns) == 0 {
		// No columns visible is not "every table has a primary key". The
		// caller decides what to say; it must not be the reassuring answer.
		return nil, nil, ErrNoColumnsVisible
	}
	nonInnoDB, noPK, _, _, _, err = invalidTables(sourceDB, schemas, columns)
	if err != nil {
		return nil, nil, err
	}
	return noPK, nonInnoDB, nil
}

// refusalReasons is the reason the snapshot records for each refused table,
// keyed "schema.table": one entry per table, the two reasons joined for a
// table that is both not on InnoDB and without a key. The snapshot and
// RefusedTables both use it, so the setup check and the Overview card read
// the same reason for the same table and build the same fix from it.
func refusalReasons(nonInnoDB, noPK []string, ext map[string][]ExtensionColumn) map[string]string {
	reasonByKey := make(map[string]string, len(nonInnoDB)+len(noPK)+len(ext))
	add := func(key, reason string) {
		if r, ok := reasonByKey[key]; ok {
			reasonByKey[key] = r + ExclusionReasonSeparator + reason
		} else {
			reasonByKey[key] = reason
		}
	}
	for _, key := range nonInnoDB {
		add(key, ExclusionReasonNotInnoDB)
	}
	for _, key := range noPK {
		add(key, ExclusionReasonNoPrimaryKey)
	}
	// Last, so the reasons a statement can fix read first (#3467).
	extKeys := make([]string, 0, len(ext))
	for key := range ext {
		extKeys = append(extKeys, key)
	}
	slices.Sort(extKeys)
	for _, key := range extKeys {
		add(key, ExtensionTypeReason(ext[key]))
	}
	return reasonByKey
}

// RefusedTable is one table the snapshot refuses, described the way the
// snapshot would record it if it excluded the table: schema and table as
// separate names (a name may itself contain a dot, so "schema.table" cannot
// be split back apart), the recorded reason, and — for a table that needs a
// key — the free column name SuggestPKColumn picks from the table's OWN
// columns, the same name the Overview card's fix uses (#1802).
type RefusedTable struct {
	Schema, Table string
	Reason        string
	PKColumn      string
	// NotInnoDB and NoPrimaryKey are the two parts of Reason, as flags, so a
	// reader never has to parse the recorded text to know which applies.
	NotInnoDB, NoPrimaryKey bool
	// ExtensionColumns are the table's columns of a type a server extension
	// defines (#3467), all of them, in column order; the third part of
	// Reason, which names only the first.
	ExtensionColumns []ExtensionColumn
}

// RefusedTables is TablesTheSnapshotRefuses with each table described in
// full, sorted by schema.table as both of its lists are. Same classifier call, same column read: the setup check that
// uses it cannot drift from the snapshot it predicts.
func RefusedTables(sourceDB *sql.DB, schemas []string) ([]RefusedTable, error) {
	scope, err := SnapshotTables(sourceDB, schemas)
	return scope.Refused, err
}

// SnapshotScope is what a snapshot of one scope would do with its tables:
// leave out the Refused ones and capture Capturable base tables.
type SnapshotScope struct {
	Refused []RefusedTable
	// Capturable counts the base tables in scope that are not refused, views
	// not included. Zero with Refused non-empty is the scope the snapshot
	// capture starts from refuses whole (TakeCaptureSnapshot, #3369).
	Capturable int
}

// SnapshotTables is RefusedTables with the count of tables left to capture,
// from the same column read and the same classifier call, so a setup check
// can tell "these are left out" from "nothing is left" exactly as the
// snapshot will (#3369).
func SnapshotTables(sourceDB *sql.DB, schemas []string) (SnapshotScope, error) {
	columns, err := fetchColumnRows(sourceDB, schemas)
	if err != nil {
		return SnapshotScope{}, err
	}
	if len(columns) == 0 {
		return SnapshotScope{}, ErrNoColumnsVisible
	}
	nonInnoDB, noPK, _, baseTableCount, ext, err := invalidTables(sourceDB, schemas, columns)
	if err != nil {
		return SnapshotScope{}, err
	}
	type named struct {
		schema, table string
		cols          []string
	}
	byKey := make(map[string]*named)
	for _, c := range columns {
		key := c.schemaName + "." + c.tableName
		n := byKey[key]
		if n == nil {
			n = &named{schema: c.schemaName, table: c.tableName}
			byKey[key] = n
		}
		n.cols = append(n.cols, c.columnName)
	}
	reasons := refusalReasons(nonInnoDB, noPK, ext)
	needsKey := make(map[string]bool, len(noPK))
	for _, key := range noPK {
		needsKey[key] = true
	}
	wrongEngine := make(map[string]bool, len(nonInnoDB))
	for _, key := range nonInnoDB {
		wrongEngine[key] = true
	}
	keys := make([]string, 0, len(reasons))
	for key := range reasons {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	out := make([]RefusedTable, 0, len(keys))
	for _, key := range keys {
		n := byKey[key]
		if n == nil {
			continue
		}
		rt := RefusedTable{Schema: n.schema, Table: n.table, Reason: reasons[key],
			NotInnoDB: wrongEngine[key], NoPrimaryKey: needsKey[key], ExtensionColumns: ext[key]}
		if needsKey[key] {
			rt.PKColumn = SuggestPKColumn(n.cols)
		}
		out = append(out, rt)
	}
	return SnapshotScope{Refused: out, Capturable: max(baseTableCount-len(reasons), 0)}, nil
}

// ErrNoColumnsVisible marks a source whose information_schema.COLUMNS answered
// with nothing for the requested scope: an empty schema, a misspelled name, or
// an account that cannot see it. Every one of those means the question was not
// answered, which is different from a clean answer.
var ErrNoColumnsVisible = errors.New("no columns are visible for the requested schemas")

// fetchColumnRows reads the source's column metadata for the requested scope.
// Shared by takeSnapshot and TablesWithoutPrimaryKey so the set of tables the
// two reason about cannot drift apart.
func fetchColumnRows(sourceDB *sql.DB, schemas []string) ([]columnRow, error) {
	var (
		query string
		args  []any
	)

	if len(schemas) == 0 {
		query = `
			SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME,
			       ORDINAL_POSITION, COLUMN_KEY, DATA_TYPE, COLUMN_TYPE,
			       IS_NULLABLE, COLUMN_DEFAULT, GENERATION_EXPRESSION, CHARACTER_SET_NAME
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')
			ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`
	} else {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		query = fmt.Sprintf(`
			SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME,
			       ORDINAL_POSITION, COLUMN_KEY, DATA_TYPE, COLUMN_TYPE,
			       IS_NULLABLE, COLUMN_DEFAULT, GENERATION_EXPRESSION, CHARACTER_SET_NAME
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA IN (%s)
			ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	}

	srcRows, err := sourceDB.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query information_schema.COLUMNS: %w", err)
	}
	defer srcRows.Close()

	var columns []columnRow
	for srcRows.Next() {
		var c columnRow
		if err := srcRows.Scan(
			&c.schemaName, &c.tableName, &c.columnName,
			&c.ordinalPosition, &c.columnKey, &c.dataType, &c.columnType,
			&c.isNullable, &c.columnDefault, &c.generationExpression, &c.characterSet,
		); err != nil {
			return nil, fmt.Errorf("failed to scan column row: %w", err)
		}
		columns = append(columns, c)
	}
	if err := srcRows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate source columns: %w", err)
	}
	return columns, nil
}

func takeSnapshot(sourceDB, indexDB *sql.DB, schemas []string, mode snapshotMode) (SnapshotStats, error) {
	return takeSnapshotOnto(sourceDB, indexDB, schemas, mode, 0)
}

// takeSnapshotOnto is takeSnapshot, and with keep set the new snapshot also
// holds everything snapshot keep holds, copied as stored (#3780). schemas are
// then ones keep holds nothing of (snapshotMissesSchemas), and only they are
// read from the source: a capture that resumes from an older position still
// reads the changes of the schemas it had with their tables as they were. The
// rows copied keep their snapshot_time, so Resolver.SnapshotTimeOf tells when
// each table was read. A source with no column to show for schemas is
// ErrNoColumnsVisible, and nothing is written.
func takeSnapshotOnto(sourceDB, indexDB *sql.DB, schemas []string, mode snapshotMode, keep int) (SnapshotStats, error) {
	// ── 1. Query information_schema on the source server ─────────────────────
	var (
		query string
		args  []any
	)

	if len(schemas) == 0 {
		query = `
			SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME,
			       ORDINAL_POSITION, COLUMN_KEY, DATA_TYPE, COLUMN_TYPE,
			       IS_NULLABLE, COLUMN_DEFAULT, GENERATION_EXPRESSION, CHARACTER_SET_NAME
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')
			ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`
	} else {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		query = fmt.Sprintf(`
			SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME,
			       ORDINAL_POSITION, COLUMN_KEY, DATA_TYPE, COLUMN_TYPE,
			       IS_NULLABLE, COLUMN_DEFAULT, GENERATION_EXPRESSION, CHARACTER_SET_NAME
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA IN (%s)
			ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	}

	srcRows, err := sourceDB.Query(query, args...)
	if err != nil {
		return SnapshotStats{}, fmt.Errorf("failed to query information_schema.COLUMNS: %w", err)
	}
	defer srcRows.Close()

	var columns []columnRow
	seenTables := make(map[string]struct{})

	for srcRows.Next() {
		var c columnRow
		if err := srcRows.Scan(
			&c.schemaName, &c.tableName, &c.columnName,
			&c.ordinalPosition, &c.columnKey, &c.dataType, &c.columnType,
			&c.isNullable, &c.columnDefault, &c.generationExpression, &c.characterSet,
		); err != nil {
			return SnapshotStats{}, fmt.Errorf("failed to scan column row: %w", err)
		}
		columns = append(columns, c)
		seenTables[c.schemaName+"."+c.tableName] = struct{}{}
	}
	if err := srcRows.Err(); err != nil {
		return SnapshotStats{}, fmt.Errorf("failed to iterate source columns: %w", err)
	}
	srcRows.Close() // close early before the write transaction

	if len(columns) == 0 {
		if keep > 0 {
			return SnapshotStats{}, ErrNoColumnsVisible
		}
		return SnapshotStats{}, fmt.Errorf(
			"no columns found for the requested schemas — if the schema has no tables yet, " +
				"create at least one table first; otherwise check --schemas and source server permissions")
	}

	// ── 1b. Validate: all tables must be InnoDB with explicit PKs ────────────
	nonInnoDB, noPK, versionedTables, baseTableCount, extCols, err := invalidTables(sourceDB, schemas, columns)
	if err != nil {
		return SnapshotStats{}, err
	}
	var (
		excludedTables []string
		exclusions     []snapshotExclusion
	)
	if len(nonInnoDB) > 0 || len(noPK) > 0 || len(extCols) > 0 {
		if mode == snapshotStrict {
			return SnapshotStats{}, validationError(nonInnoDB, noPK, extCols)
		}
		// Degraded mode (#1051): drop the offending tables from the snapshot
		// instead of failing it. A table can be both non-InnoDB and PK-less —
		// one exclusion entry, combined reason.
		reasonByKey := refusalReasons(nonInnoDB, noPK, extCols)
		// The excluded tables' COLUMN NAMES, gathered while they go past:
		// this is the only moment anything sees them. They are not written to
		// the snapshot, so no later reader of the index can tell which names
		// a new primary-key column may take (#1802). Collected by index into
		// `exclusions` because the filter below writes into `columns`' own
		// backing array, so nothing may hold a columnRow past the loop.
		noPKKeys := make(map[string]bool, len(noPK))
		for _, key := range noPK {
			noPKKeys[key] = true
		}
		columnsByKey := make(map[string][]string, len(reasonByKey))
		kept := columns[:0]
		seenExcluded := make(map[string]bool, len(reasonByKey))
		for _, c := range columns {
			key := c.schemaName + "." + c.tableName
			if reason, drop := reasonByKey[key]; drop {
				delete(seenTables, key)
				if !seenExcluded[key] {
					seenExcluded[key] = true
					exclusions = append(exclusions, snapshotExclusion{
						schema: c.schemaName, table: c.tableName, reason: reason,
					})
				}
				if noPKKeys[key] {
					columnsByKey[key] = append(columnsByKey[key], c.columnName)
				}
				continue
			}
			kept = append(kept, c)
		}
		columns = kept
		for i, e := range exclusions {
			if key := e.schema + "." + e.table; noPKKeys[key] {
				// Only a table that needs a KEY needs a column name; one that
				// merely sits on the wrong engine keeps the key it has.
				exclusions[i].pkColumn = SuggestPKColumn(columnsByKey[key])
			}
		}
		if keep == 0 && (len(columns) == 0 || (mode == snapshotForCapture && baseTableCount <= len(reasonByKey))) {
			// Nothing capturable remains — an empty snapshot would silently
			// blind the resolver to every table, so this stays a hard error.
			// For capture, views left over do not count (TakeCaptureSnapshot).
			// On top of a snapshot that holds tables it is not empty: the
			// tables left out are recorded as such.
			return SnapshotStats{}, nothingToCaptureError(nonInnoDB, noPK, extCols)
		}
		sort.Slice(exclusions, func(i, j int) bool {
			return exclusions[i].schema+"."+exclusions[i].table < exclusions[j].schema+"."+exclusions[j].table
		})
		for _, e := range exclusions {
			excludedTables = append(excludedTables, e.schema+"."+e.table)
		}
	}
	var excluded []ExcludedTable
	for _, e := range exclusions {
		excluded = append(excluded, ExcludedTable{Schema: e.schema, Table: e.table, Reason: e.reason, PKColumn: e.pkColumn})
	}

	// ── 1b-bis. Synthesize the HIDDEN period columns of implicitly
	// system-versioned MariaDB tables (#1272). After the exclusion filter on
	// purpose: an excluded table has no kept columns, so the synthesis skips
	// it — it must not re-enter the snapshot. ────────────────────────────────
	columns = addImplicitPeriodColumns(columns, versionedTables)

	// ── 1c. Query FK constraints from the source server ─────────────────────
	fkRows, err := queryFKConstraints(sourceDB, schemas)
	if err != nil {
		return SnapshotStats{}, err
	}
	// Excluded tables' fk_constraints rows are deliberately KEPT (#1051
	// review): an excluded no-PK InnoDB child can carry a real ON DELETE/
	// UPDATE CASCADE edge, and dropping its rows would erase that edge from
	// fk_constraints — recover-cascade would then load no edge, synthesize
	// nothing, and report a clean Complete over a genuine cascade (and
	// `recover` would lose its cascade-parent hint). The exclusions are
	// instead recorded EXPLICITLY in snapshot_exclusions (written below in
	// the same transaction); the cascade FK loaders flag edges from that
	// record (CascadeFK.ChildExcludedFromSnapshot) and synthesis reports the
	// recovery as provably partial.

	// ── 2. Write snapshot atomically into the index database ─────────────────
	if err := ensureSnapshotIDSeqTable(context.Background(), indexDB); err != nil {
		return SnapshotStats{}, err
	}
	// DDL is an implicit commit in MySQL, so the lazy table creation must
	// happen BEFORE the write transaction opens.
	exclusionsHavePKColumn := false
	if len(exclusions) > 0 || keep > 0 {
		var exErr error
		if exclusionsHavePKColumn, exErr = ensureSnapshotExclusionsTable(context.Background(), indexDB); exErr != nil {
			return SnapshotStats{}, exErr
		}
	}
	// Same reason for fk_constraints (#1839): an index an older build created
	// keys schema names without case or accents. A missing table is a no-op.
	if len(fkRows) > 0 || keep > 0 {
		MigrateFKConstraintsNamesBestEffort(context.Background(), indexDB)
	}

	tx, err := indexDB.Begin()
	if err != nil {
		return SnapshotStats{}, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	// Allocate the next snapshot_id inside the transaction (#844): snapshot
	// writers are no longer serial — under the watch daemon the DDL hook
	// auto-snapshot, a manual `bintrail snapshot`, and the console baseline
	// trigger can run concurrently against the same index. Without
	// serialization two writers could read the same MAX and merge both row
	// sets under one snapshot_id; the resolver then sees every table with
	// doubled columns and skips ALL its events ("column count mismatch")
	// until the next snapshot.
	//
	// A first attempt serialized this with `SELECT MAX(snapshot_id)+1 ...
	// FOR UPDATE`, which blocks a second allocator until the first commits —
	// but that next-key lock reliably deadlocked (Error 1213) under 3+
	// concurrent writers, and neither caller retries on a transient
	// deadlock, so it crashed the ingestion daemon under exactly the
	// concurrency it was meant to handle. allocateSnapshotID instead draws
	// from a dedicated snapshot_id_seq AUTO_INCREMENT counter table: InnoDB's
	// AUTO_INCREMENT allocation is a lightweight, statement-duration lock,
	// not a row/gap lock held for the transaction's lifetime, so concurrent
	// allocators serialize without ever deadlocking (see DDLSnapshotIDSeq).
	nextID, err := allocateSnapshotID(context.Background(), tx)
	if err != nil {
		return SnapshotStats{}, fmt.Errorf("failed to allocate snapshot_id: %w", err)
	}

	snapshotTime := time.Now().UTC()

	if keep > 0 {
		if err = copySnapshot(tx, keep, nextID, exclusionsHavePKColumn); err != nil {
			return SnapshotStats{}, err
		}
	}

	// Batch in groups of 500 rows to stay within default max_allowed_packet.
	const batchSize = 500
	for i := 0; i < len(columns); i += batchSize {
		batch := columns[i:min(i+batchSize, len(columns))]

		valClause := strings.TrimRight(strings.Repeat("(?,?,?,?,?,?,?,?,?,?,?,?,?),", len(batch)), ",")
		insertSQL := "INSERT INTO schema_snapshots " +
			"(snapshot_id, snapshot_time, schema_name, table_name, column_name, " +
			"ordinal_position, column_key, data_type, column_type, character_set_name, is_nullable, column_default, is_generated) VALUES " +
			valClause

		insertArgs := make([]any, 0, len(batch)*13)
		for _, c := range batch {
			var def any
			if c.columnDefault.Valid {
				def = c.columnDefault.String
			}
			var charset any
			if c.characterSet.Valid {
				charset = c.characterSet.String
			}
			// Generated-ness is read from GENERATION_EXPRESSION, not EXTRA: EXTRA
			// also reports "DEFAULT_GENERATED" for an ordinary column with an
			// expression default (e.g. created_at TIMESTAMP DEFAULT
			// CURRENT_TIMESTAMP), so a substring match on "GENERATED" wrongly
			// flags those real, captured data columns as generated and drops
			// them from reverse INSERT/UPDATE SQL (#758). GENERATION_EXPRESSION
			// is non-empty only for true VIRTUAL/STORED generated columns
			// (empty in MySQL, NULL in MariaDB for everything else) — same
			// signal consistency.tableColumns uses.
			isGenerated := c.generationExpression.Valid && strings.TrimSpace(c.generationExpression.String) != ""
			insertArgs = append(insertArgs,
				nextID, snapshotTime, c.schemaName, c.tableName, c.columnName,
				c.ordinalPosition, c.columnKey, c.dataType, c.columnType, charset, c.isNullable, def, isGenerated,
			)
		}

		if _, err = tx.Exec(insertSQL, insertArgs...); err != nil {
			return SnapshotStats{}, fmt.Errorf("failed to insert snapshot batch: %w", err)
		}
	}

	// ── 2b. Insert FK constraint rows ───────────────────────────────────────
	// Check that the fk_constraints table exists before inserting. Existing
	// installations that upgrade without re-running `bintrail init` would
	// otherwise fail the entire snapshot (including column metadata) because
	// the transaction rolls back.
	var fkTableExists bool
	if err = tx.QueryRow(
		"SELECT COUNT(*) > 0 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'fk_constraints'",
	).Scan(&fkTableExists); err != nil {
		return SnapshotStats{}, fmt.Errorf("failed to check fk_constraints table: %w", err)
	}

	fkCount := 0
	if !fkTableExists {
		if len(fkRows) > 0 {
			slog.Warn("fk_constraints table does not exist; skipping FK capture (run 'bintrail init' to create it)")
		}
	} else {
		for i := 0; i < len(fkRows); i += batchSize {
			batch := fkRows[i:min(i+batchSize, len(fkRows))]

			valClause := strings.TrimRight(strings.Repeat("(?,?,?,?,?,?,?,?,?,?,?),", len(batch)), ",")
			insertSQL := "INSERT INTO fk_constraints " +
				"(snapshot_id, constraint_name, schema_name, table_name, column_name, " +
				"ordinal_position, referenced_schema_name, referenced_table_name, referenced_column_name, " +
				"delete_rule, update_rule) VALUES " +
				valClause

			insertArgs := make([]any, 0, len(batch)*11)
			for _, fk := range batch {
				insertArgs = append(insertArgs,
					nextID, fk.constraintName, fk.schemaName, fk.tableName, fk.columnName,
					fk.ordinalPosition, fk.referencedSchemaName, fk.referencedTableName, fk.referencedColumnName,
					fk.deleteRule, fk.updateRule,
				)
			}

			if _, err = tx.Exec(insertSQL, insertArgs...); err != nil {
				var me *mysql.MySQLError
				// Name the old collation only when it is really still there, so
				// an unrelated duplicate never sends the operator looking for a
				// conversion warning that was never printed.
				if unconverted, _ := fkConstraintsNamesNeedMigration(context.Background(), tx); errors.As(err, &me) && me.Number == 1062 && unconverted {
					return SnapshotStats{}, fmt.Errorf("failed to insert fk_constraints batch: fk_constraints still compares schema names without case or accents and could not be converted (#1839; see the earlier warning): %w", err)
				}
				return SnapshotStats{}, fmt.Errorf("failed to insert fk_constraints batch: %w", err)
			}
		}
		fkCount = len(fkRows)
	}

	// ── 2c. Record the exclusions (#1051) ───────────────────────────────────
	// Same transaction as the snapshot rows: a snapshot that excluded tables
	// must never commit without the record the cascade loaders flag from.
	for _, e := range exclusions {
		// pk_column is left out on an index whose table predates it and could
		// not be migrated (#1802): the exclusion itself must still land, since
		// it is what every consumer reads to tell a permanent skip from a
		// stale snapshot.
		if err = insertSnapshotExclusion(tx, nextID, e, exclusionsHavePKColumn); err != nil {
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == 1062 {
				return SnapshotStats{}, fmt.Errorf("failed to insert snapshot exclusion %s.%s: snapshot_exclusions still compares names without case or accents and could not be converted (#1815; see the earlier warning): %w", e.schema, e.table, err)
			}
			return SnapshotStats{}, fmt.Errorf("failed to insert snapshot exclusion: %w", err)
		}
	}

	if err = tx.Commit(); err != nil {
		return SnapshotStats{}, fmt.Errorf("failed to commit snapshot: %w", err)
	}

	return SnapshotStats{
		SnapshotID:     nextID,
		TableCount:     len(seenTables),
		ColumnCount:    len(columns),
		FKCount:        fkCount,
		ExcludedTables: excludedTables,
		Excluded:       excluded,
	}, nil
}

// queryFKConstraints reads foreign key constraint metadata from the source
// database by joining KEY_COLUMN_USAGE with REFERENTIAL_CONSTRAINTS. The result
// includes one row per FK column mapping. Returns nil (not an error) when the
// source has no foreign keys.
func queryFKConstraints(sourceDB *sql.DB, schemas []string) ([]fkRow, error) {
	var (
		query string
		args  []any
	)

	if len(schemas) == 0 {
		query = `
			SELECT kcu.CONSTRAINT_NAME, kcu.TABLE_SCHEMA, kcu.TABLE_NAME,
			       kcu.COLUMN_NAME, kcu.ORDINAL_POSITION,
			       kcu.REFERENCED_TABLE_SCHEMA, kcu.REFERENCED_TABLE_NAME,
			       kcu.REFERENCED_COLUMN_NAME, rc.DELETE_RULE, rc.UPDATE_RULE
			FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
			JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
			    ON rc.CONSTRAINT_SCHEMA = kcu.TABLE_SCHEMA
			    AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
			WHERE kcu.TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')
			    AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
			ORDER BY kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`
	} else {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		query = fmt.Sprintf(`
			SELECT kcu.CONSTRAINT_NAME, kcu.TABLE_SCHEMA, kcu.TABLE_NAME,
			       kcu.COLUMN_NAME, kcu.ORDINAL_POSITION,
			       kcu.REFERENCED_TABLE_SCHEMA, kcu.REFERENCED_TABLE_NAME,
			       kcu.REFERENCED_COLUMN_NAME, rc.DELETE_RULE, rc.UPDATE_RULE
			FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
			JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
			    ON rc.CONSTRAINT_SCHEMA = kcu.TABLE_SCHEMA
			    AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
			WHERE kcu.TABLE_SCHEMA IN (%s)
			    AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
			ORDER BY kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	}

	rows, err := sourceDB.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query FK constraints: %w", err)
	}
	defer rows.Close()

	var fks []fkRow
	for rows.Next() {
		var fk fkRow
		if err := rows.Scan(
			&fk.constraintName, &fk.schemaName, &fk.tableName,
			&fk.columnName, &fk.ordinalPosition,
			&fk.referencedSchemaName, &fk.referencedTableName, &fk.referencedColumnName,
			&fk.deleteRule, &fk.updateRule,
		); err != nil {
			return nil, fmt.Errorf("failed to scan FK row: %w", err)
		}
		fks = append(fks, fk)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate FK rows: %w", err)
	}

	return fks, nil
}

// invalidTables checks that all tables in scope use InnoDB and have an
// explicit primary key. Bintrail requires InnoDB for row-format binary log
// support and needs primary keys to build pk_values for each event.
// Returns the sorted "schema.table" names of every violation (a table can
// appear in both lists); both nil when all tables pass. The caller decides
// whether violations are fatal (TakeSnapshot) or degrade to exclusion
// (TakeSnapshotExcludingInvalid, #1051) — err is reserved for probe failures.
// The third return lists the system-versioned tables the scan saw (#1272),
// in the query's schema/table ORDER — NOT re-sorted like the violation
// lists; addImplicitPeriodColumns' determinism rides that ordering. The
// fourth counts the base tables in scope, views not included, so a caller
// can tell whether any table is left to capture once the violations are out
// (#3369).
func invalidTables(sourceDB *sql.DB, schemas []string, columns []columnRow) (nonInnoDBTables, noPKTables []string, versioned []tableRef, baseTableCount int, ext map[string][]ExtensionColumn, err error) {
	var (
		tabQuery string
		tabArgs  []any
	)
	// TABLE_TYPE IN (...) rather than = 'BASE TABLE' (#1272): MariaDB reports
	// system-versioned tables as 'SYSTEM VERSIONED', so the old filter let
	// them bypass BOTH the InnoDB check and the no-PK check entirely. That
	// bypass was inert while such tables were silently skipped by capture;
	// with the period-column synthesis it would be load-bearing — a PK-less
	// implicitly-versioned table must be refused/excluded here like any other
	// PK-less table, or the synthesis would be the only thing standing between
	// it and capture. The same scan doubles as the versioned-table detection
	// the synthesis consumes (no extra source round trip).
	if len(schemas) == 0 {
		tabQuery = `
			SELECT TABLE_SCHEMA, TABLE_NAME, ENGINE, TABLE_TYPE
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')
			  AND TABLE_TYPE IN ('BASE TABLE', 'SYSTEM VERSIONED')
			ORDER BY TABLE_SCHEMA, TABLE_NAME`
	} else {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		tabQuery = fmt.Sprintf(`
			SELECT TABLE_SCHEMA, TABLE_NAME, ENGINE, TABLE_TYPE
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA IN (%s)
			  AND TABLE_TYPE IN ('BASE TABLE', 'SYSTEM VERSIONED')
			ORDER BY TABLE_SCHEMA, TABLE_NAME`, placeholders)
		for _, s := range schemas {
			tabArgs = append(tabArgs, s)
		}
	}

	tabRows, err := sourceDB.Query(tabQuery, tabArgs...)
	if err != nil {
		return nil, nil, nil, 0, nil, fmt.Errorf("failed to query information_schema.TABLES: %w", err)
	}
	defer tabRows.Close()

	baseTables := make(map[string]struct{})
	var nonInnoDB []string

	for tabRows.Next() {
		var schemaName, tableName, tableType string
		var engine sql.NullString
		if err := tabRows.Scan(&schemaName, &tableName, &engine, &tableType); err != nil {
			return nil, nil, nil, 0, nil, fmt.Errorf("failed to scan table row: %w", err)
		}
		key := schemaName + "." + tableName
		baseTables[key] = struct{}{}
		if !engine.Valid || !strings.EqualFold(engine.String, "InnoDB") {
			nonInnoDB = append(nonInnoDB, key)
		}
		if strings.EqualFold(tableType, "SYSTEM VERSIONED") {
			versioned = append(versioned, tableRef{schema: schemaName, table: tableName})
		}
	}
	if err := tabRows.Err(); err != nil {
		return nil, nil, nil, 0, nil, fmt.Errorf("failed to iterate tables: %w", err)
	}

	// Build the set of tables that have at least one PK column.
	tablesWithPK := make(map[string]bool)
	for _, c := range columns {
		if c.columnKey == "PRI" {
			tablesWithPK[c.schemaName+"."+c.tableName] = true
		}
	}

	// Find base tables with no PK column.
	var noPK []string
	for key := range baseTables {
		if !tablesWithPK[key] {
			noPK = append(noPK, key)
		}
	}

	sort.Strings(nonInnoDB)
	sort.Strings(noPK)
	// Columns of an extension type (#3467), on base tables only: a view over
	// such a table reports the same DATA_TYPE and is never captured anyway.
	for key, cols := range extensionColumnsByTable(columns) {
		if _, base := baseTables[key]; base {
			if ext == nil {
				ext = make(map[string][]ExtensionColumn)
			}
			ext[key] = cols
		}
	}
	return nonInnoDB, noPK, versioned, len(baseTables), ext, nil
}

// validationError renders invalidTables' findings as the strict-mode snapshot
// error. Only called when at least one list is non-empty.
func validationError(nonInnoDB, noPK []string, ext map[string][]ExtensionColumn) error {
	var msgs []string
	if len(nonInnoDB) > 0 {
		msgs = append(msgs, fmt.Sprintf("tables not using InnoDB: %s", strings.Join(nonInnoDB, ", ")))
	}
	if len(noPK) > 0 {
		msgs = append(msgs, fmt.Sprintf("tables without a primary key: %s", strings.Join(noPK, ", ")))
	}
	if line := extensionTablesLine(ext); line != "" {
		msgs = append(msgs, line)
	}
	return fmt.Errorf(
		"snapshot validation failed — bintrail requires all tables to use InnoDB with an explicit primary key\n%s",
		strings.Join(msgs, "\n"),
	)
}

// nothingToCaptureError is the refusal when a snapshot that leaves tables
// out has no table left: there is nothing to capture, and an empty snapshot
// would start a capture that captures nothing.
func nothingToCaptureError(nonInnoDB, noPK []string, ext map[string][]ExtensionColumn) error {
	var msgs []string
	if len(nonInnoDB) > 0 {
		msgs = append(msgs, fmt.Sprintf("tables not using InnoDB: %s", strings.Join(nonInnoDB, ", ")))
	}
	if len(noPK) > 0 {
		msgs = append(msgs, fmt.Sprintf("tables without a primary key: %s", strings.Join(noPK, ", ")))
	}
	why := "bintrail captures InnoDB tables with a primary key, and every table in scope lacks one or the other"
	fix := "Give at least one of them a primary key on InnoDB (`bintrail doctor` prints the statement for each), or capture schemas that hold such a table"
	if line := extensionTablesLine(ext); line != "" {
		msgs = append(msgs, line)
		why = "bintrail captures InnoDB tables with a primary key and no column of a type a server extension defines, and no table in scope is one"
	}
	if len(nonInnoDB) == 0 && len(noPK) == 0 {
		// Only columns of extension types: no statement makes these capturable.
		fix = "Capture schemas that hold a table without such a column"
	}
	return fmt.Errorf(
		"no table in scope can be captured, refusing to write an empty snapshot: "+
			why+"\n%s\n"+fix,
		strings.Join(msgs, "\n"),
	)
}

// ─── Source pre-flight ──────────────────────────────────────────────────────

// ValidateBinlogFormat checks that the source server has binlog_format=ROW.
func ValidateBinlogFormat(db *sql.DB) error {
	return ValidateBinlogFormatContext(context.Background(), db)
}

// ValidateBinlogFormatContext is ValidateBinlogFormat with a caller-supplied
// context, so a stalled source cannot hang the probe indefinitely (#813).
func ValidateBinlogFormatContext(ctx context.Context, db *sql.DB) error {
	var varName, val string
	err := db.QueryRowContext(ctx, "SHOW VARIABLES LIKE 'binlog_format'").Scan(&varName, &val)
	if errors.Is(err, sql.ErrNoRows) {
		return &BinlogFormatError{msg: "binlog_format not found on source server"}
	}
	if err != nil {
		return fmt.Errorf("failed to query binlog_format: %w", err)
	}
	if !strings.EqualFold(val, "ROW") {
		return &BinlogFormatError{msg: fmt.Sprintf("source server has binlog_format=%q; bintrail requires ROW", val)}
	}
	return nil
}

// BinlogFormatError is the refusal to capture from a source whose
// binlog_format is not ROW (or is absent). It runs ahead of the row-image
// check at every call site (`stream`, `index --source-dsn`, `agent`) with no
// doctor in front, so it declares its own usage-telemetry class: a server
// setting, config_invalid. The message is unchanged from the untyped error.
type BinlogFormatError struct{ msg string }

func (e *BinlogFormatError) Error() string { return e.msg }

// TelemetryClass implements telemetry.Classed.
func (e *BinlogFormatError) TelemetryClass() string { return "config_invalid" }

// ValidateBinlogRowImage checks that the source server has binlog_row_image=FULL.
func ValidateBinlogRowImage(db *sql.DB) error {
	return ValidateBinlogRowImageContext(context.Background(), db)
}

// ValidateBinlogRowImageContext is ValidateBinlogRowImage with a caller-supplied
// context (#813).
func ValidateBinlogRowImageContext(ctx context.Context, db *sql.DB) error {
	var varName, val string
	err := db.QueryRowContext(ctx, "SHOW VARIABLES LIKE 'binlog_row_image'").Scan(&varName, &val)
	if errors.Is(err, sql.ErrNoRows) {
		return &RowImageError{msg: "binlog_row_image not found on source server; MySQL 5.6+ with binlog_row_image=FULL is required"}
	}
	if err != nil {
		return fmt.Errorf("failed to query binlog_row_image: %w", err)
	}
	if !strings.EqualFold(val, "FULL") {
		return &RowImageError{msg: fmt.Sprintf("source server has binlog_row_image=%q; bintrail requires FULL", val)}
	}
	return nil
}

// RowImageError is the refusal to capture from a source whose
// binlog_row_image is not FULL (or is absent). `stream`, `index --source-dsn`
// and `agent` hit it without the doctor in front, so it declares its own
// usage-telemetry class: a server setting, config_invalid. The message is
// unchanged from the untyped error.
type RowImageError struct{ msg string }

func (e *RowImageError) Error() string { return e.msg }

// TelemetryClass implements telemetry.Classed.
func (e *RowImageError) TelemetryClass() string { return "config_invalid" }

// DetectFlavor reports the source server flavor by inspecting VERSION():
// "mariadb" when the version string contains "MariaDB" (case-insensitive),
// otherwise "mysql" (which also covers Percona). On a query error it returns ""
// (unknown) rather than fabricating a flavor — detection is advisory (surfacing a
// --source-flavor mismatch), and callers must treat "" as "could not determine"
// instead of asserting a false mismatch. Returns bare strings to keep
// internal/metadata free of a go-mysql dependency.
func DetectFlavor(db *sql.DB) string {
	var version string
	if err := db.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		return ""
	}
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return "mariadb"
	}
	return "mysql"
}

// buildFKCascadeQuery returns the REFERENTIAL_CONSTRAINTS query (and its args)
// used to find cascading foreign keys — a DELETE_RULE or UPDATE_RULE of CASCADE
// or SET NULL, the four referential actions whose child-side effects InnoDB
// applies below the binlog and recover-cascade synthesizes (aligned with
// CascadeConstraintsInIndex, #1125). When schemas is non-empty the scan is
// scoped to exactly those schemas — the operator explicitly asked us to index
// them, so we police them as named. When schemas is empty we scan every schema
// except (a) MySQL's own system schemas and (b) bintrail's own index schemas.
//
// A bintrail index schema is recognised structurally — by the signature tables
// `bintrail init` creates (binlog_events, schema_snapshots and stream_state must
// all be present) — not by name. This is what lets the pre-flight skip
// bintrail's own `access_rules`→`profiles` ON DELETE CASCADE so an agent does
// not fatal-fail on its own (or another agent's) index DB sharing the source
// MySQL (#347), while still flagging a genuine user schema whatever it is named
// (#365). The signature tables are created before access_rules, so any schema
// carrying that cascade necessarily carries the signature too.
func buildFKCascadeQuery(schemas []string) (string, []any) {
	query := `SELECT CONSTRAINT_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, UNIQUE_CONSTRAINT_SCHEMA, REFERENCED_TABLE_NAME, DELETE_RULE, UPDATE_RULE
		FROM information_schema.REFERENTIAL_CONSTRAINTS
		WHERE (DELETE_RULE IN ('CASCADE', 'SET NULL') OR UPDATE_RULE IN ('CASCADE', 'SET NULL'))`

	var args []any
	if len(schemas) > 0 {
		placeholders := strings.Repeat("?,", len(schemas))
		query += " AND CONSTRAINT_SCHEMA IN (" + placeholders[:len(placeholders)-1] + ")"
		for _, s := range schemas {
			args = append(args, s)
		}
	} else {
		// Skip bintrail's own index schemas, identified by their signature tables
		// rather than by name: a schema counts as bintrail-internal only if it
		// holds ALL of binlog_events, schema_snapshots and stream_state (HAVING
		// = 3), so a user schema that merely shares one of those names is still
		// scanned.
		query += " AND CONSTRAINT_SCHEMA NOT IN ('mysql','information_schema','performance_schema','sys')" +
			" AND CONSTRAINT_SCHEMA NOT IN (" +
			"SELECT TABLE_SCHEMA FROM information_schema.TABLES" +
			" WHERE TABLE_TYPE = 'BASE TABLE'" +
			" AND TABLE_NAME IN ('binlog_events','schema_snapshots','stream_state')" +
			" GROUP BY TABLE_SCHEMA HAVING COUNT(DISTINCT TABLE_NAME) = 3)"
	}
	query += " ORDER BY CONSTRAINT_SCHEMA, TABLE_NAME, CONSTRAINT_NAME"
	return query, args
}

// ErrFKCascadesFound is matched by the error ValidateNoFKCascades returns when
// the source carries cascading foreign keys, as opposed to an operational
// failure (a dropped connection, a permissions error reading
// information_schema). Call sites use errors.Is to tell the two apart: a cascade
// finding is a warn-and-proceed signal, while a genuine query failure must
// still abort. Without this distinction a real fault would be silently
// downgraded to a warning and mislabeled as "cascades present".
var ErrFKCascadesFound = errors.New("foreign keys that cascade found on source")

// FKCascadeConstraint is one foreign key on the source whose ON DELETE or ON
// UPDATE rule is CASCADE or SET NULL: Schema.Table is the child that holds the
// key, ReferencedSchema.ReferencedTable the parent it points at (the same
// table for a self-reference).
type FKCascadeConstraint struct {
	Schema           string
	Table            string
	Name             string
	ReferencedSchema string
	ReferencedTable  string
	DeleteRule       string
	UpdateRule       string
}

// cascades reports whether a referential rule changes child rows.
func cascades(rule string) bool { return rule == "CASCADE" || rule == "SET NULL" }

// String names the constraint child → parent with the rules that cascade, and
// only those: "demo.orders → demo.customers, ON DELETE CASCADE".
func (c FKCascadeConstraint) String() string {
	var rules []string
	if cascades(c.DeleteRule) {
		rules = append(rules, "ON DELETE "+c.DeleteRule)
	}
	if cascades(c.UpdateRule) {
		rules = append(rules, "ON UPDATE "+c.UpdateRule)
	}
	return c.Schema + "." + c.Table + " → " + c.ReferencedSchema + "." + c.ReferencedTable +
		", " + strings.Join(rules, " and ")
}

// FKCascadeListLimit is how many constraints a one-line finding names before
// it counts the rest: a schema can carry dozens, and a wall of names reads as
// noise.
const FKCascadeListLimit = 5

// DescribeFKCascades names up to limit constraints, separated by "; ", and
// counts the rest as "and N more".
func DescribeFKCascades(found []FKCascadeConstraint, limit int) string {
	parts := make([]string, 0, min(len(found), limit)+1)
	for i, c := range found {
		if i == limit {
			parts = append(parts, fmt.Sprintf("and %d more", len(found)-limit))
			break
		}
		parts = append(parts, c.String())
	}
	return strings.Join(parts, "; ")
}

// FKCascadesError is the cascade finding ValidateNoFKCascades returns. It
// matches ErrFKCascadesFound and carries every constraint found.
type FKCascadesError struct{ Found []FKCascadeConstraint }

func (e *FKCascadesError) Error() string {
	return "foreign keys that cascade: " + DescribeFKCascades(e.Found, FKCascadeListLimit)
}

func (e *FKCascadesError) Unwrap() error { return ErrFKCascadesFound }

// FindFKCascades lists the foreign keys in the targeted schemas whose DELETE
// or UPDATE rule is CASCADE or SET NULL, ordered by child schema, child table
// and constraint name. When schemas is empty, all non-system,
// non-bintrail-internal schemas are checked (see buildFKCascadeQuery). An
// error is always an operational failure; no constraints is an empty list.
func FindFKCascades(db *sql.DB, schemas []string) ([]FKCascadeConstraint, error) {
	query, args := buildFKCascadeQuery(schemas)

	// The unscoped scan skips schemas that look like a bintrail index (those
	// holding all of bintrail's signature tables, see buildFKCascadeQuery), so
	// a clean result does not cover them.
	if len(schemas) == 0 {
		slog.Info("FK cascade pre-flight skips schemas that look like a bintrail index DB " +
			"(those containing binlog_events, schema_snapshots and stream_state); a clean result does not cover them")
	}

	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query FK cascades: %w", err)
	}
	defer rows.Close()

	var found []FKCascadeConstraint
	for rows.Next() {
		var c FKCascadeConstraint
		if err := rows.Scan(&c.Schema, &c.Table, &c.Name, &c.ReferencedSchema, &c.ReferencedTable,
			&c.DeleteRule, &c.UpdateRule); err != nil {
			return nil, fmt.Errorf("failed to scan FK cascade row: %w", err)
		}
		found = append(found, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate FK cascade rows: %w", err)
	}
	return found, nil
}

// ValidateNoFKCascades checks that none of the targeted schemas contain foreign
// keys with cascading (CASCADE / SET NULL) referential rules, on either the
// DELETE or the UPDATE action. The server changes the child rows of such a key
// itself, and MariaDB and MySQL before 9.6 do not write those changes to the
// binary log. A cascade finding is returned as an *FKCascadesError (matching
// ErrFKCascadesFound); any other returned error is an operational failure.
func ValidateNoFKCascades(db *sql.DB, schemas []string) error {
	found, err := FindFKCascades(db, schemas)
	if err != nil {
		return err
	}
	if len(found) == 0 {
		return nil
	}
	for _, c := range found {
		slog.Warn("FK cascade constraint found on source",
			"source_schema", c.Schema, "table", c.Table, "constraint", c.Name,
			"referenced_table", c.ReferencedSchema+"."+c.ReferencedTable,
			"delete_rule", c.DeleteRule, "update_rule", c.UpdateRule)
	}
	return &FKCascadesError{Found: found}
}

// FKCascadeEdge describes a CASCADE foreign-key edge recorded in the index's
// fk_constraints table (latest snapshot).
type FKCascadeEdge struct {
	Schema           string
	Table            string
	Column           string
	ReferencedSchema string // the parent's schema; differs from Schema on a cross-schema FK (#833)
	ReferencedTable  string
	DeleteRule       string
	UpdateRule       string
}

// CascadeConstraintsInIndex returns the CASCADE foreign-key edges recorded in
// the latest snapshot that captured FK rows (MAX(snapshot_id) in fk_constraints),
// optionally scoped to schemas. Unlike ValidateNoFKCascades (which queries the
// source's information_schema), this reads from the INDEX, so the source-less
// `recover` path can warn that cascade-deleted child rows are not reversible by
// plain recover. (If a newer snapshot recorded zero FKs, this can surface a
// cascade warning from an older snapshot — acceptable for a warn-only path.)
//
// Returns nil when fk_constraints is absent (index predates it) or carries no
// cascade rules — including pre-cascade-recovery snapshots whose delete_rule/
// update_rule columns are empty.
func CascadeConstraintsInIndex(indexDB *sql.DB, schemas []string) ([]FKCascadeEdge, error) {
	var exists bool
	if err := indexDB.QueryRow(
		"SELECT COUNT(*) > 0 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'fk_constraints'",
	).Scan(&exists); err != nil {
		return nil, fmt.Errorf("failed to check fk_constraints table: %w", err)
	}
	if !exists {
		return nil, nil
	}

	query := `SELECT schema_name, table_name, column_name, referenced_schema_name, referenced_table_name, delete_rule, update_rule
		FROM fk_constraints
		WHERE snapshot_id = (SELECT MAX(snapshot_id) FROM fk_constraints)
		  AND (delete_rule IN ('CASCADE', 'SET NULL') OR update_rule IN ('CASCADE', 'SET NULL'))`
	var args []any
	if len(schemas) > 0 {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		// Folded, not exact: the column is binary since #1839 and the
		// caller passes names as typed (fkSchemaNameFolded).
		query += " AND " + fkSchemaNameFolded + " IN (" + placeholders + ")"
		for _, s := range schemas {
			args = append(args, s)
		}
	}
	query += " ORDER BY schema_name, table_name, column_name"

	rows, err := indexDB.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query cascade FK constraints: %w", err)
	}
	defer rows.Close()

	var out []FKCascadeEdge
	for rows.Next() {
		var e FKCascadeEdge
		if err := rows.Scan(&e.Schema, &e.Table, &e.Column, &e.ReferencedSchema, &e.ReferencedTable, &e.DeleteRule, &e.UpdateRule); err != nil {
			return nil, fmt.Errorf("failed to scan cascade FK row: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// IsCascadeParentInIndex reports whether schema.table is the REFERENCED (parent)
// side of an ON DELETE CASCADE / SET NULL foreign key in the latest FK snapshot,
// INCLUDING children that live in a DIFFERENT schema (a cross-schema FK to
// schema.table is legal in MySQL, #833). It matches on referenced_schema_name +
// referenced_table_name, so it is not fooled by a same-named table in another
// schema, and it is not scoped to the parent's own schema the way the child-scoped
// CascadeConstraintsInIndex is. It is the ON DELETE half only — a convenience
// wrapper for callers that care about that single action; the console and CLI
// auto-routing consult CascadeParentRulesInIndex directly, which reports the
// ON UPDATE side too (#1002).
//
// Returns false (not an error) when fk_constraints is absent (index predates it).
func IsCascadeParentInIndex(indexDB *sql.DB, schema, table string) (bool, error) {
	onDelete, _, err := CascadeParentRulesInIndex(indexDB, schema, table)
	return onDelete, err
}

// CascadeParentRulesInIndex is IsCascadeParentInIndex split by referential
// ACTION: onDelete reports an ON DELETE CASCADE / SET NULL child, onUpdate an
// ON UPDATE CASCADE / SET NULL one. The two must stay separate at every
// detection site (#1002): a DELETE only cascades through delete_rule and a
// referenced-key UPDATE only through update_rule, so routing a DELETE recover
// into cascade synthesis on the strength of an ON UPDATE edge (or vice versa)
// would surface a misleading "0 victims" and, worse, teach the operator the
// signal is noise.
//
// Both flags include cross-schema children (matching on referenced_schema_name +
// referenced_table_name, #833). Returns false/false (not an error) when
// fk_constraints is absent (index predates it).
func CascadeParentRulesInIndex(indexDB *sql.DB, schema, table string) (onDelete, onUpdate bool, err error) {
	var exists bool
	if err := indexDB.QueryRow(
		"SELECT COUNT(*) > 0 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'fk_constraints'",
	).Scan(&exists); err != nil {
		return false, false, fmt.Errorf("failed to check fk_constraints table: %w", err)
	}
	if !exists {
		return false, false, nil
	}
	if err := indexDB.QueryRow(
		// COALESCE, not a bare SUM(...)>0: with no matching rows the aggregate is
		// NULL, which fails the bool Scan outright instead of reporting "not a
		// cascade parent".
		`SELECT
			COALESCE(SUM(delete_rule IN ('CASCADE', 'SET NULL')) > 0, 0),
			COALESCE(SUM(update_rule IN ('CASCADE', 'SET NULL')) > 0, 0)
		 FROM fk_constraints
			WHERE snapshot_id = (SELECT MAX(snapshot_id) FROM fk_constraints)
			  AND referenced_schema_name = ? AND referenced_table_name = ?`,
		schema, table,
	).Scan(&onDelete, &onUpdate); err != nil {
		return false, false, fmt.Errorf("failed to query cascade parent constraints: %w", err)
	}
	return onDelete, onUpdate, nil
}

// ExcludedTablesWarning is the log line for tables the first schema snapshot
// left out (#3369). It says what happens to them, that every other table is
// captured, and how one gets in: a primary key on InnoDB, after which a
// running capture reads the ALTER TABLE, takes a new snapshot by itself and
// captures the table from its next change.
const ExcludedTablesWarning = "schema snapshot LEFT OUT tables that have no primary key, are not InnoDB, or have a column of a type a server extension defines: " +
	"their changes are NOT captured, every other table is. " +
	"A table with a column of an extension type stays out until that column is gone; DBTrail does not read such values. " +
	"To capture any other one, give it a primary key (and use InnoDB): a running capture reads that ALTER TABLE, " +
	"takes a new schema snapshot by itself and captures the table from its next change " +
	"(changes made before then are not kept). For `bintrail index` without --source-dsn, run `bintrail snapshot` again first. " +
	"`bintrail doctor` and `bintrail status` print the statement for each table"

// DescribeExcluded renders excluded tables for a log attribute:
// "schema.table (reason)", comma separated, in the given order.
func DescribeExcluded(excluded []ExcludedTable) string {
	parts := make([]string, 0, len(excluded))
	for _, e := range excluded {
		parts = append(parts, e.Schema+"."+e.Table+" ("+e.Reason+")")
	}
	return strings.Join(parts, ", ")
}

// EnsureResolver returns a Resolver loaded from the latest snapshot, taking a
// new snapshot automatically if none exists (requires sourceDB != nil). That
// first snapshot leaves out tables it cannot capture and warns about them
// (TakeCaptureSnapshot, #3369); it refuses only when no table is left. When
// a snapshot exists but holds no table of a schema in scope that the source
// has tables in (the list was widened since, #3780), a new one is taken first;
// that step never refuses (snapshotForScope).
func EnsureResolver(indexDB, sourceDB *sql.DB, schemas []string) (*Resolver, error) {
	var snapshotID int
	if err := indexDB.QueryRow(
		"SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots",
	).Scan(&snapshotID); err != nil {
		return nil, fmt.Errorf("failed to query schema snapshots: %w", err)
	}

	if snapshotID == 0 {
		if sourceDB == nil {
			return nil, fmt.Errorf(
				"no schema snapshot exists and --source-dsn was not provided; " +
					"run `bintrail snapshot` first or add --source-dsn for auto-snapshot")
		}
		fmt.Println("No snapshot found; taking schema snapshot automatically...")
		stats, err := TakeCaptureSnapshot(sourceDB, indexDB, schemas)
		if err != nil {
			return nil, fmt.Errorf("auto-snapshot failed: %w", err)
		}
		fmt.Printf("  snapshot_id=%d, tables=%d, columns=%d\n",
			stats.SnapshotID, stats.TableCount, stats.ColumnCount)
		if len(stats.Excluded) > 0 {
			fmt.Printf("  left out of capture: %d table(s), see the warning\n", len(stats.Excluded))
			slog.Warn(ExcludedTablesWarning, "excluded_tables", DescribeExcluded(stats.Excluded),
				"snapshot_id", stats.SnapshotID)
		}
		snapshotID = stats.SnapshotID
	} else if sourceDB != nil {
		// A list of schemas wider than the snapshot's (#3780).
		snapshotID = snapshotForScope(indexDB, sourceDB, snapshotID, schemas)
	}

	return NewResolver(indexDB, snapshotID)
}

// HasReplPrivileges checks a list of SHOW GRANTS output lines for REPLICATION
// SLAVE and REPLICATION CLIENT privileges. A pure source pre-flight parser
// shared by `bintrail agent --validate` and the doctor's replication-grants
// check, so it lives in metadata next to the other source validators rather
// than in either consumer.
//
// Names are matched as whole privileges, never as substrings, and under every
// name the server may print them with:
//   - REPLICATION SLAVE, or REPLICATION REPLICA (the newer synonym).
//   - REPLICATION CLIENT, or BINLOG MONITOR: MariaDB 10.5+ stores REPLICATION
//     CLIENT under that name and SHOW GRANTS prints it so. Reading only the
//     MySQL name refused every MariaDB user, the RDS master included, and the
//     GRANT the refusal suggested changed nothing.
//
// A substring match would also accept MariaDB's REPLICATION SLAVE ADMIN, which
// does not allow reading the binlog. Only grants ON *.* count: both privileges
// are global, so ALL PRIVILEGES on one database carries neither.
func HasReplPrivileges(grants []string) (slave, client bool) {
	for _, grant := range grants {
		privs, global := parseGrantLine(grant)
		if !global {
			continue
		}
		for _, p := range privs {
			switch p {
			case "ALL PRIVILEGES", "ALL":
				return true, true
			case "REPLICATION SLAVE", "REPLICATION REPLICA":
				slave = true
			case "REPLICATION CLIENT", "BINLOG MONITOR":
				client = true
			}
		}
	}
	return
}

// HasGlobalPrivilege reports whether SHOW GRANTS lines grant any of names ON
// *.*, directly or as ALL PRIVILEGES. For privileges MySQL accepts only at
// global scope (RELOAD, FLUSH_TABLES, PROCESS), the only scope that counts.
func HasGlobalPrivilege(grants []string, names ...string) bool {
	for _, grant := range grants {
		privs, global := parseGrantLine(grant)
		if !global {
			continue
		}
		for _, p := range privs {
			if p == "ALL PRIVILEGES" || p == "ALL" {
				return true
			}
			for _, n := range names {
				if p == n {
					return true
				}
			}
		}
	}
	return false
}

// CanListBinaryLogs reports whether this connection may run SHOW BINARY LOGS,
// the statement REPLICATION CLIENT (BINLOG MONITOR on MariaDB) exists to allow.
// It is the capability behind the grant text, so a caller whose SHOW GRANTS
// parse did not find the privilege asks the server before refusing: a role, or
// a name no parser here knows yet, still grants it. It only ever turns a
// refusal into a pass. Any error (the privilege is missing, binary logging is
// off, a lost connection) answers false, and the caller keeps what the grant
// text said; the error is logged at debug level so a refusal can be traced.
func CanListBinaryLogs(ctx context.Context, db *sql.DB) bool {
	rows, err := db.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		slog.Debug("SHOW BINARY LOGS refused; keeping the SHOW GRANTS verdict", "error", err)
		return false
	}
	defer rows.Close()
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		slog.Debug("SHOW BINARY LOGS failed while reading; keeping the SHOW GRANTS verdict", "error", err)
		return false
	}
	return true
}

// parseGrantLine splits one SHOW GRANTS line, "GRANT <privs> ON <object> TO
// <user> ...", into its upper-cased privilege names, and reports whether the
// object is *.* (global). Column lists ("SELECT (`a`, `b`)") are dropped
// before the comma split, and backquoted names are skipped when looking for
// " ON ", so a column named `on x` cannot end the privilege list early. A role
// membership line ("GRANT `r` TO `u`") has no ON and yields nothing.
func parseGrantLine(line string) (privs []string, global bool) {
	s := strings.TrimSpace(line)
	if len(s) < len("GRANT ") || !strings.EqualFold(s[:len("GRANT ")], "GRANT ") {
		return nil, false
	}
	s = s[len("GRANT "):]
	var names strings.Builder
	depth, quote := 0, byte(0)
	on := -1
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
			continue
		case c == '`' || c == '\'' || c == '"':
			quote = c
			continue
		case c == '(':
			depth++
			continue
		case c == ')':
			if depth > 0 {
				depth--
			}
			continue
		case depth > 0:
			continue
		}
		if i+4 <= len(s) && strings.EqualFold(s[i:i+4], " ON ") {
			on = i
			break
		}
		names.WriteByte(c)
	}
	if on < 0 {
		return nil, false
	}
	for _, p := range strings.Split(names.String(), ",") {
		if p = strings.ToUpper(strings.Join(strings.Fields(p), " ")); p != "" {
			privs = append(privs, p)
		}
	}
	obj := strings.TrimSpace(s[on+len(" ON "):])
	return privs, strings.HasPrefix(obj, "*.* ") || obj == "*.*"
}
