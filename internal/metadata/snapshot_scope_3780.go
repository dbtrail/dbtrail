package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// A capture started with a list of schemas wider than the one its latest
// snapshot was taken with (#3780). EnsureResolver used to take a snapshot only
// when the index had none, so after `server edit --schemas` added a database
// the stream loaded the old snapshot, let the new database's row events
// through its filter and skipped every one as "not found in snapshot". Nothing
// took a new snapshot until a DDL statement happened to run on the source.

// snapshotScopeWhere is the information_schema.COLUMNS condition of a
// snapshot over schemas: every user schema when the list is empty, else the
// listed ones: the condition of takeSnapshot's information_schema.COLUMNS
// read, written the same way, so the check asks about exactly the tables a
// snapshot would hold. A change to one is a change to the other.
func snapshotScopeWhere(schemas []string) (string, []any) {
	if len(schemas) == 0 {
		return "TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')", nil
	}
	args := make([]any, 0, len(schemas))
	for _, s := range schemas {
		args = append(args, s)
	}
	return "TABLE_SCHEMA IN (" + strings.TrimRight(strings.Repeat("?,", len(schemas)), ",") + ")", args
}

// snapshotMissesSchemas returns the schemas the source holds tables in, within
// the scope of schemas, that snapshot snapshotID neither holds nor recorded as
// left out (snapshot_exclusions), sorted.
//
// Names are compared byte for byte, as the source spells them on both sides:
// the snapshot stored them from the same information_schema read. The index
// tables compare names without case, so the reads cast to BINARY; otherwise
// `Shop` and `shop`, two schemas on a case-sensitive source, would be one name
// and a new snapshot would be taken on every start. A schema the account sees
// no table of (it does not exist, has no table yet, or the account may not
// read it) is not missing: a snapshot would not hold it either.
func snapshotMissesSchemas(ctx context.Context, indexDB, sourceDB *sql.DB, snapshotID int, schemas []string) ([]string, error) {
	where, args := snapshotScopeWhere(schemas)
	// TABLES, not COLUMNS: the same schemas (a table or view has a column),
	// without MariaDB opening every table to list its columns on each start.
	onSource, err := distinctNames(ctx, sourceDB, "SELECT DISTINCT CAST(TABLE_SCHEMA AS BINARY) FROM information_schema.TABLES WHERE "+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read the source's schemas: %w", err)
	}
	if len(onSource) == 0 {
		return nil, nil
	}
	held, err := distinctNames(ctx, indexDB, "SELECT DISTINCT CAST(schema_name AS BINARY) FROM schema_snapshots WHERE snapshot_id = ?", snapshotID)
	if err != nil {
		return nil, fmt.Errorf("read the schema snapshot: %w", err)
	}
	excluded, err := distinctNames(ctx, indexDB, "SELECT DISTINCT CAST(schema_name AS BINARY) FROM snapshot_exclusions WHERE snapshot_id = ?", snapshotID)
	var me *mysql.MySQLError
	if err != nil && !(errors.As(err, &me) && me.Number == 1146) {
		// 1146: an index older than snapshot_exclusions, which left nothing out.
		return nil, fmt.Errorf("read the tables the schema snapshot left out: %w", err)
	}
	var missing []string
	for name := range onSource {
		if !held[name] && !excluded[name] {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	return missing, nil
}

func distinctNames(ctx context.Context, db *sql.DB, query string, args ...any) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		out[string(b)] = true
	}
	return out, rows.Err()
}

// snapshotCopies are the tables a snapshot is made of, with the columns
// copySnapshot carries over. The pg_* columns of schema_snapshots are NULL in
// a snapshot of a MySQL or MariaDB source.
var snapshotCopies = []struct{ table, columns string }{
	{"schema_snapshots", "snapshot_time, schema_name, table_name, column_name, ordinal_position, column_key, " +
		"data_type, column_type, character_set_name, is_nullable, column_default, is_generated"},
	{"fk_constraints", "constraint_name, schema_name, table_name, column_name, ordinal_position, " +
		"referenced_schema_name, referenced_table_name, referenced_column_name, delete_rule, update_rule"},
	{"snapshot_exclusions", "schema_name, table_name, reason"},
}

// copySnapshot writes everything snapshot from holds under the id to, as
// stored: its tables, their foreign keys and the tables it left out.
// pkColumn: snapshot_exclusions has its pk_column.
func copySnapshot(tx *sql.Tx, from, to int, pkColumn bool) error {
	for _, c := range snapshotCopies {
		columns := c.columns
		if c.table == "snapshot_exclusions" && pkColumn {
			columns += ", pk_column"
		}
		_, err := tx.Exec("INSERT INTO "+c.table+" (snapshot_id, "+columns+") SELECT ?, "+columns+
			" FROM "+c.table+" WHERE snapshot_id = ?", to, from)
		var me *mysql.MySQLError
		if c.table == "fk_constraints" && errors.As(err, &me) && me.Number == 1146 {
			continue // an index older than fk_constraints: no foreign key to keep
		}
		if err != nil {
			return fmt.Errorf("failed to carry %s of snapshot %d over: %w", c.table, from, err)
		}
	}
	return nil
}

// snapshotTableTimes is when each table ("schema.table") of a snapshot was
// read from its source (Resolver.SnapshotTimeOf).
func snapshotTableTimes(db *sql.DB, snapshotID int) (map[string]time.Time, error) {
	// Grouped by the bytes of the names: the columns compare without case.
	rows, err := db.Query("SELECT CAST(schema_name AS BINARY), CAST(table_name AS BINARY), MAX(snapshot_time) "+
		"FROM schema_snapshots WHERE snapshot_id = ? GROUP BY CAST(schema_name AS BINARY), CAST(table_name AS BINARY)", snapshotID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var schema, table []byte
		var at time.Time
		if err := rows.Scan(&schema, &table, &at); err != nil {
			return nil, err
		}
		out[string(schema)+"."+string(table)] = at
	}
	return out, rows.Err()
}

// SchemasNotInSnapshot returns which of schemas, all named, have tables on the
// source that the index's latest snapshot neither holds nor recorded as left
// out: a capture that runs on that snapshot skips their changes.
func SchemasNotInSnapshot(ctx context.Context, indexDB, sourceDB *sql.DB, schemas []string) ([]string, error) {
	if len(schemas) == 0 {
		return nil, nil
	}
	id, _, err := NewestSnapshotID(ctx, indexDB)
	if err != nil {
		return nil, err
	}
	return snapshotMissesSchemas(ctx, indexDB, sourceDB, int(id), schemas)
}

// snapshotForScope is the snapshot a capture over schemas starts from: id, or
// a new one when id lacks a schema of that scope that the source has tables
// in. The new one is id with those schemas added. The ones id holds are not
// read again: the capture resumes from its saved position, and their changes
// from before an ALTER TABLE made while it was stopped must be read with the
// table as it was. The DDL hook takes a full snapshot when capture reaches
// that ALTER.
//
// It never fails: a check or a snapshot that does not work leaves id, as
// before #3780, and says so, because refusing to start would stop the capture
// of every schema id does hold.
func snapshotForScope(indexDB, sourceDB *sql.DB, id int, schemas []string) int {
	missing, err := snapshotMissesSchemas(context.Background(), indexDB, sourceDB, id, schemas)
	if err != nil {
		slog.Warn("could not check that the schema snapshot holds every database capture records; capture starts on it as it is",
			"snapshot_id", id, "error", err)
		return id
	}
	if len(missing) == 0 {
		return id
	}
	names := strings.Join(missing, ", ")
	stats, err := takeSnapshotOnto(sourceDB, indexDB, missing, snapshotForCapture, id)
	if errors.Is(err, ErrNoColumnsVisible) {
		// The source lists tables there and no column of them: the account
		// holds a privilege that does not let it read them.
		slog.Warn("DBTrail's user sees tables without their columns; nothing of these databases is captured until it holds SELECT on them",
			"databases", names, "snapshot_id", id)
		return id
	}
	if err != nil {
		slog.Warn("could not take a schema snapshot for the databases capture records now; their changes are skipped until a DDL statement or the next start takes one",
			"databases", names, "snapshot_id", id, "error", err)
		return id
	}
	recordSourceFKLoggingBestEffort(sourceDB, indexDB)
	fmt.Printf("The schema snapshot held no table of %s, which capture records now: added to it.\n  snapshot_id=%d, tables added=%d, columns added=%d\n",
		names, stats.SnapshotID, stats.TableCount, stats.ColumnCount)
	if len(stats.Excluded) > 0 {
		slog.Warn(ExcludedTablesWarning, "excluded_tables", DescribeExcluded(stats.Excluded), "snapshot_id", stats.SnapshotID)
	}
	return stats.SnapshotID
}
