package metadata

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"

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
func snapshotMissesSchemas(indexDB, sourceDB *sql.DB, snapshotID int, schemas []string) ([]string, error) {
	where, args := snapshotScopeWhere(schemas)
	// TABLES, not COLUMNS: the same schemas (a table or view has a column),
	// without MariaDB opening every table to list its columns on each start.
	onSource, err := distinctNames(sourceDB, "SELECT DISTINCT CAST(TABLE_SCHEMA AS BINARY) FROM information_schema.TABLES WHERE "+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read the source's schemas: %w", err)
	}
	if len(onSource) == 0 {
		return nil, nil
	}
	held, err := distinctNames(indexDB, "SELECT DISTINCT CAST(schema_name AS BINARY) FROM schema_snapshots WHERE snapshot_id = ?", snapshotID)
	if err != nil {
		return nil, fmt.Errorf("read the schema snapshot: %w", err)
	}
	excluded, err := distinctNames(indexDB, "SELECT DISTINCT CAST(schema_name AS BINARY) FROM snapshot_exclusions WHERE snapshot_id = ?", snapshotID)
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

func distinctNames(db *sql.DB, query string, args ...any) (map[string]bool, error) {
	rows, err := db.Query(query, args...)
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

// snapshotForScope is the snapshot a capture over schemas starts from: id,
// or a new one when id lacks a schema of that scope that the source has
// tables in. It never fails: a check or a snapshot that does not work leaves
// id, as before #3780, and says so, because refusing to start would stop the
// capture of every schema id does hold.
func snapshotForScope(indexDB, sourceDB *sql.DB, id int, schemas []string) int {
	missing, err := snapshotMissesSchemas(indexDB, sourceDB, id, schemas)
	if err != nil {
		slog.Warn("could not check that the schema snapshot holds every database capture records; capture starts on it as it is",
			"snapshot_id", id, "error", err)
		return id
	}
	if len(missing) == 0 {
		return id
	}
	fmt.Printf("The schema snapshot holds no table of %s, which capture records now; taking a new schema snapshot...\n", strings.Join(missing, ", "))
	stats, err := TakeCaptureSnapshot(sourceDB, indexDB, schemas)
	if err != nil {
		slog.Warn("could not take a schema snapshot for the databases capture records now; their changes are skipped until a DDL statement or the next start takes one",
			"databases", strings.Join(missing, ", "), "snapshot_id", id, "error", err)
		return id
	}
	fmt.Printf("  snapshot_id=%d, tables=%d, columns=%d\n", stats.SnapshotID, stats.TableCount, stats.ColumnCount)
	if len(stats.Excluded) > 0 {
		slog.Warn(ExcludedTablesWarning, "excluded_tables", DescribeExcluded(stats.Excluded), "snapshot_id", stats.SnapshotID)
	}
	return stats.SnapshotID
}
