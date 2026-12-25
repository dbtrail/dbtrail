package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	mysqldriver "github.com/go-sql-driver/mysql"
)

// A copy that an update before #3827 wrote stored values into (#3836).
//
// Until #3827 the update of the copy could publish the value of a column
// added by ALTER TABLE ... ADD COLUMN as the index stores it: base64 for TEXT
// and BLOB, a number for ENUM and SET (#3817). It happened to the row changes
// capture read with the snapshot it took for the statement and that are dated
// before that snapshot. #3827 decodes them right; it does not repair a copy
// that already holds such a value, because an update writes only the rows
// changed since the one before it.
//
// So an update asks, from the index alone, whether the state it folds may
// hold one, and says so when it may: in the log and in the table's detail of
// the update's report (TableReport.StoredValues). The table is updated all
// the same. Reading it again from the source reads the operator's database,
// so that is theirs to ask for: a table named in
// FullTableConfig.RereadStoredValues is refused instead, as ErrSchemaChanged,
// and the schedule then reads that table again, alone (#2640), with every
// other table updated as usual.
//
// "May" is: a recorded ALTER TABLE on the table, read by capture after the
// table was last read from the source, is followed by a row change that
//
//   - capture read with that statement's snapshot (schema_version),
//   - is dated before that snapshot, in the time of an older one,
//   - holds a value, not NULL, in a TEXT, BLOB, ENUM or SET column that the
//     older snapshot lacks (eventDecoder.capturedOnly, the rule of #3827),
//   - and is before the place this update resumes from, so an earlier update
//     folded it.
//
// Whether that earlier update had #3827 is not on record for a file written
// before this check, which is why a clean answer is stamped on what an update
// writes (baseline.MetaKeyAddedValuesChecked): a table is asked about until
// one update has written it clean, and not again. A table with a finding is
// not stamped, so the finding is said at every update until the table is
// read again. A file read from the source needs no stamp, it holds the
// source's own values.
//
// What it costs: one read of schema_changes per table that has no stamp yet,
// and nothing else for a table with no such ALTER TABLE. With one, the
// table's changes are read backwards from the snapshot's time (walkStoredValues)
// until storedWalkStrangers changes in a row were read with another snapshot:
// capture reads the binlog in order, so those are the changes from before the
// statement. Only the index database is read, not the archives: a change that
// rotation moved out is not seen.

// addedValuesSlack is how far before the table's last read of the source a
// statement's snapshot may be dated and still be asked about: the read is
// dated by the host that took it and the snapshot by the daemon's.
const addedValuesSlack = time.Hour

// stampsAddedValuesChecked is off only in a test that needs the files of a
// build before this check.
var stampsAddedValuesChecked = true

// WithoutAddedValuesStampForTest makes the files written until restore carry
// no baseline.MetaKeyAddedValuesChecked, as a build before #3836 wrote them.
// Here and not in a test file: the end-to-end test is in package consoleapp.
func WithoutAddedValuesStampForTest() (restore func()) {
	prev := stampsAddedValuesChecked
	stampsAddedValuesChecked = false
	return func() { stampsAddedValuesChecked = prev }
}

var (
	// storedWalkPage is how many changes one query of the walk reads.
	storedWalkPage = 2000
	// storedWalkStrangers ends the walk: this many changes in a row, going
	// back in time, that capture read with another snapshot.
	storedWalkStrangers = 1000
)

// addedValuesChecked answers for the state a Parquet-mode run folds: base is
// the table file's footer, tip the footer of the chain's newest pair (nil
// with no chain), anchor where the run resumes from.
//
// checked means the files this run writes may say so. warning is the finding
// for a table the operator did not name (reread false): the table is updated
// as usual, the finding is said, and nothing is stamped, so it is said again
// at every update until the table is read again from the source. With reread
// the finding is the error instead, an ErrSchemaChanged one.
//
// Neither checked nor a warning nor an error is "not asked": the source's
// flavor is not on record right now, and the next update asks again.
func addedValuesChecked(ctx context.Context, db *sql.DB, schema, table string, base baseline.DumpMetadata, tip *baseline.DumpMetadata,
	anchor *query.BinlogPos, reread bool) (checked bool, warning string, err error) {
	if tip != nil && tip.AddedValuesChecked || tip == nil && base.AddedValuesChecked {
		return true, "", nil
	}
	read := baseline.ChainSourceRead(base, tip)
	if read.Known() && read.Folds == 0 {
		// The source's own values, with nothing folded over them.
		return true, "", nil
	}
	var floor time.Time
	if read.Known() {
		floor = read.At.Add(-addedValuesSlack)
	}
	found, asked, err := findStoredAddedValue(ctx, db, schema, table, floor, anchor)
	if err != nil {
		return false, "", fmt.Errorf("%s.%s: could not check for values of an added column published as the index stores them: %w", schema, table, err)
	}
	if found == nil {
		return asked, "", nil
	}
	finding := fmt.Sprintf("the copy may hold a value of %s as the index stores it "+
		"(base64 text for TEXT and BLOB, a number for ENUM and SET), published by an update of version 0.169.0 to 0.175.0 (#3817): "+
		"the row change at %s:%d (%s) was read after the ALTER TABLE that added the column and is dated before the schema snapshot taken for it. "+
		"An update writes only the rows changed since the one before it, so the value stays until the row changes again or the table is read again from the source",
		quotedNames(found.cols), found.file, found.pos, found.at.UTC().Format(time.RFC3339))
	if reread {
		return false, "", fmt.Errorf("%w: %s.%s: %s. The table is named in %s, so it is refused here for the schedule to read it again alone",
			ErrSchemaChanged, schema, table, finding, RereadStoredValuesOption)
	}
	return false, finding + ". To have the next scheduled update read this table again from the source, alone, name it in " +
		RereadStoredValuesOption + " (" + RereadStoredValuesEnv + "=" + schema + "." + table + ")", nil
}

// The daemon option that names the tables an update may refuse for this, so
// that the schedule reads them again (FullTableConfig.RereadStoredValues).
const (
	RereadStoredValuesOption = "baseline-reread-stored-values"
	RereadStoredValuesEnv    = "BINTRAIL_BASELINE_REREAD_STORED_VALUES"
)

// storedValue is one row change that may have reached the copy undecoded.
type storedValue struct {
	file string
	pos  uint64
	at   time.Time
	// cols are the columns of the change's time that hold such values.
	cols []string
}

func quotedNames(cols []string) string {
	q := make([]string, len(cols))
	for i, c := range cols {
		q[i] = "`" + c + "`"
	}
	return strings.Join(q, ", ")
}

// findStoredAddedValue returns the first such row change it meets, nil when
// there is none. floor is the oldest snapshot time asked about (zero: any).
// asked is false when the source's flavor is not on record right now.
func findStoredAddedValue(ctx context.Context, db *sql.DB, schema, table string, floor time.Time, anchor *query.BinlogPos) (found *storedValue, asked bool, err error) {
	ids, err := alterSnapshots(ctx, db, schema, table)
	if err != nil || len(ids) == 0 {
		return nil, err == nil, err
	}
	st, why := readCaptureState(ctx, db)
	if why != "" {
		return nil, false, nil
	}
	if st.flavor != "mysql" {
		// Only a MySQL source has its added columns filled in (#3520); on
		// any other the table was read again from the source.
		return nil, true, nil
	}
	d := newEventDecoder(db, schema, table, nil)
	for _, id := range ids {
		at := -1
		for i, e := range d.epochs {
			if e.ID == id {
				at = i
			}
		}
		if at < 1 || d.epochs[at].At.Before(floor) {
			// No snapshot on record, none older than it, or one from
			// before the table was last read from the source.
			continue
		}
		found, err := d.walkStoredValues(ctx, at, floor, anchor)
		if err != nil || found != nil {
			return found, true, err
		}
	}
	return nil, true, nil
}

// alterSnapshots is the snapshots capture took for the ALTER TABLE statements
// recorded for the table, oldest first. An index with no schema_changes table
// has none: no added column was ever filled in from it.
func alterSnapshots(ctx context.Context, db *sql.DB, schema, table string) ([]int, error) {
	rows, err := db.QueryContext(ctx, `SELECT DISTINCT snapshot_id FROM schema_changes
		WHERE (LOWER(schema_name) = LOWER(?) OR schema_name = '') AND LOWER(table_name) = LOWER(?)
		  AND ddl_type = 'ALTER TABLE' AND snapshot_id IS NOT NULL
		ORDER BY snapshot_id`, schema, table)
	if err != nil {
		var me *mysqldriver.MySQLError
		if errors.As(err, &me) && me.Number == 1146 {
			return nil, nil
		}
		return nil, err
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// walkStoredValues reads the table's changes dated before snapshot
// d.epochs[at] and not before floor, newest first, and returns the first one
// an earlier update may have published undecoded. It ends at the changes
// from before the statement: storedWalkStrangers in a row that capture read
// with another snapshot.
//
// Each change comes with one flag per TEXT, BLOB, ENUM or SET column of the
// snapshot: whether its image holds a value there. Which of those columns the
// snapshot of the change's time lacks is asked of capturedOnly, per change.
func (d *eventDecoder) walkStoredValues(ctx context.Context, at int, floor time.Time, anchor *query.BinlogPos) (*storedValue, error) {
	version, before := d.epochs[at].ID, d.epochs[at].At
	stamped, err := d.resolver(version)
	if err != nil {
		return nil, fmt.Errorf("schema snapshot %d: %w", version, err)
	}
	tm, err := stamped.Resolve(d.schema, d.table)
	if err != nil {
		// The snapshot does not describe the table: it names no column of it.
		return nil, nil
	}
	var cols []string
	for name := range binaryColsFromTableMeta(tm) {
		cols = append(cols, name)
	}
	cols = append(cols, metadata.NewEnumLabelMapper(tm).Columns()...)
	if len(cols) == 0 {
		return nil, nil
	}
	sort.Strings(cols)
	parts, args := make([]string, len(cols)), make([]any, 0, len(cols)+7)
	for i, c := range cols {
		parts[i] = "IF(COALESCE(JSON_TYPE(JSON_EXTRACT(row_after, ?)), 'NULL') <> 'NULL', '1', '0')"
		args = append(args, jsonMemberPath(c))
	}
	q := `SELECT event_id, event_timestamp, schema_version, binlog_file, start_pos, CONCAT(` + strings.Join(parts, ", ") + `)
		FROM binlog_events
		WHERE schema_name = ? AND table_name = ? AND event_timestamp >= ?
		  AND (event_timestamp < ? OR (event_timestamp = ? AND event_id < ?))
		ORDER BY event_timestamp DESC, event_id DESC LIMIT ?`
	if floor.IsZero() {
		floor = time.Unix(0, 0).UTC()
	}
	curAt, curID := before, uint64(0)
	strangers := 0
	for {
		pageArgs := append(append([]any{}, args...), d.schema, d.table, floor, curAt, curAt, curID, storedWalkPage)
		found, n, done, err := d.walkPage(ctx, q, pageArgs, version, cols, anchor, &curAt, &curID, &strangers)
		if err != nil || found != nil || done || n < storedWalkPage {
			return found, err
		}
	}
}

// walkPage reads one page of the walk. done says it met the changes from
// before the statement.
func (d *eventDecoder) walkPage(ctx context.Context, q string, args []any, version int, cols []string, anchor *query.BinlogPos,
	curAt *time.Time, curID *uint64, strangers *int) (found *storedValue, n int, done bool, err error) {
	rows, err := d.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, pos uint64
		var ts time.Time
		var v uint32
		var file string
		var flags sql.NullString
		if err := rows.Scan(&id, &ts, &v, &file, &pos, &flags); err != nil {
			return nil, n, false, err
		}
		n++
		*curAt, *curID = ts, id
		if int(v) != version {
			if *strangers++; *strangers >= storedWalkStrangers {
				return nil, n, true, nil
			}
			continue
		}
		*strangers = 0
		if !strings.Contains(flags.String, "1") || !foldedBefore(query.BinlogPos{File: file, Pos: pos}, anchor) {
			continue
		}
		// The change as the decoder is asked about it: its time, its stamped
		// snapshot and its place in the binlog, which is what says whether a
		// later statement had run when that snapshot was taken (#3838).
		c := d.capturedOnly(&query.ResultRow{EventTimestamp: ts, SchemaVersion: v, BinlogFile: file, StartPos: pos})
		if c == nil {
			continue
		}
		late := map[string]bool{}
		for name := range c.bin.cols {
			late[name] = true
		}
		for _, name := range c.enums.Columns() {
			late[name] = true
		}
		// The columns #3838 leaves out of the decoding count here as before
		// it: an earlier update published them as stored too. Counting them
		// can only report a table more, never one less.
		for _, name := range c.left {
			late[name] = true
		}
		var hit []string
		for i, name := range cols {
			if i < len(flags.String) && flags.String[i] == '1' && late[name] {
				hit = append(hit, name)
			}
		}
		if len(hit) > 0 {
			return &storedValue{file: file, pos: pos, at: ts, cols: hit}, n, true, nil
		}
	}
	return nil, n, false, rows.Err()
}

// foldedBefore reports whether an earlier update folded the change at p: it
// is before anchor, where this run resumes from. With no anchor on record
// every change counts, which can only refuse.
func foldedBefore(p query.BinlogPos, anchor *query.BinlogPos) bool {
	if anchor == nil {
		return true
	}
	if p == *anchor {
		return false
	}
	return p.AtOrBefore(*anchor)
}

// jsonMemberPath is the MySQL JSON path of the member named col.
func jsonMemberPath(col string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	return `$."` + r.Replace(col) + `"`
}
