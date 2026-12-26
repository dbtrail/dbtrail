package reconstruct

import (
	"cmp"
	"database/sql"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// MapEventEnumLabels rewrites ENUM/SET ordinals in the events' row
// images back to their string labels in place (#472/#476), decoding
// each event with the snapshot in effect at its timestamp (#475).
// Reconstruction surfaces (console Time-travel, `bintrail reconstruct`,
// full-table merge) call this on fetched deltas BEFORE folding them
// onto a baseline, so the merged state carries labels exactly like the
// baseline rows do (mydumper dumps labels as strings; strings pass
// through the mapper untouched).
//
// The raw event-record surfaces — `bintrail query`, the MCP query tool,
// and the console events view — deliberately stay unmapped: the stored
// ordinal is the forensic ground truth, recoverable regardless of later
// enum reshapes.
//
// latest is the caller's already-loaded resolver, used as the fallback
// definition when the epoch lookup is unavailable (nil is fine: the
// remaining degradation is pass-through — raw ordinals, never a guessed
// label).
func MapEventEnumLabels(db *sql.DB, latest *metadata.Resolver, schema, table string, events []query.ResultRow) {
	newEventDecoder(db, schema, table, latest).mapEnums(events)
}

// DecodeEventBinaries reverses the storage-side base64 of BLOB/TEXT columns in
// the events' row images in place — the sibling of MapEventEnumLabels for the
// other class of values go-mysql delivers as []byte (#666, same root as recover
// #662 / shim #661). go-mysql delivers BLOB/TEXT as []byte, which marshalRow
// base64-encodes into the stored event JSON; the single-row reconstruction
// surfaces (`bintrail reconstruct`, console Time-travel) fold these events onto
// the baseline via ApplyAt/BuildHistory, which do NOT decode, so without this
// pass the client gets the base64 text instead of the real value.
//
// Call this on fetched deltas BEFORE folding them onto a baseline: event images
// only, never a baseline row (baseline rows are scanned raw from Parquet and
// must not be decoded — a baseline TEXT value that happens to be valid base64
// would be corrupted). The full-table merge path (ReconstructTable, #668) calls
// this too, on the full events slice before its change map is built — callers
// must call it exactly once per events slice, since decodeStoredBase64 is not
// idempotent and a second pass would double-decode — this now also covers
// the #736 bool/json.Number repair output ("true"/"false" is valid base64
// alphabet and would silently re-decode into unrelated bytes on a second pass).
//
// Each column is typed at the snapshot in effect at its event's timestamp
// (#475-style epoch awareness, matching MapEventEnumLabels): whether a value is
// base64-stored depends on whether the column was delivered as []byte (BLOB/TEXT)
// or string (VARCHAR/CHAR) when the event was captured, so a VARCHAR→TEXT
// widening must not make a wrong-epoch lookup wrongly decode an old plain-string
// value that happens to be valid base64. A column that snapshot does not have
// is typed by the snapshot capture stamped on the event (#3817, capturedOnly),
// and so is every column when the index shows that snapshot is the right one
// for the event (#3837, stampedSnapshot).
//
// Unlike MapEventEnumLabels there is deliberately NO latest-snapshot fallback:
// relabeling an ENUM by the latest definition is harmless (strings pass through),
// but base64-decoding a value the wrong schema calls BLOB/TEXT is DESTRUCTIVE (a
// plain VARCHAR value that happens to be valid base64 would be corrupted to
// garbage bytes). So when the epoch
// typing is unavailable — no snapshots, or a per-epoch resolver that fails to
// load — the value is left as the base64 it was stored as, never decoded by a
// guess.
//
// The returned bool reports whether that degradation happened: true when every
// event's timestamp resolved to a snapshot epoch whose resolver and table
// lookup succeeded (so every base64-stored value was decoded), false when at
// least one event's typing was unavailable and its values may still be stored
// base64. Callers that only best-effort decode (recover, shim, reconstruct)
// ignore it; verify uses it to keep a digest comparison honest — an undecoded
// value is a representation gap, not a divergence (#769/#791).
func DecodeEventBinaries(db *sql.DB, schema, table string, events []query.ResultRow) bool {
	if len(events) == 0 {
		return true
	}
	if db == nil {
		return false
	}
	d := newEventDecoder(db, schema, table, nil)
	d.decodeBinaries(events)
	return d.typed
}

// eventDecoder holds the epoch-aware decoding state for ONE table: the snapshot
// epoch list and the per-epoch resolver/column memos both decoding passes need.
//
// It exists because the full-table window is fetched in pages (#1097). Both
// passes used to build this state from scratch on each call, which was free
// when a call meant "the whole window" and is not when it means "one page":
// each rebuild costs a schema_snapshots query plus a resolver load per epoch
// touched, so a 400-page window would pay it 400 times. Constructed once per
// table by foldEventWindow and reused across pages; the one-shot exported
// functions above wrap a throwaway instance, preserving their contract for
// callers that fetch in a single call (verify, single-row reconstruct, the
// console).
//
// NOT SAFE FOR CONCURRENT USE — one decoder per table run. This matters because
// the surrounding machinery is concurrent: ReconstructTables runs up to
// --parallelism table goroutines. It is safe today because each goroutine's
// foldEventWindow constructs its own decoder and never shares it, and the page
// callback runs sequentially on that goroutine.
type eventDecoder struct {
	db      *sql.DB
	schema  string
	table   string
	epochs  []metadata.SnapshotEpoch
	enum    metadata.EnumMapperSource
	binMemo map[int]binMemo
	// What only the snapshot capture stamped on a change says about the
	// table (#3817), by {the epoch of the change's time, that snapshot}.
	// See capturedOnly.
	captured map[[2]int]*capturedCols
	// The same, less the columns a later statement may have changed, by
	// those two and the number of such statements (#3838).
	capturedLess map[[3]int]*capturedCols
	resolvers    map[int]*metadata.Resolver
	// The statements the index recorded for the table, and how each snapshot
	// describes the whole table (#3837). See stampedSnapshot.
	ddls       []tableDDL
	ddlsLoaded bool
	whole      map[int]*capturedCols
	// typed reports whether every event seen so far could be typed against a
	// real snapshot. It only ever goes false — a single untypable epoch means
	// the run cannot claim its BLOB/TEXT values were decoded. Accumulates
	// across pages, which is what makes it correct for a paged caller.
	typed bool
}

// binMemo caches one epoch's BLOB/TEXT column set. cols may be nil with ok
// true: that is "this epoch resolved fine and the table has no BLOB/TEXT
// columns", which is different from "the epoch could not be resolved".
// fixed holds the epoch's MariaDB UUID/INET4/INET6 columns (name to data
// type), rendered as text rather than decoded to bytes.
type binMemo struct {
	cols  map[string]bool
	fixed map[string]string
	ok    bool
}

// capturedCols is how to decode the columns of a change that the snapshot of
// its time does not describe and the snapshot capture read it with does.
type capturedCols struct {
	bin   binMemo
	enums *metadata.EnumLabelMapper
	// The columns themselves, for capturedOnly to leave some out (#3838).
	cols []metadata.ColumnMeta
	// Columns left out because the snapshot's type for them may not be the
	// one the change was stored under: their values stay as stored.
	left []string
}

func newEventDecoder(db *sql.DB, schema, table string, latest *metadata.Resolver) *eventDecoder {
	d := &eventDecoder{db: db, schema: schema, table: table, binMemo: map[int]binMemo{}, typed: true,
		captured: map[[2]int]*capturedCols{}, capturedLess: map[[3]int]*capturedCols{}, resolvers: map[int]*metadata.Resolver{}, whole: map[int]*capturedCols{}}
	if db == nil {
		d.typed = false
		return d
	}
	epochs, err := metadata.LoadSnapshotEpochs(db)
	if err != nil {
		slog.Debug("snapshot epoch lookup failed; decoding ENUM/SET with the latest snapshot and leaving BLOB/TEXT as stored base64",
			"schema", schema, "table", table, "err", err)
		epochs = nil
	}
	d.epochs = epochs
	d.enum = metadata.EnumMapperSource{
		Epochs:      epochs,
		ResolverFor: func(id int) (*metadata.Resolver, error) { return metadata.NewResolver(db, id) },
		Fallback:    latest,
	}
	return d
}

// capturedOnly returns how to decode the columns of a change that the
// snapshot in effect at its time does not describe, from the snapshot capture
// read the change with (its schema_version). nil when there are none.
//
// A snapshot is dated by the host clock when capture takes it, which is when
// capture reads the statement, and a change is dated by the source. So a
// change that follows an ALTER TABLE ... ADD COLUMN or a CREATE TABLE in the
// binlog can be dated before the snapshot taken for that statement: with
// capture behind the source, and with capture up to date too when the two
// fall on either side of a second. The snapshot of the change's time then
// has no such column, or no such table, and the value stayed as the index
// stores it: base64 for BLOB and TEXT, an ordinal for ENUM and SET (#3817).
// Capture named the column from the snapshot it stamped on the change, so
// that snapshot is the one on record that describes it.
//
// Only what the snapshot of the change's time does not describe is taken
// from there. A column both describe keeps the type of the change's time, unless
// stampedSnapshot shows the stamped snapshot is the right one: a
// value decoded as base64 under the wrong type is destroyed, and the stamped
// snapshot is the wrong one for a change indexed from binlog files with a
// snapshot taken after a later statement.
//
// A column that a statement after the change may have changed before the
// stamped snapshot was taken is left out too (#3838, ranBeforeStamp): its
// values stay as the index stores them, and are reported as not typed.
func (d *eventDecoder) capturedOnly(ev *query.ResultRow) *capturedCols {
	version := ev.SchemaVersion
	if version == 0 {
		return nil
	}
	id, ok := metadata.EpochAt(d.epochs, ev.EventTimestamp)
	if !ok || id == int(version) {
		return nil
	}
	c := d.capturedOnlyOf(id, int(version))
	if c == nil {
		return nil
	}
	later := d.ranBeforeStamp(ev, int(version))
	if len(later) == 0 {
		return c
	}
	key := [3]int{id, int(version), len(later)}
	if c, seen := d.capturedLess[key]; seen {
		return c
	}
	less := &metadata.TableMeta{Schema: d.schema, Table: d.table}
	out := &capturedCols{}
	for _, col := range c.cols {
		if namedIn(later, col.Name) {
			out.left = append(out.left, col.Name)
			continue
		}
		less.Columns = append(less.Columns, col)
	}
	out.cols = less.Columns
	out.bin = binMemo{cols: binaryColsFromTableMeta(less), fixed: mariaDBFixedColsFromTableMeta(less), ok: true}
	out.enums = metadata.NewEnumLabelMapper(less)
	d.capturedLess[key] = out
	return out
}

// ranBeforeStamp returns the text of each statement on the table that
// follows the change in the binlog and had run on the source when the
// snapshot stamped on the change was taken (#3838). A snapshot shows the
// source as it is when capture takes it, so with capture behind it already
// holds those statements: a column one of them changed has there a type the
// change was not stored under. The statements of one stamped snapshot come
// in binlog order, so their number says which they are.
func (d *eventDecoder) ranBeforeStamp(ev *query.ResultRow, stamped int) []string {
	if ev.BinlogFile == "" {
		return nil
	}
	takenAt, ok := d.takenAt(stamped)
	if !ok {
		return nil
	}
	var later []string
	for _, r := range d.tableDDLs() {
		// A snapshot's time is rounded to the second: a statement of that
		// second counts as run before it.
		if c, ok := compareBinlogPos(r.file, r.pos, ev.BinlogFile, ev.StartPos); ok && c > 0 && !r.at.After(takenAt) {
			later = append(later, r.text)
		}
	}
	return later
}

// namedIn reports whether one of the statements may have changed the column:
// its text holds the column's name, or is not the whole statement (cut to
// what schema_changes holds, or the pointer a statement on several tables
// leaves on the rows after its first). A name inside another word counts:
// leaving a value as stored loses nothing, decoding it by a wrong type does.
func namedIn(statements []string, column string) bool {
	name := strings.ToLower(column)
	for _, text := range statements {
		if strings.HasSuffix(text, event.QueryTextTruncationMarker) || strings.HasPrefix(text, "(same ") ||
			strings.HasPrefix(text, event.InferredDDLPrefix) || strings.Contains(strings.ToLower(text), name) {
			return true
		}
	}
	return false
}

func (d *eventDecoder) takenAt(snapshot int) (time.Time, bool) {
	for _, e := range d.epochs {
		if e.ID == snapshot {
			return e.At, true
		}
	}
	return time.Time{}, false
}

// capturedOnlyOf is capturedOnly's answer for a pair of snapshots, before a
// later statement is looked for.
func (d *eventDecoder) capturedOnlyOf(id, version int) *capturedCols {
	key := [2]int{id, version}
	if c, seen := d.captured[key]; seen {
		return c
	}
	d.captured[key] = nil
	at, err := d.resolver(id)
	if err != nil {
		// The snapshot of the change's time cannot be read, so which columns
		// it describes is not known.
		return nil
	}
	stamped, err := d.resolver(version)
	if err != nil {
		return nil
	}
	tm, err := stamped.Resolve(d.schema, d.table)
	if err != nil {
		return nil
	}
	known := map[string]bool{}
	if atTM, err := at.Resolve(d.schema, d.table); err == nil {
		for _, c := range atTM.Columns {
			known[strings.ToLower(c.Name)] = true
		}
	}
	only := &metadata.TableMeta{Schema: tm.Schema, Table: tm.Table}
	for _, c := range tm.Columns {
		if !known[strings.ToLower(c.Name)] {
			only.Columns = append(only.Columns, c)
		}
	}
	if len(only.Columns) == 0 {
		return nil
	}
	c := &capturedCols{
		bin:   binMemo{cols: binaryColsFromTableMeta(only), fixed: mariaDBFixedColsFromTableMeta(only), ok: true},
		enums: metadata.NewEnumLabelMapper(only),
		cols:  only.Columns,
	}
	d.captured[key] = c
	return c
}

// tableDDL is one statement on the table as schema_changes recorded it.
type tableDDL struct {
	at       time.Time // when the source ran it
	file     string
	pos      uint64
	snapshot sql.NullInt64 // the snapshot capture took for it
	text     string
}

// stampedSnapshot returns how the snapshot capture stamped on a change
// (its schema_version) describes the whole table, when that snapshot is not
// the one in effect at the change's time and the index shows it is the right
// one for the change. nil otherwise: the change is then typed by its time,
// and by capturedOnly for what that snapshot lacks.
//
// A snapshot is dated when capture takes it, a change when the source made
// it. So a change that follows an ALTER TABLE ... MODIFY in the binlog can be
// dated before the snapshot taken for that statement, and a change that
// precedes the statement can be dated in the second of that snapshot. Typed
// by its time, such a change is read with the column's type from the wrong
// side of the statement (#3837): a VARCHAR that became a BLOB is answered as
// the base64 the index stores, a TEXT that became a VARCHAR is decoded as
// base64 it never was, a reordered ENUM gets the other label.
//
// The stamped snapshot is the one capture named the change's columns with.
// It describes the table as the change saw it when both of these hold:
//
//   - The last statement on the table before the change in the binlog, if
//     there is one, has a snapshot capture took for it, and that snapshot is
//     the stamped one or an earlier one. So the stamped snapshot was taken
//     after every statement that precedes the change.
//   - No statement on the table that follows the change in the binlog had
//     run on the source when the stamped snapshot was taken. A snapshot
//     reads the source as it is at that moment, so with capture behind it
//     can already hold a later statement (#3838); and a snapshot taken by
//     hand before indexing binlog files holds every statement in them.
//
// It is asked only when a statement on the table has a snapshot between the
// two, that is, when the table's statements are why they differ. A statement
// whose place in the binlog cannot be compared with the change's (another
// naming, a PostgreSQL source) counts as following it.
func (d *eventDecoder) stampedSnapshot(ev *query.ResultRow) *capturedCols {
	if ev.SchemaVersion == 0 || ev.BinlogFile == "" {
		return nil
	}
	stamped := int(ev.SchemaVersion)
	at, ok := metadata.EpochAt(d.epochs, ev.EventTimestamp)
	if !ok || at == stamped {
		return nil
	}
	takenAt, found := d.takenAt(stamped)
	if !found {
		return nil
	}
	lo, hi := int64(min(at, stamped)), int64(max(at, stamped))
	between := false
	var last *tableDDL
	ddls := d.tableDDLs()
	for i := range ddls {
		r := &ddls[i]
		if r.snapshot.Valid && r.snapshot.Int64 > lo && r.snapshot.Int64 <= hi {
			between = true
		}
		if c, ok := compareBinlogPos(r.file, r.pos, ev.BinlogFile, ev.StartPos); ok && c <= 0 {
			if last == nil {
				last = r
			} else if c, ok := compareBinlogPos(r.file, r.pos, last.file, last.pos); ok && c > 0 {
				last = r
			}
			continue
		}
		// A snapshot's time is rounded to the second: a statement of that
		// second counts as run before it.
		if !r.at.After(takenAt) {
			return nil
		}
	}
	if !between {
		return nil
	}
	if last != nil && (!last.snapshot.Valid || last.snapshot.Int64 > int64(stamped)) {
		return nil
	}
	if c, seen := d.whole[stamped]; seen {
		return c
	}
	d.whole[stamped] = nil
	r, err := d.resolver(stamped)
	if err != nil {
		return nil
	}
	tm, err := r.Resolve(d.schema, d.table)
	if err != nil {
		return nil
	}
	c := &capturedCols{
		bin:   binMemo{cols: binaryColsFromTableMeta(tm), fixed: mariaDBFixedColsFromTableMeta(tm), ok: true},
		enums: metadata.NewEnumLabelMapper(tm),
	}
	d.whole[stamped] = c
	return c
}

// tableDDLs loads, once, the statements schema_changes holds for the table.
// An index that cannot answer has none: every change is then typed by its
// time, as before #3837.
func (d *eventDecoder) tableDDLs() []tableDDL {
	if d.ddlsLoaded {
		return d.ddls
	}
	d.ddlsLoaded = true
	rows, err := d.db.Query(`SELECT detected_at, binlog_file, binlog_pos, snapshot_id, ddl_query FROM schema_changes
		WHERE schema_name = ? AND table_name = ?`, d.schema, d.table)
	if err != nil {
		slog.Debug("schema_changes lookup failed; typing every change by the snapshot of its time",
			"schema", d.schema, "table", d.table, "err", err)
		return nil
	}
	defer rows.Close()
	var out []tableDDL
	for rows.Next() {
		var r tableDDL
		if err := rows.Scan(&r.at, &r.file, &r.pos, &r.snapshot, &r.text); err != nil {
			return nil
		}
		out = append(out, r)
	}
	if rows.Err() != nil {
		return nil
	}
	d.ddls = out
	return out
}

// compareBinlogPos orders two places in a MySQL or MariaDB binlog: negative
// when a is before b, zero when they are the same place. ok is false when the
// two files are not of one series (base.NNNNNN with the same base), so their
// order is not known.
func compareBinlogPos(aFile string, aPos uint64, bFile string, bPos uint64) (c int, ok bool) {
	aBase, aSeq, aOK := splitBinlogName(aFile)
	bBase, bSeq, bOK := splitBinlogName(bFile)
	if !aOK || !bOK || aBase != bBase {
		return 0, false
	}
	if aSeq != bSeq {
		return cmp.Compare(aSeq, bSeq), true
	}
	return cmp.Compare(aPos, bPos), true
}

func splitBinlogName(name string) (base string, seq uint64, ok bool) {
	i := strings.LastIndexByte(name, '.')
	if i <= 0 || i == len(name)-1 {
		return "", 0, false
	}
	seq, err := strconv.ParseUint(name[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return name[:i], seq, true
}

// resolver loads a snapshot once for the decoder's run. A snapshot that
// fails to load is asked for again: only capturedOnly and stampedSnapshot
// come here, once per pair of snapshots and once per snapshot.
func (d *eventDecoder) resolver(id int) (*metadata.Resolver, error) {
	if r, ok := d.resolvers[id]; ok {
		return r, nil
	}
	r, err := metadata.NewResolver(d.db, id)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, errors.New("no resolver")
	}
	d.resolvers[id] = r
	return r, nil
}

// mapEnums rewrites ENUM/SET ordinals to labels in place, per event, using the
// snapshot in effect at that event's own timestamp.
func (d *eventDecoder) mapEnums(events []query.ResultRow) {
	if len(events) == 0 || d.db == nil {
		return
	}
	for i := range events {
		if c := d.stampedSnapshot(&events[i]); c != nil {
			c.enums.MapImage(events[i].RowBefore)
			c.enums.MapImage(events[i].RowAfter)
			continue
		}
		m := d.enum.MapperAt(d.schema, d.table, events[i].EventTimestamp)
		m.MapImage(events[i].RowBefore)
		m.MapImage(events[i].RowAfter)
		if c := d.capturedOnly(&events[i]); c != nil {
			c.enums.MapImage(events[i].RowBefore)
			c.enums.MapImage(events[i].RowAfter)
		}
	}
}

// decodeBinaries reverses the storage-side base64 of BLOB/TEXT columns in
// place. Not idempotent — call it exactly once per event.
func (d *eventDecoder) decodeBinaries(events []query.ResultRow) {
	if len(events) == 0 || d.db == nil {
		return
	}
	unrendered := 0
	for i := range events {
		// Before binColsAt: the table may be one the snapshot of the change's
		// time does not have, which binColsAt counts as not typed.
		c := d.stampedSnapshot(&events[i])
		var m binMemo
		if c == nil {
			c = d.capturedOnly(&events[i])
			m = d.binColsAt(events[i].EventTimestamp, c != nil)
			if c != nil && (holdsAny(events[i].RowBefore, c.left) || holdsAny(events[i].RowAfter, c.left)) {
				d.typed = false
			}
		}
		for _, m := range []binMemo{m, capturedBin(c)} {
			decodeImageBinaries(events[i].RowBefore, m.cols)
			decodeImageBinaries(events[i].RowAfter, m.cols)
			unrendered += renderImageMariaDBFixed(events[i].RowBefore, m.fixed)
			unrendered += renderImageMariaDBFixed(events[i].RowAfter, m.fixed)
		}
	}
	if unrendered > 0 {
		slog.Warn("MariaDB UUID/INET values in the index have no correct text form (captured before this build could store them, or their schema snapshot could not be read); they are left as stored",
			"schema", d.schema, "table", d.table, "values", unrendered)
	}
}

// binColsAt returns the BLOB/TEXT column set for the snapshot epoch covering t.
// The memo check sits before NewResolver so a snapshot whose resolver fails to
// load is probed at most once, not once per row — and, since #1097, at most
// once for the whole window rather than once per page.
//
// described says the snapshot capture read the change with describes the
// columns this one does not (capturedOnly), so a table missing from this one
// is typed all the same.
func (d *eventDecoder) binColsAt(t time.Time, described bool) binMemo {
	id, ok := metadata.EpochAt(d.epochs, t)
	if !ok {
		d.typed = false
		return binMemo{} // no snapshots → no safe typing → leave values as base64
	}
	if m, seen := d.binMemo[id]; seen {
		if !m.ok && !described {
			d.typed = false
		}
		return m
	}
	var m binMemo
	if r, nerr := metadata.NewResolver(d.db, id); nerr == nil && r != nil {
		if tm, rerr := r.Resolve(d.schema, d.table); rerr == nil {
			m = binMemo{cols: binaryColsFromTableMeta(tm), fixed: mariaDBFixedColsFromTableMeta(tm), ok: true}
		}
	}
	d.binMemo[id] = m
	if !m.ok && !described {
		d.typed = false
	}
	return m
}

// holdsAny reports whether the image has a value for one of the columns.
func holdsAny(image map[string]any, columns []string) bool {
	for _, c := range columns {
		if v, ok := image[c]; ok && v != nil {
			return true
		}
	}
	return false
}

func capturedBin(c *capturedCols) binMemo {
	if c == nil {
		return binMemo{}
	}
	return c.bin
}

// renderImageMariaDBFixed turns each MariaDB UUID/INET4/INET6 value of one
// event image from its stored base64 into the server's text form, in place
// (metadata.RenderStoredMariaDBFixed). A value that is not the stored form of
// a full-width value, such as one captured before #1944, is left as it is,
// and counted in the return value so the caller can say so. No-op when fixed
// is empty or image is nil.
func renderImageMariaDBFixed(image map[string]any, fixed map[string]string) int {
	if len(fixed) == 0 || image == nil {
		return 0
	}
	unrendered := 0
	for col, dt := range fixed {
		v, ok := image[col]
		if !ok || v == nil {
			continue
		}
		out, rendered := metadata.RenderStoredMariaDBFixed(dt, v)
		image[col] = out
		if !rendered {
			unrendered++
		}
	}
	return unrendered
}

// decodeImageBinaries decodes the storage-side base64 of every BLOB/TEXT column
// in one event image, in place. No-op when binCols is empty or image is nil.
func decodeImageBinaries(image map[string]any, binCols map[string]bool) {
	if len(binCols) == 0 || image == nil {
		return
	}
	for col, binary := range binCols {
		if v, ok := image[col]; ok {
			image[col] = decodeStoredBase64(v, binary)
		}
	}
}
