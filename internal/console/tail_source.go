package console

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/views"
)

// indexTailSource is a server's tails' tailSource: its index, through the
// connection b holds, and the copy's files, through the console's memo of
// their footers.
//
// What a table's tail starts from is the window the refresh would fold next,
// read by the same rules the port uses to say a table is unchanged since its
// snapshot (copyUnchanged, #2085): a tail that misses a change is worse than
// no tail. Fill applies its lookups and its checks of the index in its order;
// a schema change, a loss in capture and a change of source server are
// Broken's, asked at every refresh, since they can happen after a tail was
// built. Two of copyUnchanged's rules are not applied, on purpose: the
// capture watermark (this process does not read the source, so a gap in
// capture that the index does not record is not seen, an accepted risk of
// #2369), and its GTID-mode rule, which serves the watermark's comparison
// with the source.
type indexTailSource struct {
	s        *Server
	b        *bundle
	pageSize int
	// captures says whether capture records a table (nil: every table);
	// capturesUnknown that this process cannot tell, and then no table has
	// a tail: a table capture does not record has no events, and its tail
	// would claim a copy as current as the index.
	captures        func(schema, table string) bool
	capturesUnknown bool
	// capturesKey is the server's setting captures was made from
	// (tailCapturesKey): a keeper is kept for a new bundle only while it is
	// the same.
	capturesKey string

	// schemaMu guards schema and schemaID: the resolver this source loaded
	// itself, for a bundle that has none (indexSchema).
	schemaMu sync.Mutex
	schema   *metadata.Resolver
	schemaID int
}

// tailPageSize is how many events one read of the index returns.
const tailPageSize = 5000

// newIndexTailSource gives no table a tail until capturing says which tables
// capture records: forgetting it must not vouch for tables it never does.
func newIndexTailSource(s *Server, b *bundle) *indexTailSource {
	return &indexTailSource{s: s, b: b, pageSize: tailPageSize, capturesUnknown: true}
}

// capturing says which tables capture records (nil: every table).
func (x *indexTailSource) capturing(captures func(schema, table string) bool) *indexTailSource {
	x.captures, x.capturesUnknown = captures, false
	return x
}

// Newest reads the newest event of the index. An index `bintrail index` also
// wrote has none for the tails: its ids are not its order in the binary log.
func (x *indexTailSource) Newest(ctx context.Context) (tailMark, error) {
	if indexBackfilled(ctx, x.b.db) {
		return tailMark{}, nil
	}
	var m tailMark
	var file sql.NullString
	var pos sql.NullInt64
	err := x.b.db.QueryRowContext(ctx,
		`SELECT event_id, binlog_file, start_pos, event_timestamp FROM binlog_events FORCE INDEX (PRIMARY) ORDER BY event_id DESC LIMIT 1`).
		Scan(&m.ID, &file, &pos, &m.At)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return tailMark{}, nil
	case err != nil:
		return tailMark{}, fmt.Errorf("read the newest event of the index: %w", err)
	}
	m.Pos = query.BinlogPos{File: file.String}
	if pos.Valid && pos.Int64 >= 0 {
		m.Pos.Pos = uint64(pos.Int64)
	}
	m.At = m.At.UTC()
	return m, nil
}

// Holds reads m's event back by id.
func (x *indexTailSource) Holds(ctx context.Context, m tailMark) (bool, error) {
	var file sql.NullString
	var pos sql.NullInt64
	err := x.b.db.QueryRowContext(ctx, `SELECT binlog_file, start_pos FROM binlog_events WHERE event_id = ?`, m.ID).Scan(&file, &pos)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("read event %d of the index: %w", m.ID, err)
	}
	return file.String == m.Pos.File && pos.Valid && pos.Int64 >= 0 && uint64(pos.Int64) == m.Pos.Pos, nil
}

// decodingTail decodes each page as the refresh does before folding it.
type decodingTail struct {
	*reconstruct.Tail
	decode func([]query.ResultRow)
}

func (d decodingTail) Apply(page []query.ResultRow) error {
	d.decode(page)
	return d.Tail.Apply(page)
}

// startCut is Start's first checks, in its order: why t cannot have a tail
// before its definition is read ("" when it may), and the cut of its files
// when that is the reason. One function, so snapshotUnanchored decides as
// Start does.
func (x *indexTailSource) startCut(t views.BaselineTable) (copyCut, string) {
	name := t.Schema + "." + t.Table
	if x.capturesUnknown {
		return copyCut{}, "which tables capture records is not known here"
	}
	if x.captures != nil && !x.captures(t.Schema, t.Table) {
		return copyCut{}, name + " is outside what capture records"
	}
	cut := copyCutOf(t, x.s.copyCuts.footer)
	return cut, cut.refusal
}

// snapshotUnanchored says Start refuses t's tail because its snapshot does
// not record its binlog position (#3215): its files say nothing a tail could
// start from, as on a backup converted from a dump that could not read the
// position.
func (x *indexTailSource) snapshotUnanchored(t views.BaselineTable) bool {
	cut, why := x.startCut(t)
	return why != "" && cut.unanchored
}

// Start builds t's tail from the footer of the file its view reads first
// (the table's definition) and the schema snapshot (its key, which must be
// the definition's: a snapshot loaded before the key changed would drop
// published rows by a part of it).
func (x *indexTailSource) Start(ctx context.Context, t views.BaselineTable) (tailTable, string, error) {
	name := t.Schema + "." + t.Table
	cut, why := x.startCut(t)
	if why != "" {
		return nil, why, nil
	}
	md, err := x.s.copyCuts.footer(t.Path)
	if err != nil {
		return nil, fmt.Sprintf("the snapshot file of %s could not be read: %v", name, err), nil
	}
	resolver, why, err := x.indexSchema(ctx, name)
	if err != nil || why != "" {
		return nil, why, err
	}
	tm, err := resolver.Resolve(t.Schema, t.Table)
	if err != nil {
		return nil, fmt.Sprintf("%s could not be found in the index's schema snapshot: %v", name, err), nil
	}
	pk := tm.PKColumnMetas()
	if !samePrimaryKey(md.CreateTableSQL, pk) {
		return nil, fmt.Sprintf("the key of %s in the index's schema snapshot is not the key of its copy", name), nil
	}
	tail, err := reconstruct.NewTail(t.Schema, t.Table, md.CreateTableSQL, t.Path, pk)
	if err != nil {
		var r *reconstruct.TailRefusal
		if errors.As(err, &r) {
			return nil, r.Reason, nil
		}
		return nil, "", err
	}
	// A cascading key the footer may not hold (#3757): capture's record of
	// the source's foreign keys. Last, once every other rule passed.
	cascades, cascadesKnown, err := cascadeRecord(ctx, x.b.db, cut.sourceRead)
	if err != nil {
		return nil, "", err
	}
	if why := cascadeRefusal(cascades, cascadesKnown, t.Schema, t.Table, cut.sourceRead); why != "" {
		return nil, why, nil
	}
	// Of two changes of one key the tail keeps the one indexed last, also
	// when Fill reads its window by position (a full read's file, an older
	// build's): the keeper builds tails only on an index a stream alone
	// wrote (Newest has no mark on any other), where ids are the order
	// capture read the changes in, and on one server the order of the binary
	// log. Behind a cluster address the position of a change from a node
	// numbered higher sorts after every later change from another (#3497).
	tail.OrderByID()
	return decodingTail{tail, reconstruct.NewTailDecoder(x.b.db, t.Schema, t.Table, resolver)}, "", nil
}

// indexSchema is the schema snapshot a tail reads name's key from, or why
// there is none, or the error that kept it from being read.
//
// A bundle that loaded its resolver when it was opened (watch) keeps it. One
// that has none reads the newest snapshot here: a bundle whose index is
// opened lazily (the router, Config.LazyIndex) never loads one, and one
// opened before the index had a snapshot (a server just added to watch)
// would otherwise refuse every tail until a restart. It is read again only
// when a newer snapshot appears, so a table added since is found and an
// unchanged snapshot costs one query. A snapshot that cannot be read is an
// error, not a refusal: the keeper keeps a tail it already has and asks
// again at the next statement, where a refusal would stand until the copy's
// next snapshot.
func (x *indexTailSource) indexSchema(ctx context.Context, name string) (*metadata.Resolver, string, error) {
	none := "the index has no schema snapshot to read " + name + "'s key from"
	if x.b.resolver != nil {
		return x.b.resolver, "", nil
	}
	x.schemaMu.Lock()
	defer x.schemaMu.Unlock()
	var id int
	if err := x.b.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&id); err != nil {
		return nil, "", fmt.Errorf("read the newest schema snapshot of the index for %s's key: %w", name, err)
	}
	if id == 0 {
		return nil, none, nil
	}
	if x.schema == nil || id != x.schemaID {
		r, err := metadata.NewResolver(x.b.db, id)
		if err != nil {
			return nil, "", fmt.Errorf("read schema snapshot %d of the index for %s's key: %w", id, name, err)
		}
		x.schema, x.schemaID = r, id
	}
	return x.schema, "", nil
}

// Fill reads t's events after its cut up to upTo, a page at a time, then
// rules out what would make them incomplete. The order is copyUnchanged's:
// the lookups first, the index's record of itself after, partitions and
// archives last, so a partition rotated away while the lookups ran is seen.
func (x *indexTailSource) Fill(ctx context.Context, t views.BaselineTable, upTo uint64, page func([]query.ResultRow) error) (string, error) {
	db := x.b.db
	name := t.Schema + "." + t.Table
	cut := x.s.tailLookupCut(t)
	if cut.refusal != "" {
		return cut.refusal, nil
	}
	if cut.cutEventID > 0 {
		return x.fillByID(ctx, t, cut, upTo, page)
	}
	// A loss in capture is Broken's, asked before any tail is built and at
	// every refresh after.
	since, why, err := copyLookupSince(ctx, db, t, cut)
	if err != nil {
		return "", err
	}
	if why != "" {
		return why, nil
	}
	floor := copyTimeFloor(since)
	// The id floor: the table's last folded event, or, over a full read, the
	// event mark it read before the dump started: every event indexed up to
	// it is in the dump. On one server those events also sit before the
	// read's position; behind a cluster address a change read from a node
	// that numbers its files higher sorts after it however old it is, and
	// laid over the read it brought back a row deleted before it (#3497).
	idFloor := cut.lastEventID
	if !cut.folded && cut.mark.ID > idFloor {
		idFloor = cut.mark.ID
	}
	// The window, as the refresh reads it.
	if err := x.pages(ctx, query.Options{Schema: t.Schema, Table: t.Table,
		Since: &since, SincePos: &cut.anchor, SinceEventID: idFloor}.SearchesBelowItsOwnFloor(), upTo, page); err != nil {
		return "", err
	}
	// And the hours below its time floor, where a statement that began long
	// before the snapshot and committed after it sits (copyUnchanged says
	// why). On an index only a stream wrote, one row says whether to look.
	search := indexBackfilled(ctx, db)
	if !search {
		newest, found, err := newestEventOlderThan(ctx, db, floor)
		if err != nil {
			return "", err
		}
		search = found && cut.anchor.AtOrBefore(newest)
	}
	if search {
		if err := x.pages(ctx, query.Options{Schema: t.Schema, Table: t.Table,
			Until: &floor, SincePos: &cut.anchor, SinceEventID: idFloor}, upTo, page); err != nil {
			return "", err
		}
	}
	if why, err := numberingStartedOver(ctx, db, []views.BaselineTable{t}, []copyCut{cut}); err != nil {
		return "", err
	} else if why != "" {
		return why, nil
	}
	changedServer, err := serverChangesSince(ctx, db, floor, false)
	if err != nil {
		return "", err
	}
	if changedServer > 0 {
		return "the source server's identity changed since the snapshot of " + name, nil
	}
	parts, err := status.LoadPartitionStats(ctx, db, x.b.dbName)
	if err != nil {
		return "", fmt.Errorf("read the index's partitions: %w", err)
	}
	if lacks, err := indexMayLackSince(ctx, db, x.b.dbName, parts, floor, since, []query.BinlogPos{cut.anchor}); err != nil {
		return "", err
	} else if lacks {
		return "the index no longer holds every change since the snapshot of " + name + " (older partitions were rotated out, or the index began after the snapshot)", nil
	}
	archives, present, err := query.LoadArchivesWrittenSince(ctx, db, since)
	if err != nil {
		return "", fmt.Errorf("read the index's archives: %w", err)
	}
	if !present {
		return "the index keeps no record of its archives", nil
	}
	if n := archives.MayHoldAfter(since, cut.anchor); n > 0 {
		return fmt.Sprintf("%d archive(s) of older hours may hold changes of %s since its snapshot", n, name), nil
	}
	return "", nil
}

// fillByID is Fill for a table whose snapshot was cut by id (copyCut.
// cutEventID, #3497): the window is the table's events with an id above the
// cut's, whichever server of a cluster capture read them from. By position,
// a cut taken on one server dropped every change capture read from another
// that numbers its binlog files lower, and the tail kept, of two changes of
// one row, the one from the server numbered higher: the port answered an old
// value as the current one.
//
// Its checks are Fill's, by id where Fill compares positions. The two lookups
// (the window, and the hours below its time floor) read ids, and the one-row
// proof that the second is not needed compares ids. The archives are counted
// by their highest id. The binlog numbering check is not asked: a window by
// id hides nothing when a numbering starts over, as for the refresh's own
// window by id. In its place, the ids must still name what the snapshot
// recorded (reconstruct.CutIDsStillName, the refresh's rule): an index created
// again, or a restarted capture's cleanup that deleted the mark's event,
// refuses the tail, as the numbering check refused it before.
func (x *indexTailSource) fillByID(ctx context.Context, t views.BaselineTable, cut copyCut, upTo uint64, page func([]query.ResultRow) error) (string, error) {
	db := x.b.db
	name := t.Schema + "." + t.Table
	cut.readByID = true
	if indexBackfilled(ctx, db) {
		// Not reached while the keeper reads a stream's index (Newest has
		// no mark on any other), but the order of ids is this read's premise.
		return "`bintrail index` also wrote into the index, so the order of its event ids is not the order changes of " + name + " were captured in", nil
	}
	still, gone, err := reconstruct.CutIDsStillName(ctx, db, &cut.mark, cut.cutEventID)
	switch {
	case err != nil:
		return "", err
	case !still:
		return "the index no longer holds the events the snapshot of " + name + " was cut at (it was created again?)", nil
	case gone:
		return "the event the snapshot of " + name + " was cut at was deleted while older ones remain (a restarted capture's cleanup), so changes it holds are indexed again after it", nil
	}
	since, why, err := copyLookupSince(ctx, db, t, cut)
	if err != nil {
		return "", err
	}
	if why != "" {
		return why, nil
	}
	floor := copyTimeFloor(since)
	if err := x.pages(ctx, query.Options{Schema: t.Schema, Table: t.Table,
		Since: &since, SincePos: &cut.anchor, SinceEventID: cut.cutEventID, ByEventID: true, UntilEventID: upTo}.SearchesBelowItsOwnFloor(), upTo, page); err != nil {
		return "", err
	}
	newest, found, err := newestEventIDOlderThan(ctx, db, floor)
	if err != nil {
		return "", err
	}
	if found && newest > cut.cutEventID {
		if err := x.pages(ctx, query.Options{Schema: t.Schema, Table: t.Table,
			Until: &floor, SincePos: &cut.anchor, SinceEventID: cut.cutEventID, ByEventID: true, UntilEventID: upTo}, upTo, page); err != nil {
			return "", err
		}
	}
	// A move between nodes of one cluster is not counted (#3586): this
	// window is read by id.
	changedServer, err := serverChangesSince(ctx, db, floor, true)
	if err != nil {
		return "", err
	}
	if changedServer > 0 {
		return "the source server's identity changed since the snapshot of " + name, nil
	}
	parts, err := status.LoadPartitionStats(ctx, db, x.b.dbName)
	if err != nil {
		return "", fmt.Errorf("read the index's partitions: %w", err)
	}
	if lacks, err := indexMayLackSince(ctx, db, x.b.dbName, parts, floor, since, []query.BinlogPos{cut.anchor}); err != nil {
		return "", err
	} else if lacks {
		return "the index no longer holds every change since the snapshot of " + name + " (older partitions were rotated out, or the index began after the snapshot)", nil
	}
	archives, present, err := query.LoadArchivesWrittenSince(ctx, db, since)
	if err != nil {
		return "", fmt.Errorf("read the index's archives: %w", err)
	}
	if !present {
		return "the index keeps no record of its archives", nil
	}
	if n := archives.MayHoldAfterID(since, cut.cutEventID); n > 0 {
		return fmt.Sprintf("%d archive(s) of older hours may hold changes of %s since its snapshot", n, name), nil
	}
	return "", nil
}

// pages runs opts a page at a time, by the (time, id) cursor the engine
// pages with, handing page the events up to upTo. Bounded by upTo, the
// cursor cannot skip an event: one indexed later than the read began is past
// upTo whatever its time.
func (x *indexTailSource) pages(ctx context.Context, opts query.Options, upTo uint64, page func([]query.ResultRow) error) error {
	opts.Limit = x.pageSize
	for {
		rows, err := x.b.engine.Fetch(ctx, opts)
		if err != nil {
			return fmt.Errorf("read the changes of %s.%s: %w", opts.Schema, opts.Table, err)
		}
		kept := rows[:0:0]
		for _, r := range rows {
			if r.EventID <= upTo {
				kept = append(kept, r)
			}
		}
		if len(kept) > 0 {
			if err := page(kept); err != nil {
				return err
			}
		}
		if len(rows) < x.pageSize {
			return nil
		}
		last := rows[len(rows)-1]
		opts.AfterEvent = &query.EventCursor{Timestamp: last.EventTimestamp, EventID: last.EventID}
	}
}

// Since reads the events of tables with ids in (from, upTo], in id order.
func (x *indexTailSource) Since(ctx context.Context, tables []views.BaselineTable, from, upTo uint64, page func([]query.ResultRow) error) error {
	refs := make([]query.SchemaTable, len(tables))
	for i, t := range tables {
		refs[i] = query.SchemaTable{Schema: t.Schema, Table: t.Table}
	}
	for from < upTo {
		rows, err := query.FetchEventRange(ctx, x.b.db, refs, from, upTo, x.pageSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		if err := page(rows); err != nil {
			return err
		}
		if len(rows) < x.pageSize {
			return nil
		}
		from = rows[len(rows)-1].EventID
	}
	return nil
}

// BaseFile names t's base file by what the file system says of it: its
// device, inode, size and time of last write, which two names of one file
// (a hard link) share and a file written again does not. "" when it cannot
// be read (a file gone, an S3 copy, a system without inodes).
func (x *indexTailSource) BaseFile(t views.BaselineTable) string {
	return baseFileID(t.Path)
}

func baseFileID(path string) string {
	if path == "" {
		return ""
	}
	fi, err := os.Stat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return ""
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%d:%d:%d:%d", uint64(st.Dev), uint64(st.Ino), fi.Size(), fi.ModTime().UnixNano())
}

// Cut reads where Fill starts t's window: its cut's anchor and last event id.
func (x *indexTailSource) Cut(t views.BaselineTable) (tailFloor, string) {
	cut := x.s.tailLookupCut(t)
	if cut.refusal != "" {
		return tailFloor{}, cut.refusal
	}
	return tailFloor{anchor: cut.anchor, lastEventID: cut.lastEventID, cutID: cut.cutEventID}, ""
}

// Broken says why each table's tail cannot go on, asked at every refresh:
// a schema change placed after its cut (as copyUnchanged places them, and for
// a cut by id also by the cut's DDL mark: tail_ddl_byid.go), a
// loss in capture recorded since its rows were read from the source, or a
// change of the source server since (for a cut by id, not a move between
// nodes of one cluster: serverChangesSince). What Fill ruled out once can
// happen after the tail was built.
func (x *indexTailSource) Broken(ctx context.Context, tables []views.BaselineTable) (map[string]string, error) {
	cuts := make([]copyCut, len(tables))
	var oldest query.BinlogPos
	var read time.Time
	any := false
	// byID: a cut by id among them, and markID the lowest DDL mark of those
	// (loadDDLAfterOrAbove). byPos: a cut by position among them.
	byID, byPos, markID := false, false, uint64(0)
	for i, t := range tables {
		cuts[i] = copyCutOf(t, x.s.copyCuts.footer)
		if cuts[i].refusal != "" {
			continue // no tail: Start refuses it
		}
		if cuts[i].cutEventID > 0 {
			if !byID || cuts[i].ddlMarkID < markID {
				markID = cuts[i].ddlMarkID
			}
			byID = true
		} else {
			byPos = true
		}
		if !any || cuts[i].anchor.AtOrBefore(oldest) {
			oldest = cuts[i].anchor
		}
		if !any || cuts[i].sourceRead.Before(read) {
			read = cuts[i].sourceRead
		}
		any = true
	}
	if !any {
		return nil, nil
	}
	st, err := status.LoadStreamState(ctx, x.b.db)
	if err != nil {
		return nil, fmt.Errorf("read the capture's state: %w", err)
	}
	// The changes of server a tail cannot go on across: every one for a tail
	// read by position, and for one read by id every one but a move between
	// nodes of one cluster (#3586). Each asked only when such a tail is here.
	var changedServer, changedServerByID int
	if byPos {
		if changedServer, err = serverChangesSince(ctx, x.b.db, read, false); err != nil {
			return nil, err
		}
	}
	if byID {
		if changedServerByID, err = serverChangesSince(ctx, x.b.db, read, true); err != nil {
			return nil, err
		}
	}
	var ddl []tailDDLRow
	var complete bool
	if byID {
		ddl, complete, err = loadDDLAfterOrAbove(ctx, x.b.db, oldest, markID)
	} else {
		var rows []ddlRow
		rows, complete, err = loadDDLAfter(ctx, x.b.db, oldest)
		for _, r := range rows {
			ddl = append(ddl, tailDDLRow{ddlRow: r})
		}
	}
	if err != nil {
		return nil, fmt.Errorf("read the schema changes: %w", err)
	}
	// One read of capture's foreign keys for every table followed (#3757):
	// this runs under the keeper's lock, so never one read per table.
	reads := make([]time.Time, 0, len(cuts))
	for i := range cuts {
		if cuts[i].refusal == "" {
			reads = append(reads, cuts[i].sourceRead)
		}
	}
	cascades, cascadesKnown, err := cascadeRecord(ctx, x.b.db, reads...)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for i, t := range tables {
		if cuts[i].refusal != "" {
			continue
		}
		key := tailKey(t.Schema, t.Table)
		// The check Start makes (#3757), again here: a schema change since
		// the cut already breaks a tail below, and this one holds for a key
		// recorded before the cut and after the copy's last read.
		if why := cascadeRefusal(cascades, cascadesKnown, t.Schema, t.Table, cuts[i].sourceRead); why != "" {
			out[key] = why
			continue
		}
		switch {
		case !complete:
			out[key] = "too many schema changes since the snapshot to check each one"
			continue
		case cuts[i].cutEventID == 0 && changedServer > 0, cuts[i].cutEventID > 0 && changedServerByID > 0:
			out[key] = "the source server's identity changed since the snapshot"
			continue
		}
		if why := tableTailCaptureLoss(st, cuts[i].sourceRead, t.Schema, t.Table); why != "" {
			out[key] = why
			continue
		}
		for _, r := range ddl {
			if ddlTouchesCut(r, t.Schema, t.Table, cuts[i]) {
				out[key] = fmt.Sprintf("%s.%s had a schema change since its snapshot", t.Schema, t.Table)
				break
			}
		}
	}
	return out, nil
}

// samePrimaryKey says whether pk names the columns of the PRIMARY KEY
// createTableSQL declares (MySQL compares column names without case). As
// sets: the snapshot lists a key in its columns' order, and so does
// event.BuildPKValues, which the tail splits its keys by, while the
// definition lists it in the key's own. One it cannot read is not the same.
func samePrimaryKey(createTableSQL string, pk []metadata.ColumnMeta) bool {
	m := primaryKeyRE.FindStringSubmatch(createTableSQL)
	if m == nil {
		return false
	}
	parts := strings.Split(m[1], ",")
	if len(parts) != len(pk) {
		return false
	}
	want := map[string]bool{}
	for _, c := range pk {
		want[strings.ToLower(c.Name)] = true
	}
	for _, p := range parts {
		name := strings.TrimSpace(p)
		if len(name) < 2 || name[0] != '`' || name[len(name)-1] != '`' {
			return false
		}
		key := strings.ToLower(strings.ReplaceAll(name[1:len(name)-1], "``", "`"))
		if !want[key] {
			return false
		}
		delete(want, key)
	}
	return true
}

// primaryKeyRE is the column list of a CREATE TABLE's PRIMARY KEY, as SHOW
// CREATE TABLE prints it: backquoted names. A key with a prefix length (the
// first bytes of a VARBINARY or a BLOB) does not match, and a list it cannot
// read refuses the tail.
var primaryKeyRE = regexp.MustCompile("(?i)PRIMARY KEY \\(((?:`(?:[^`]|``)*`\\s*,?\\s*)+)\\)")

var _ tailSource = (*indexTailSource)(nil)

// tailCaptureLoss is captureLossSince without its GTID rule, which is there
// to compare a watermark with the source: a tail compares nothing with the
// source, so a capture in position mode has one too. A loss on record since
// the table's rows were last read from the source, or a record that cannot
// be read, still refuses. So does a loss an operator acknowledged: the
// acknowledgement is beside the record (GapAckedAt), not in place of it.
//
// It asks about every table at once: any dropped event since sourceRead
// refuses. One table's tail asks tableTailCaptureLoss.
func tailCaptureLoss(st *status.StreamStateInfo, sourceRead time.Time) string {
	return tailCaptureLossOver(st, sourceRead, nil)
}

// tableTailCaptureLoss is tailCaptureLoss for the tail of one table (#3621):
// of the events capture dropped, only those that may be schema.table's refuse
// (skipCoversTable). A table capture leaves out (no primary key, a column of
// an extension type) has every one of its changes counted in the ledger, and
// those say nothing of the other tables' tails, which lose nothing by them.
// A binlog gap, and a record that cannot be read, are of every table.
func tableTailCaptureLoss(st *status.StreamStateInfo, sourceRead time.Time, schema, table string) string {
	return tailCaptureLossOver(st, sourceRead, func(sk status.CaptureSkipStat) bool {
		return skipCoversTable(sk, schema, table)
	})
}

// tailCaptureLossOver is the rule of both: covers says which entries of the
// ledger of dropped events count (nil: all of them).
func tailCaptureLossOver(st *status.StreamStateInfo, sourceRead time.Time, covers func(status.CaptureSkipStat) bool) string {
	switch {
	case st == nil:
		return "the index has no live capture on record"
	case !st.GapColumnsPresent:
		return "the index predates the capture's record of lost events"
	case st.GapLostAt.Valid && !st.GapLostAt.Time.Before(sourceRead):
		return "capture lost events to a binlog gap since the snapshot"
	}
	skips, readable := st.ParseCaptureSkips()
	if !readable {
		return "the capture's record of dropped events is not readable"
	}
	for _, sk := range skips {
		if covers != nil && !covers(sk) {
			continue
		}
		if sk.Count > 0 && (sk.LastAt.IsZero() || !sk.LastAt.Before(sourceRead)) {
			return "capture dropped events since the snapshot"
		}
	}
	return ""
}

// skipCoversTable says whether one entry of the capture's ledger of dropped
// events (stream_state.capture_skips) may hold a dropped event of
// schema.table: it names the table, or it does not say which tables it is
// about. That is an entry with no list (a ledger from before the list, or a
// reason that is of no one table: a statement-format change, a previous
// ledger that could not be read) and one whose list is cut short
// (parser.MaxLedgerTables names, or a count from before the list).
//
// Names are compared as metadata.IdentEqualFold compares identifiers:
// without case, and with the Turkish dotted İ and dotless ı as i, which
// strings.EqualFold keeps apart from it. The ledger has the names as the
// binary log spells them and the copy as the source's information_schema
// does, and a server that compares table names without case
// (lower_case_table_names 2) need not spell both alike. Folding more than
// the server does is the safe side here: on one that tells t from T, a drop
// of one also refuses the other's tail. More refused, never a tail over a
// dropped event.
//
// An entry dates only its newest drop, of whichever table it names, so a
// table named beside a newer drop of another is refused as well.
func skipCoversTable(sk status.CaptureSkipStat, schema, table string) bool {
	if len(sk.Tables) == 0 || sk.TablesTruncated {
		return true
	}
	name := schema + "." + table
	for _, t := range sk.Tables {
		if metadata.IdentEqualFold(t, name) {
			return true
		}
	}
	return false
}
