package console

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/views"
)

// The tails of one server's tables (#2369): what keeps each table's tail
// (reconstruct.Tail) current with the index, so a statement on the copy reads
// what capture has indexed, not only what the last refresh published.
//
// One cursor for the whole server: every refresh first reads the newest event
// the index holds, then folds every event up to it and none past it. That
// order is what makes the instant reported for a tail ("through") the time of
// an event every tail has folded, so the number can only err old. And the
// cursor is an event id, never a time: a transaction that commits late
// carries an early time and a late id, and a time floor that moves forward
// would skip it.
//
// A tail only advances. When a refresh publishes a newer cut of a table, its
// tail is pruned to that cut, to shrink it (#2483): an advancing tail holds
// every change after its older cut up to the cursor, so dropping the keys
// whose last change the newer cut already holds leaves exactly what a rebuild
// from the newer cut would read, with no read of the index and no wait. That
// holds only while the cursor stands at or past the newer cut, which is not a
// given: a dump's cut is where the source stood when it was read, and capture
// may still be behind it; a refresh's cut ends after its last event, which is
// past where that event starts (its last event id says it then). So pruneTo
// checks it (reachedFloor), with every other condition the argument needs, and the
// tail is rebuilt from the cut when one fails; a tail built over a cut the
// cursor has not reached folds, as it advances, only the changes after that
// cut (tailFloor.admits), as its first read did. A tail that grows past its
// budget stops advancing (frozen) and goes on serving what it holds, with its
// own older instant, until the next published cut rebuilds it; a frozen tail
// is never laid over a newer cut, whose rows may be newer than its own.
//
// A statement never waits for a tail to be built (#2483): a table with none
// (new, frozen, refused, or one whose newer cut could not be pruned to) is
// built in the background, one build per table at a time, and the statement
// goes on without it. Until the build is in, the old tail stands for the
// newer cut when it holds every change after it (standsFor: every condition
// a prune needs, short of the prune itself); else the table is read with no
// tail. A build reads the index without the keeper's lock, up to the
// cursor as it stood when it started; it then folds, the same way advance
// does, what the cursor passed since, and is installed under the lock, in
// the same hold that finds it caught up with the cursor, and only while it
// is still wanted:
// for the cut it was started for, with the tails it would join not forgotten
// since (an index rebuilt, a numbering started again) and the keeper not
// replaced (endBuild marks it dead in each of these). A build that
// fails reading the index or runs out of time is tried again later
// (retryMin, doubling to retryMax) rather than refusing the table until its
// next cut; at most maxBuilds read the index at once, which capture writes
// to.
//
// Events are read and folded a page at a time, so the memory a refresh takes
// is a page and the tails, never the backlog since the last statement.

// tailSlowUpdate is how long an update of the tails takes for its line, with
// the time of each step, to be said without debug logs.
const tailSlowUpdate = 10 * time.Second

// tailMark is the newest event of an index: its id, where it sits in the
// source's binary log, and when the source ran it.
type tailMark struct {
	ID  uint64
	Pos query.BinlogPos
	At  time.Time
}

// tailSource is what the tails of one server read: its index, and the copy's
// files.
type tailSource interface {
	// Newest is the newest event the index holds; ID 0 when it holds none.
	Newest(ctx context.Context) (tailMark, error)
	// Holds says whether the index still holds m's event where m says: an
	// index rebuilt since gives its ids to other events.
	Holds(ctx context.Context, m tailMark) (bool, error)
	// Start builds t's empty tail, or says why t has none.
	Start(ctx context.Context, t views.BaselineTable) (tailTable, string, error)
	// Fill hands page t's events after its published cut with an id up to
	// upTo, a page at a time, or says why they cannot be read completely. An
	// error from page stops it and is returned.
	Fill(ctx context.Context, t views.BaselineTable, upTo uint64, page func([]query.ResultRow) error) (string, error)
	// Since hands page the events of tables with from < id <= upTo, a page
	// at a time, in id order.
	Since(ctx context.Context, tables []views.BaselineTable, from, upTo uint64, page func([]query.ResultRow) error) error
	// Cut is where the read of t's window starts, as Fill reads it: the
	// position of its published cut and the last event id it records (0:
	// none), or why that cannot be read.
	Cut(t views.BaselineTable) (tailFloor, string)
	// BaseFile names the file t's view reads first (t.Path, its base) as a
	// file, not as a name: the same for two names of one file, different for
	// a file written again, "" when it cannot be told. A refresh links the
	// base of a table into its new snapshot directory, so the name changes
	// at every refresh and the file does not.
	BaseFile(t views.BaselineTable) string
	// Broken says, by tailKey, why a table's tail cannot go on, asked at
	// every refresh (its definition changed after its cut, capture lost
	// events since). Tables it leaves out can.
	Broken(ctx context.Context, tables []views.BaselineTable) (map[string]string, error)
}

// tailFloor is where the read of a table's changes after its published cut
// starts: events whose start position is at or after anchor and, when
// lastEventID is not 0, whose id is above it (query.Options.SincePos and
// SinceEventID).
type tailFloor struct {
	anchor      query.BinlogPos
	lastEventID uint64
	// reachID, when not 0, is an event id the cursor at or past which has
	// folded every change the cut holds, though the cut records no last
	// event id of its own (reachedFloor). Only a PostgreSQL source sets it
	// (pg_run_cut.go); it does not bound the read the way lastEventID does.
	reachID uint64
	// cutID, when not 0, is the published cut by id (copyCut.cutEventID,
	// #3497): the window is the events with an id above it, and anchor and
	// lastEventID bound nothing. Behind a cluster address each server numbers
	// its own binlog files, so a position on one says nothing about a change
	// read from another; the ids are the order one capture indexed them in.
	// Never set for a PostgreSQL source.
	cutID uint64
}

// tailTable is a reconstruct.Tail as the keeper drives it.
type tailTable interface {
	Apply(page []query.ResultRow) error
	PruneThrough(anchor query.BinlogPos, afterID uint64) (int, error)
	Keys() int
	// Bytes is an estimate of the heap the tail holds (#2494).
	Bytes() int64
	WriteFile(path string) (int64, error)
	// WriteDelta writes only the keys changed since the last file (#2495).
	WriteDelta(path string) (int64, error)
	PKColumns() []string
}

var _ tailTable = (*reconstruct.Tail)(nil)

// tailView is what a statement reads of one table's tail: the files to lay
// over its published state, a chain read oldest first (none when nothing
// changed since its cut), its key, and the instant both together are indexed
// through.
type tailView struct {
	Paths   []string
	PK      []string
	Through time.Time
	// ThroughID is the id of the index's event the view holds every event
	// through (#2556): the keeper's cursor when it was written; 0 = unknown.
	ThroughID uint64
}

// tailKey names a table among a server's tails. Exact: on a source with
// lower_case_table_names=0, Orders and orders are two tables, and the index
// and the copy both keep a name as the source stores it.
func tailKey(schema, table string) string {
	return schema + "\x00" + table
}

// tailCutOf identifies the published files a table's view reads: a newer cut
// is a new file at the end of them.
func tailCutOf(t views.BaselineTable) string {
	cut := t.Path
	if n := len(t.DeltaFiles); n > 0 {
		cut += "\x00" + t.DeltaFiles[n-1].Upserts
	}
	return cut
}

// tailEntry is one table's tail and what the keeper knows of it.
type tailEntry struct {
	table views.BaselineTable
	cut   string
	// from is where the read the tail holds started (nil: not on record, and
	// the tail is never pruned). Set when the tail is built or pruned, never
	// when it is only kept standing for a newer cut: it still holds what it
	// read from its older one.
	from *tailFloor
	// base is the source's BaseFile of the base file the tail was built
	// against ("" not known): a newer cut whose base is that same file under
	// another name may be pruned to (standsFor).
	base    string
	tail    tailTable
	refused string
	frozen  bool
	// frozenWhy is which budget froze it, for the refusal it becomes when
	// it is installed over its budget (install).
	frozenWhy string
	// roomNeed is, for a tail refused for want of room in the bytes budget
	// on a keeper that retries (roomRetry), the bytes it held then, and
	// refusedAt when (#3392); 0 for any other refusal, which stands until
	// the table's next cut.
	roomNeed  int64
	refusedAt time.Time
	dirty     bool
	used      time.Time
	// segs is the newest version written, a chain of files oldest first: a
	// whole tail, then the keys changed in each later write (#2495) or in
	// several of them, once merged (#3743). None
	// before the first, or while the tail holds nothing. through is the
	// instant it is indexed through, and throughID the id of the index's
	// event it holds every event through (#2556; 0 = unknown).
	segs      []string
	through   time.Time
	throughID uint64
	// segRows is how many rows the chain's files hold together: past
	// tailMergeRatio times the tail's keys, its files are mostly keys a
	// newer file overrides, and the next write is whole.
	segRows int64
	// fileCut is the published cut the chain's first file was written over:
	// a version is laid only over the copy it was written for, and a chain
	// goes on only over that copy (a prune drops keys an older file still
	// carries, reconstruct.Tail.WriteDelta).
	fileCut string
	// segInfo is what is remembered of each file of segs, for a tail that
	// can merge its files (tail_chain_merge.go); nil for any other.
	segInfo map[string]chainSegment
	// pgFile is, for a PostgreSQL tail only, the identity (baseFileID) of the
	// file it was built over; "" for any other tail, or when it could not be
	// read (pg_run_cut.go, pgSameFloorStands). Not moved by a prune: a newer
	// file is another file, and a tail pruned to one is built again the next
	// time it meets a cut at the same floor, as before.
	pgFile string
	// pgPruned is, for a PostgreSQL tail, how many leading files of segs are
	// from before its last prune: no merge takes them in.
	pgPruned int
	// old are the earlier versions, kept while a statement may still read
	// them.
	old []tailOldFile
}

type tailOldFile struct {
	path string
	at   time.Time
}

// errTailBudget stops a Fill whose tail went over its budget.
var errTailBudget = errors.New("over the tail budget")

// errTailRenumbered stops a read that met an event before the one read just
// before it in the binary log.
var errTailRenumbered = errors.New("the source's binary log started again from another numbering")

// tailKeeper keeps one server's tails.
//
// One lock over a whole refresh: the tails are one cursor's. Statements do
// not take it: they read what the follower published (pub, tail_follow.go),
// and the follower refreshes under it, bounded by its own deadline.
type tailKeeper struct {
	mu  sync.Mutex
	src tailSource
	pub tailPublish

	// dirNow is the directory of the tails and what it is, for a statement
	// that must not wait for an update of the tails (ensureDir). Nil when
	// there is none, or none this keeper holds open.
	dirNow atomic.Pointer[tailDirSeen]

	// life is the keeper's lifetime: every build runs under it, and stop
	// (close) ends them all when the keeper is replaced or forgotten.
	life context.Context
	stop context.CancelFunc
	// builds are the tails being built in the background, or waiting to be
	// tried again, by tailKey; wg counts the goroutines that build them.
	builds map[string]*tailBuild
	wg     sync.WaitGroup
	// buildTimeout bounds one build; retryMin and retryMax the wait before a
	// failed one is tried again, doubling from one to the other.
	buildTimeout       time.Duration
	retryMin, retryMax time.Duration
	// slots bounds the builds reading the index at once (maxBuilds): the
	// index is where capture writes, and a statement over many tables must
	// not start a read per table at the same time.
	slots chan struct{}
	// noteMu guards failing, the reason no statement reads tails now.
	noteMu  sync.Mutex
	failing string
	// parent is where this keeper makes its own directory (which must
	// exist), at its first write: never one an earlier process wrote, so no
	// name repeats.
	parent string
	dir    string
	// dirLock holds an flock on dir for as long as the directory may be
	// read (#2819), so another process's sweep keeps it however long no tail
	// changes; nil when it could not be taken. Let go only after dir is
	// removed (removeDirAfter), or once dir is found gone (refreshLocked).
	dirLock *os.File
	// budget bounds the tails (tailBudget); keepOld how long a replaced
	// version stays for a statement that may still read it; idle how long
	// a tail no statement asked for is kept.
	budget  tailBudget
	keepOld time.Duration
	idle    time.Duration
	// roomIdle, when not 0, lets a tail that needs room in the bytes budget
	// take it from the tails no statement asked for in that long, least
	// recently asked first, before it is refused or frozen (#3344). The
	// PostgreSQL keeper sets it (pg_tail_wire.go), and the MySQL one since
	// its follower goes on past its idle (tail_wire.go, #3645); 0 leaves
	// the budget to whichever tails took it first, until idle forgets them.
	roomIdle time.Duration
	// roomRetry, when not 0, lets a table refused for want of room in the
	// bytes budget try again, at most once in that long, when a statement
	// asks for it over the same cut and the idle tails could now make the
	// room (#3392); 0 keeps the refusal until the table's next cut. The
	// PostgreSQL keeper sets it (pg_tail_wire.go), and the MySQL one
	// (tail_wire.go).
	roomRetry time.Duration
	now       func() time.Time

	mark tailMark
	// through is the latest time of a mark folded, not the newest mark's
	// own: a transaction that commits late is the newest event with an
	// early time, and everything folded before it is still folded.
	through time.Time
	tables  map[string]*tailEntry
	// reading is the tables of the refresh under way, for a keeper with no
	// follower (pub.auto off): a statement's own, which makeRoomLocked must
	// not forget while it advances the others; nil between refreshes.
	reading map[string]bool
	// drops counts dropAll: an update that dropped every tail before it
	// failed leaves nothing a published view may still stand for.
	drops   atomic.Uint64
	written int
	// rowsWritten counts the rows of every file written, for the debug log:
	// what a cycle cost.
	rowsWritten int64
	// orphans are the files of tails replaced or forgotten, kept like old
	// versions.
	orphans []tailOldFile
}

// tailBudget bounds the tails of one server (#2494): Keys is the most keys
// ONE tail holds; Bytes the most heap ALL of them hold together, by the
// tails' own estimate (tailTable.Bytes), 0 for no bound. A tail that would
// pass either stops advancing (frozen) and serves what it holds until the
// next published cut rebuilds it; a build that passes either is refused
// until then, or, for the bytes bound on a keeper with roomRetry, until a
// later statement's try finds the room (roomRetryDue).
type tailBudget struct {
	Keys  int
	Bytes int64
}

func newTailKeeper(src tailSource, parent string, budget tailBudget, keepOld, idle time.Duration) *tailKeeper {
	life, stop := context.WithCancel(context.Background())
	return &tailKeeper{src: src, parent: parent, budget: budget, keepOld: keepOld, idle: idle, now: time.Now,
		life: life, stop: stop, builds: map[string]*tailBuild{},
		buildTimeout: tailBuildTimeout, retryMin: tailRetryMin, retryMax: tailRetryMax,
		slots:  make(chan struct{}, tailMaxBuilds),
		tables: map[string]*tailEntry{}, pub: newTailPublish()}
}

// tailBuild is one table's tail being built in the background, or the wait
// before a build that failed is tried again.
type tailBuild struct {
	// cut is the published cut it builds over; cancel ends its read. Set
	// before it starts, never after.
	cut    string
	cancel context.CancelFunc
	// running while its goroutine is; dead when what it builds is no longer
	// wanted (another cut, a definition that changed, every tail forgotten,
	// the keeper closed): it is then never installed, and its slot is
	// cleared when the goroutine ends.
	running, dead bool
	// failures in a row, and when the next try may start; asked when a
	// statement last wanted it; started when it started, and stuck that it
	// was said to run past its own deadline.
	failures int
	retryAt  time.Time
	asked    time.Time
	started  time.Time
	stuck    bool
}

// close ends every build of a keeper that was replaced or forgotten: none is
// installed after, none is started.
func (k *tailKeeper) close() {
	// Before the lock: an update holding it ends at its next read instead
	// of running out its deadline while the caller (a statement, when the
	// keeper is replaced) waits.
	k.stop()
	k.mu.Lock()
	defer k.mu.Unlock()
	k.dropBuilds()
}

// settle waits for every build started so far to end (tests, and
// applySQLFresh before it raises the pool, #2546).
func (k *tailKeeper) settle() { k.wg.Wait() }

// refresh brings the tails of tables up to what the index holds now and
// returns, by tailKey, what a statement over them reads. A table it leaves
// out has no tail: the statement reads its published copy, as before tails.
// An error is the index's: no table has a tail for this statement.
func (k *tailKeeper) refresh(ctx context.Context, tables []views.BaselineTable) (map[string]tailView, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.refreshLocked(ctx, tables)
}

// refreshWithin is refresh with d to do it in, counted from when the keeper
// is this statement's: not spent waiting on another statement's refresh.
func (k *tailKeeper) refreshWithin(ctx context.Context, d time.Duration, tables []views.BaselineTable) (map[string]tailView, error) {
	out, _, _, err := k.refreshWithinBuilding(ctx, d, tables)
	return out, err
}

// refreshWithinBuilding is refreshWithin that also says which tables of
// tables have no view yet only because their tail is being built over the
// cut they are read at (a build running, or started and not failed yet):
// the one case where a statement's tail is on its way. A table with no view
// and no such build cannot have a tail now (refused: its key, its budget,
// its definition; capture does not record it; an index with no captured
// change), and no wait brings one. dropped says the update started every
// tail over before it returned.
func (k *tailKeeper) refreshWithinBuilding(ctx context.Context, d time.Duration, tables []views.BaselineTable) (map[string]tailView, map[string]bool, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.refreshWithinBuildingLocked(ctx, d, tables)
}

// refreshWithinBuildingLocked is refreshWithinBuilding with k.mu held by the
// caller.
func (k *tailKeeper) refreshWithinBuildingLocked(ctx context.Context, d time.Duration, tables []views.BaselineTable) (map[string]tailView, map[string]bool, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	drops := k.drops.Load()
	out, err := k.refreshLocked(ctx, tables)
	dropped := k.drops.Load() != drops
	if err != nil {
		return nil, nil, dropped, err
	}
	building := map[string]bool{}
	for _, t := range tables {
		key := tailKey(t.Schema, t.Table)
		if _, ok := out[key]; ok {
			continue
		}
		if e := k.tables[key]; e != nil && e.refused != "" && e.cut == tailCutOf(t) {
			// Refused over this cut, its build a retry for room
			// (roomRetryDue): statements go on as with no tail, not
			// waiting for a build that may well be refused again.
			continue
		}
		if b := k.builds[key]; b != nil && !b.dead && b.cut == tailCutOf(t) && b.failures == 0 {
			building[key] = true
		}
	}
	return out, building, dropped, nil
}

func (k *tailKeeper) refreshLocked(ctx context.Context, tables []views.BaselineTable) (map[string]tailView, error) {
	// A tail no change touched since its last write is handed out as it was
	// written (view), with no write to find its file gone: so asked here, at
	// every update. Not of a closed keeper, whose directory is removed on
	// purpose (removeDirAfter) and which nothing reads again.
	k.dirCheckLocked()
	start, from, written, rows := k.now(), k.mark.ID, k.written, k.rowsWritten
	var read, folded time.Duration
	// The newest event FIRST: every read below is bounded by it, so the
	// instant reported is of an event every tail has folded.
	newest, err := k.src.Newest(ctx)
	if err != nil {
		return nil, err
	}
	if newest.ID == 0 {
		return nil, nil
	}
	var why string
	if !readByIDOnly(k.tables) {
		why = tailStartOver(k.mark, newest)
	}
	if why == "" && k.mark.ID != 0 {
		// Ids grow on a rebuilt index too, past the old mark in time: the
		// mark's own event says whether this is the index it was read from.
		held, err := k.src.Holds(ctx, k.mark)
		if err != nil {
			return nil, err
		}
		if !held {
			why = "the index no longer holds the last event read (it was rebuilt)"
		}
	}
	read = k.now().Sub(start)
	if k.roomIdle > 0 && k.statementAsks() == nil {
		// With a follower a statement's ask (published) already protects its
		// tables, and this refresh's are every table followed, read or not.
		k.reading = map[string]bool{}
		for _, t := range tables {
			k.reading[tailKey(t.Schema, t.Table)] = true
		}
		defer func() { k.reading = nil }()
	}
	if why == "" && newest.ID > k.mark.ID && k.mark.ID != 0 {
		err := k.advance(ctx, newest.ID)
		switch {
		case errors.Is(err, errTailRenumbered):
			why = err.Error()
		case err != nil:
			return nil, err
		}
	}
	if why != "" {
		slog.Info("Engine Routing: the copy's tails are rebuilt", "reason", why)
		k.dropAll()
	}
	k.mark = newest
	if newest.At.After(k.through) {
		k.through = newest.At
	}
	folded = k.now().Sub(start) - read
	// A PostgreSQL source only (pg_tail_copy.go): it reads from the copy the
	// large values its tails wait for, and lets the lock go while it reads.
	// No other source is a pgCopySource, and for them this is no step.
	if src, ok := k.src.(pgCopySource); ok {
		k.pgFillFromCopy(ctx, src)
	}
	began := k.now()
	changed, err := k.src.Broken(ctx, tables)
	if err != nil {
		return nil, err
	}
	broken := k.now().Sub(began)
	var pruned, wrote time.Duration
	// A table makeRoomLocked forgot has no ask left (forgetAskLocked): the
	// follower listed it before, and building it again here would read its
	// window from the index for no statement. The next statement that asks
	// for it builds it.
	var asks map[string]time.Time
	if k.roomIdle > 0 {
		asks = k.statementAsks()
	}
	out := map[string]tailView{}
	for _, t := range tables {
		key := tailKey(t.Schema, t.Table)
		if _, ok := asks[key]; asks != nil && !ok {
			continue
		}
		began := k.now()
		e := k.entryFor(key, t, changed[key])
		pruned += k.now().Sub(began)
		if e == nil || e.refused != "" {
			continue
		}
		e.used = k.now()
		v, ok := k.view(t, e)
		wrote += k.now().Sub(e.used)
		if ok {
			out[key] = v
		}
	}
	began = k.now()
	k.forgetIdle()
	k.collect()
	total := k.now().Sub(start)
	log := slog.Debug
	if total >= tailSlowUpdate {
		log = slog.Info
	}
	log("Engine Routing: the copy's tails were brought up to date", "tables", len(tables), "events_after", from, "events_through", k.mark.ID,
		"newest_read", read, "fold", folded, "broken_check", broken, "prune", pruned, "write", wrote, "collect", k.now().Sub(began),
		"files_written", k.written-written, "rows_written", k.rowsWritten-rows, "total", total)
	return out, nil
}

// tailStartOver says why the tails folded so far cannot go on from mark to
// newest, or "" (an index rebuilt since is the mark's own check, Holds). A
// tail keeps a key's last change
// in the binary log by position, which only orders changes within one
// numbering of it: a source whose binary log started again (RESET MASTER, a
// failover, another log_bin base name) shows a newest event before the last
// one, or under another base name (an event with none included).
func tailStartOver(mark, newest tailMark) string {
	switch {
	case mark.ID == 0:
		return ""
	case reconstruct.BinlogBaseName(newest.Pos.File) != reconstruct.BinlogBaseName(mark.Pos.File) || !mark.Pos.AtOrBefore(newest.Pos):
		return "the source's binary log started again from another numbering"
	}
	return ""
}

// advance folds the events after the cursor up to upTo into the tails that
// are advancing, moving the cursor with every page. A table with no tail yet
// has its events read by its first Fill.
func (k *tailKeeper) advance(ctx context.Context, upTo uint64) error {
	return k.fold(ctx, k.src, k.tables, k.mark, upTo, k.overBudgetLocked, func(ev query.ResultRow) {
		// The cursor moves with every page folded: a read that runs out of
		// time keeps what it did, and the next statement goes on from there
		// instead of reading the same backlog again.
		if ev.EventID > k.mark.ID {
			k.mark = tailMark{ID: ev.EventID, Pos: query.BinlogPos{File: ev.BinlogFile, Pos: ev.StartPos}, At: ev.EventTimestamp}
			if k.mark.At.After(k.through) {
				k.through = k.mark.At
			}
		}
	})
}

// fold folds the events after from up to upTo into the entries that are
// advancing, read from src a page at a time; moved, when not nil, is handed
// the last event of each page. It touches nothing but entries and what judge
// reads, so a build catches its own tail up with it without the keeper's
// lock: judge says why a folded tail is over a budget ("" when not), and a
// caller without the lock passes one that reads no shared state
// (judgeAgainst), the advance one that does (overBudgetLocked). The events must
// go on in the binary log from from's: one before the last stops the read
// (errTailRenumbered), since a numbering that started again inside the
// window would rank its changes below older ones. Several rows of one
// statement share a position, so "before" is strict.
func (k *tailKeeper) fold(ctx context.Context, src tailSource, entries map[string]*tailEntry, from tailMark, upTo uint64, judge func(key string, tail tailTable) string, moved func(query.ResultRow)) error {
	var live []views.BaselineTable
	for _, e := range entries {
		if e.refused == "" && !e.frozen {
			live = append(live, e.table)
		}
	}
	if len(live) == 0 {
		return nil
	}
	byID := readByIDOnly(entries)
	last := from.Pos
	return src.Since(ctx, live, from.ID, upTo, func(page []query.ResultRow) error {
		byTable := map[string][]query.ResultRow{}
		folded := map[string]string{}
		for key, e := range entries {
			folded[strings.ToLower(e.table.Schema)+"\x00"+strings.ToLower(e.table.Table)] = key
		}
		for _, ev := range page {
			// The index compares names without case and the tails do not: an
			// event under another case of a tail's name is a table the copy
			// and the index spell apart, and that tail cannot tell it is
			// missing its changes.
			if key, ok := folded[strings.ToLower(ev.SchemaName)+"\x00"+strings.ToLower(ev.TableName)]; ok && key != tailKey(ev.SchemaName, ev.TableName) {
				if e := entries[key]; e.refused == "" {
					k.refuse(e, "the index names it in another case than its copy")
				}
				continue
			}
			at := query.BinlogPos{File: ev.BinlogFile, Pos: ev.StartPos}
			if !byID && (at.File == "" || reconstruct.BinlogBaseName(at.File) != reconstruct.BinlogBaseName(last.File) || !last.AtOrBefore(at)) {
				return errTailRenumbered
			}
			last = at
			key := tailKey(ev.SchemaName, ev.TableName)
			if e := entries[key]; e != nil && e.refused == "" && !e.frozen && e.from.admits(at, ev.EventID) {
				byTable[key] = append(byTable[key], ev)
			}
		}
		for key, evs := range byTable {
			e := entries[key]
			if e == nil || e.refused != "" {
				// Forgotten by an earlier table's judge in this page, to
				// make room for it (makeRoomLocked), or refused by a later
				// event of this page (another case of its name): a refused
				// tail is let go (refuse).
				continue
			}
			if err := e.tail.Apply(evs); err != nil {
				k.refuse(e, "its changes could not be folded: "+err.Error())
				continue
			}
			e.dirty = true
			if why := judge(key, e.tail); why != "" {
				// Kept as it is, not dropped: dropping it would send the
				// next statement back to an older answer.
				e.frozen, e.frozenWhy = true, why
				slog.Info("Engine Routing: a table's tail is over its budget; it stops advancing until the next snapshot update",
					"table", e.table.Schema+"."+e.table.Table, "keys", e.tail.Keys(), "bytes", e.tail.Bytes(),
					"budget_keys", k.budget.Keys, "budget_bytes", k.budget.Bytes, "reason", why)
			}
		}
		if n := len(page); n > 0 && moved != nil {
			moved(page[n-1])
		}
		return nil
	})
}

// readByIDOnly says every tail of entries that is advancing was read by id
// (tailFloor.cutID, #3497), so none of them orders a key's changes by binary
// log position: a numbering that goes back (a cluster's writer moving to a
// server that numbers its files lower) leaves each of them right, and the
// check that would drop them all (errTailRenumbered, tailStartOver) is not
// asked. With a single tail read by position among them it is, as before,
// and so it is with none advancing at all (a PostgreSQL keeper's tails are
// never read by id). A refused or frozen tail no longer folds anything.
func readByIDOnly(entries map[string]*tailEntry) bool {
	n := 0
	for _, e := range entries {
		if e.refused != "" || e.frozen {
			continue
		}
		if e.from == nil || e.from.cutID == 0 {
			return false
		}
		n++
	}
	return n > 0
}

// entryFor is key's tail over t's published cut; a refused one records why
// the table has none. A cut the tail cannot be pruned to has its tail built
// in the background (startBuild): until it is in, the tail it had stands for
// the newer cut when it may, else the table has none for this statement.
func (k *tailKeeper) entryFor(key string, t views.BaselineTable, changed string) *tailEntry {
	cut := tailCutOf(t)
	e := k.tables[key]
	if changed != "" {
		k.endBuild(key)
		if e == nil || e.refused == "" {
			k.drop(e)
			e = &tailEntry{table: t, cut: cut, used: k.now()}
			k.tables[key] = e
			k.refuse(e, changed)
		}
		return nil
	}
	if e != nil && e.cut == cut {
		if b := k.builds[key]; b != nil && b.cut != cut {
			k.endBuild(key) // for a cut no statement reads any more
		}
		if k.roomRetryDue(key, e) {
			// Built again in the background; the refusal stands, and
			// statements read as with no tail and do not wait for it
			// (refreshWithinBuildingLocked), until the build is installed.
			k.startBuild(key, t, cut)
		}
		return e
	}
	if e != nil && k.pruneTo(e, t, cut) {
		k.endBuild(key)
		return e
	}
	k.startBuild(key, t, cut)
	// A tail it already had stands for the newer cut when it holds every
	// change after that cut (standsFor: what a prune needs, short of the
	// prune itself, which can refuse on a key it cannot order). Not a frozen
	// one: it stopped before the cursor, maybe before the newer cut, and laid
	// over it would put older values over newer ones. Not one read from a cut
	// after the newer one (a copy taken further back) or from another file:
	// the changes between the two cuts are in neither. Its cut stays its own,
	// so the build that replaces it is installed, and it still prunes from
	// what it read.
	if e != nil {
		if _, ok := k.standsFor(e, t); ok {
			return e
		}
	}
	return nil
}

// startBuild builds key's tail over t's cut in the background, unless one
// is running (one per table: a build for an older cut is ended, and the
// newer one starts once it has), a failed one is waiting to be tried again,
// or the keeper is closed.
func (k *tailKeeper) startBuild(key string, t views.BaselineTable, cut string) {
	if k.life.Err() != nil {
		return
	}
	prev := k.builds[key]
	if prev != nil && prev.cut != cut {
		if prev.running {
			prev.dead = true
			prev.cancel()
			return
		}
		prev = nil
	}
	now := k.now()
	if prev != nil {
		prev.asked = now
		if prev.running && !prev.stuck && now.Sub(prev.started) > 2*k.buildTimeout {
			// Its read does not end on its deadline: nothing else would say
			// that this table gets no tail.
			prev.stuck = true
			slog.Warn("Engine Routing: building a table's tail runs far past its deadline; statements read it without one until it ends",
				"table", t.Schema+"."+t.Table, "running_for", now.Sub(prev.started))
		}
		if prev.running || now.Before(prev.retryAt) {
			return
		}
	}
	// The deadline starts once the build has a slot (runBuild): waiting for
	// one is not its read being slow.
	ctx, cancel := context.WithCancel(k.life)
	b := &tailBuild{cut: cut, cancel: cancel, running: true, asked: now, started: now}
	if prev != nil {
		b.failures = prev.failures
	}
	k.builds[key] = b
	src, from := k.src, k.mark
	k.wg.Add(1)
	go k.runBuild(ctx, b, key, t, src, from)
}

// endBuild ends key's build: what it reads is no longer wanted.
func (k *tailKeeper) endBuild(key string) {
	b := k.builds[key]
	switch {
	case b == nil:
	case b.running:
		b.dead = true
		b.cancel()
	default:
		delete(k.builds, key)
	}
}

// dropBuilds ends every build.
func (k *tailKeeper) dropBuilds() {
	for key := range k.builds {
		k.endBuild(key)
	}
}

// current says whether b is still wanted, under k.mu: every way a build
// stops being wanted (another cut, a definition that changed, every tail
// forgotten, the keeper closed) goes through endBuild, which marks it dead.
func (k *tailKeeper) current(key string, b *tailBuild) bool {
	return k.builds[key] == b && !b.dead
}

// runBuild is b's goroutine: it reads t's tail up to from without the lock,
// folds what the cursor passed since until it has caught up, and installs it
// under the lock, in the same hold as the check that it has caught up. A
// panic fails the build like an error, so its slot is not left running.
func (k *tailKeeper) runBuild(ctx context.Context, b *tailBuild, key string, t views.BaselineTable, src tailSource, from tailMark) {
	defer k.wg.Done()
	defer b.cancel()
	defer func() {
		if p := recover(); p != nil {
			k.failBuild(key, b, t, fmt.Errorf("panic: %v", p), string(debug.Stack()))
		}
	}()
	select {
	case k.slots <- struct{}{}:
		defer func() { <-k.slots }()
	case <-ctx.Done():
		k.failBuild(key, b, t, ctx.Err(), "")
		return
	}
	ctx, stop := context.WithTimeout(ctx, k.buildTimeout)
	defer stop()
	// What the other tables' tails hold, read under the lock once here and
	// once per catch-up: the build and its fold judge their tail against
	// that number without the lock (judgeAgainst), and install judges it
	// again against the live one.
	others := k.heldBytesOf(key)
	e, err := k.build(ctx, src, t, b.cut, from.ID, others)
	for err == nil {
		var to tailMark
		done := func() bool {
			k.mu.Lock()
			defer k.mu.Unlock()
			others = k.heldBytesLocked(key)
			if !k.current(key, b) {
				if k.builds[key] == b {
					delete(k.builds, key)
				}
				return true
			}
			if e.refused != "" || e.frozen || from.ID >= k.mark.ID {
				if b.failures > 0 {
					slog.Info("Engine Routing: a table's tail was built after failing before", "table", t.Schema+"."+t.Table, "failures", b.failures)
				}
				k.install(key, e)
				// A statement waits for the update that publishes it
				// (statementTailsFresh), which would otherwise start only
				// after the follower's pause: up to a second of its wait.
				k.wakeFollower()
				return true
			}
			to = k.mark
			return false
		}()
		if done {
			return
		}
		if err = k.fold(ctx, src, map[string]*tailEntry{key: e}, from, to.ID, k.judgeAgainst(others), nil); err == nil {
			from = to
		}
	}
	k.failBuild(key, b, t, err, "")
}

// retryWait is the wait after n failures in a row: retryMin, doubling, up
// to retryMax.
func (k *tailKeeper) retryWait(n int) time.Duration {
	wait := k.retryMin
	for i := 1; i < n && wait < k.retryMax; i++ {
		wait *= 2
	}
	return min(wait, k.retryMax)
}

// install puts a finished build in, under k.mu: the tail it replaces is
// dropped, a refusal stands until the table's next cut or until no statement
// asks for the table for idle (forgetIdle), when the next one builds it
// again: on purpose, since some refusals pass (a budget other tails held, a
// slow read). One for want of room in the bytes budget, on a keeper with
// roomRetry, also ends when a later try finds the room (roomRetryDue).
func (k *tailKeeper) install(key string, e *tailEntry) {
	delete(k.builds, key)
	k.drop(k.tables[key])
	e.used = k.now()
	k.tables[key] = e
	why := e.refused
	judged := false // why is a budget's, from judge
	if e.frozen {
		// Over a budget while it caught up: as over it at its first read.
		e.frozen, why, judged = false, e.frozenWhy, true
		if why == "" {
			why = k.keysBudgetWhy()
		}
	}
	if why == "" && e.tail != nil {
		// Judged while it was built against what the others held then;
		// again now, under the lock, against what they hold.
		why, judged = k.overBudgetLocked(key, e.tail), true
	}
	if judged && why != "" && e.tail != nil && e.tail.Keys() <= k.budget.Keys {
		// Over a budget with its keys within theirs: the bytes budget
		// (judge asks the keys first).
		e.roomNeed = e.tail.Bytes()
	}
	if why != "" {
		e.refused = ""
		k.refuse(e, why)
		if k.roomRetry > 0 && e.roomNeed > 0 {
			e.refusedAt = k.now()
		} else {
			e.roomNeed = 0
		}
	}
}

// roomRetryDue says whether e, key's entry over the cut a statement reads,
// was refused for want of room in the bytes budget long enough ago
// (roomRetry) and would fit now beside the other tails once the idle ones
// among them are forgotten (#3392); under k.mu. Without it a table refused
// while other tails still held the budget read its copy as of its snapshot
// until the next one, minutes later, even after those tails went idle. The
// fit is judged with the bytes the tail held when refused: a build that
// could not fit is not started, since each one reads the table's window from
// the index, where capture writes. One that grew since is refused again at
// install, and waits roomRetry more.
func (k *tailKeeper) roomRetryDue(key string, e *tailEntry) bool {
	if k.roomRetry <= 0 || e.refused == "" || e.roomNeed <= 0 || k.now().Sub(e.refusedAt) < k.roomRetry {
		return false
	}
	_, free := k.idleTailsLocked(key)
	return e.roomNeed+k.heldBytesLocked(key)-free <= k.budget.Bytes
}

// failBuild records that b failed: the table goes on without the tail it
// was building (or with the one it had), and the build is tried again after
// a wait that doubles with each failure in a row. Said at the first, and
// again when the wait reaches its longest, which it then keeps: a table that
// never gets a tail keeps every statement over it off tails (statementTails),
// and an operator must be able to find out without debug logs. stack is a
// panic's, said with it.
func (k *tailKeeper) failBuild(key string, b *tailBuild, t views.BaselineTable, err error, stack string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.current(key, b) {
		if stack != "" {
			// A panic once the build was installed (install takes it out of
			// builds first) or no longer wanted: nothing below says it, and
			// it would never be seen.
			slog.Error("Engine Routing: a table's tail stopped on a panic after its build was installed or no longer wanted",
				"table", t.Schema+"."+t.Table, "error", err, "stack", stack)
		}
		if k.builds[key] == b {
			delete(k.builds, key)
		}
		return
	}
	b.running = false
	b.failures++
	wait := k.retryWait(b.failures)
	b.retryAt = k.now().Add(wait)
	if e := k.tables[key]; e != nil && e.roomNeed > 0 && e.cut == b.cut {
		// A failed retry for room counts as a refusal: the next waits
		// roomRetry again, not only the build's backoff.
		e.refusedAt = k.now()
	}
	log := slog.Debug
	if b.failures == 1 || wait == k.retryMax && k.retryWait(b.failures-1) < wait {
		log = slog.Warn
	}
	attrs := []any{"table", t.Schema + "." + t.Table, "failures", b.failures, "retry_in", wait, "error", err}
	if stack != "" {
		attrs = append(attrs, "stack", stack)
		if b.failures == 1 {
			log = slog.Error
		}
	}
	log("Engine Routing: a table's tail could not be built; statements read it without one (or with the one it had) until it is tried again", attrs...)
}

// pruneTo moves e's tail to t's newer cut by dropping what that cut holds,
// and says whether it did; when it did not, nothing changed and the tail is
// rebuilt from the cut. A tail is the newer cut's when, besides being live
// (not refused, not frozen: it holds every change after its own cut through
// the cursor):
//   - t reads the same base file: the tail's columns, key and the checks of
//     NewTail were made against it, and a copy written again (a new snapshot,
//     a compaction) may differ. The same FILE, not the same name: a refresh
//     links the base into its new snapshot directory, so every refresh names
//     it anew, and a rule on the name rebuilt every tail at every refresh,
//     reading the index from the new cut while statements waited (sameBase);
//   - both cuts and the cursor are positions in one numbering of the binary
//     log, the only order the comparisons below mean anything in;
//   - the newer cut is after the older one: one that moved back or did not
//     move is another copy, not a later point of the same one (except, for a
//     PostgreSQL source, the same point carried by an update from the same
//     read of the source, or the very file the tail was read over, linked
//     into the newer snapshot: pgSameFloorStands);
//   - the newer cut's last event id is not below the older's: the tail did
//     not read the ids the newer window would;
//   - the cursor has folded everything the newer cut holds (reached): an
//     event between the cursor and the cut is in the cut and would be folded
//     later as a change after it.
//
// The event exactly at the newer cut's position is kept, as Fill keeps it:
// the position is where the next write begins.
func (k *tailKeeper) pruneTo(e *tailEntry, t views.BaselineTable, cut string) bool {
	to, ok := k.standsFor(e, t)
	if !ok {
		return false
	}
	// A PostgreSQL source only (pg_tail_chain.go); for any other, no step.
	if k.pgPruneKeepingChain(e, t, cut, to) {
		return true
	}
	var n int
	var err error
	if to.cutID != 0 {
		// By id (#3497): standsFor let only a tail read by id get here.
		p, ok := e.tail.(interface{ PruneThroughID(uint64) (int, error) })
		if !ok {
			return false
		}
		n, err = p.PruneThroughID(to.cutID)
	} else {
		n, err = e.tail.PruneThrough(to.anchor, to.lastEventID)
	}
	if err != nil {
		slog.Warn("Engine Routing: a table's tail could not be pruned to its newer snapshot; it is built again", "table", t.Schema+"."+t.Table, "error", err)
		return false
	}
	// Dirty even when nothing was dropped: the file written is laid only
	// over the cut it was written for (fileCut).
	e.table, e.cut, e.from, e.dirty = t, cut, &to, true
	slog.Debug("Engine Routing: a table's tail was pruned to its newer snapshot", "table", t.Schema+"."+t.Table, "dropped", n, "keys", e.tail.Keys())
	return true
}

// standsFor says whether e's tail holds every change after t's newer cut up
// to the cursor, so that it may be laid over that cut as it is (while the
// cut's own tail is built) or pruned to it, and returns where the cut's
// window starts. The conditions are pruneTo's, listed above it; none reads
// the index.
func (k *tailKeeper) standsFor(e *tailEntry, t views.BaselineTable) (tailFloor, bool) {
	if e.refused != "" || e.frozen || e.from == nil || e.tail == nil || !k.sameBase(e, t) {
		return tailFloor{}, false
	}
	to, why := k.src.Cut(t)
	if why != "" {
		return tailFloor{}, false
	}
	if to.cutID != 0 || e.from.cutID != 0 {
		// By id (#3497): the tail read the ids after its older cut, so it
		// holds every change after the newer one when that cut is no older
		// and the cursor has folded through it. A tail read by position
		// and a cut by id (or the reverse) are rebuilt: neither says where
		// the other's window starts.
		if e.from.cutID == 0 || to.cutID == 0 || to.cutID < e.from.cutID || !k.reachedFloor(to) {
			return tailFloor{}, false
		}
		return to, true
	}
	from, mark := e.from.anchor, k.mark.Pos
	base := reconstruct.BinlogBaseName(to.anchor.File)
	switch {
	case to.anchor.File == "" || to.anchor.IsLSN() || from.IsLSN() || mark.IsLSN():
		return tailFloor{}, false
	case reconstruct.BinlogBaseName(from.File) != base || reconstruct.BinlogBaseName(mark.File) != base:
		return tailFloor{}, false
	case !from.AtOrBefore(to.anchor):
		return tailFloor{}, false
	case from == to.anchor && !k.pgSameFloorStands(e, t, to): // PostgreSQL only (pg_run_cut.go)
		return tailFloor{}, false
	case to.lastEventID < e.from.lastEventID:
		return tailFloor{}, false
	case !k.reachedFloor(to):
		return tailFloor{}, false
	}
	return to, true
}

// sameBase says whether t's view reads the base file e's tail was built
// against, by the file (the source's BaseFile, as it was when the tail was
// built) when both sides are known: a file written again under the same name
// is another file, the same file under a new snapshot's name is not. With
// either side not known, only the same name is the same file, as before
// identities were read.
func (k *tailKeeper) sameBase(e *tailEntry, t views.BaselineTable) bool {
	if e.base != "" {
		if id := k.src.BaseFile(t); id != "" {
			return id == e.base
		}
	}
	return t.Path == e.table.Path
}

// reachedFloor says whether the cursor has folded every change the published
// cut that starts at to holds, so that a change of t the keeper folds from now on is newer than the
// cut's: only then may a tail read from an older cut, or pruned to this one,
// be laid over it. The cursor's position is where its event STARTS, so a cut
// that ends exactly after that event is seen by its last event id instead (a
// refresh's cut records the last event of the table it folded; every event of
// the table it holds is at or below it, and indexed before the cursor was
// read). A dump's cut records no id, and the source may be ahead of capture:
// only the position says it then. A PostgreSQL cut records no id either; the
// update that published it can say the id it held every change through
// (tailFloor.reachID, pg_run_cut.go).
func (k *tailKeeper) reachedFloor(to tailFloor) bool {
	if to.cutID != 0 {
		// A cut by id holds every change with an id up to it (#3497).
		return to.cutID <= k.mark.ID
	}
	mark := k.mark.Pos
	if to.anchor.File == "" || to.anchor.IsLSN() || mark.IsLSN() ||
		reconstruct.BinlogBaseName(to.anchor.File) != reconstruct.BinlogBaseName(mark.File) {
		return false
	}
	return to.anchor.AtOrBefore(mark) || to.lastEventID != 0 && to.lastEventID <= k.mark.ID ||
		to.reachID != 0 && to.reachID <= k.mark.ID
}

// admits says whether the read of a window from f would return an event at
// at with id: Fill's own floor, applied to the events advance folds after the
// cursor, so a tail built over a cut the cursor had not reached (a dump ahead
// of capture) does not fold the changes the cut already holds. A floor in
// another numbering than at, or none on record, admits it (the numbering is
// the cursor's check, errTailRenumbered).
func (f *tailFloor) admits(at query.BinlogPos, id uint64) bool {
	if f != nil && f.cutID != 0 {
		// By id (#3497): at may be on another server's numbering.
		return id > f.cutID
	}
	if f == nil || f.anchor.File == "" || reconstruct.BinlogBaseName(f.anchor.File) != reconstruct.BinlogBaseName(at.File) {
		return true
	}
	return f.anchor.AtOrBefore(at) && (f.lastEventID == 0 || id > f.lastEventID)
}

// overBudgetLocked says why tail, the tail of table key, is over a budget
// (#2494), "" when it is not; under k.mu. The keys bound is the tail's own;
// the bytes bound is over it and every other table's tail together, so the
// table that folds past it is the one that stops, whichever it is.
func (k *tailKeeper) overBudgetLocked(key string, tail tailTable) string {
	if k.roomIdle > 0 && tail.Keys() <= k.budget.Keys {
		k.makeRoomLocked(key, tail.Bytes())
	}
	return k.judge(tail, k.heldBytesLocked(key))
}

// judgeAgainst is the judge for a build and its catch-up, which run without
// k.mu: others is what the other tables' tails held when the caller last
// looked under the lock, and tail is the build's own, which no one else
// touches. It reads nothing of the keeper's, except when tail is over the
// bytes budget and idle tails may make room for it (roomIdle): it then
// takes the lock to count, not forget, what they hold (roomFor), and judges
// against the rest. They are forgotten only at install, against the tail's
// final size (overBudgetLocked): a tail that grows past even that room is
// refused there, and the idle ones were not thrown away while it grew.
func (k *tailKeeper) judgeAgainst(others int64) func(key string, tail tailTable) string {
	return func(key string, tail tailTable) string {
		why := k.judge(tail, others)
		if why != "" && k.roomIdle > 0 && tail.Keys() <= k.budget.Keys {
			others = k.roomFor(key)
			why = k.judge(tail, others)
		}
		return why
	}
}

// roomFor is what the tails of tables other than key hold, less what the
// idle ones among them hold (idleTailsLocked), under the lock for a caller
// without it.
func (k *tailKeeper) roomFor(key string) int64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	_, free := k.idleTailsLocked(key)
	return k.heldBytesLocked(key) - free
}

// idleTail is a tail makeRoomLocked may forget, and when a statement last
// asked for it.
type idleTail struct {
	key string
	e   *tailEntry
	at  time.Time
}

// idleTailsLocked is the tails of tables other than except that no statement
// asked for in roomIdle, least recently asked first, and the bytes they hold;
// under k.mu.
func (k *tailKeeper) idleTailsLocked(except string) ([]idleTail, int64) {
	if k.roomIdle <= 0 {
		return nil, 0
	}
	cutoff := k.now().Add(-k.roomIdle)
	asked := k.statementAsks()
	var idle []idleTail
	var free int64
	for key, e := range k.tables {
		if key == except || e.tail == nil || e.refused != "" || k.reading[key] {
			continue
		}
		at := e.used
		if asked != nil {
			at = asked[key] // zero: no statement asked within the follower's idle
		}
		if at.Before(cutoff) {
			idle = append(idle, idleTail{key, e, at})
			free += e.tail.Bytes()
		}
	}
	slices.SortFunc(idle, func(a, b idleTail) int { return a.at.Compare(b.at) })
	return idle, free
}

// makeRoomLocked forgets, least recently asked first, the tails of tables
// other than except that no statement asked for in roomIdle, until need
// bytes fit in the budget beside what the others hold (#3344); under k.mu.
// Without it a budget filled by one workload's tails stays theirs until idle
// forgets them, and a table read since has none: its statements read the
// copy as of its snapshot, or go to the source. It forgets none when all of
// them would not make the room: the refusal stands as before, and no tail is
// thrown away for nothing. A forgotten tail keeps its files for keepOld, like
// one forgetIdle forgets, and the next statement over it builds it again.
func (k *tailKeeper) makeRoomLocked(except string, need int64) {
	if k.roomIdle <= 0 || k.budget.Bytes <= 0 {
		return
	}
	held := k.heldBytesLocked(except)
	if need+held <= k.budget.Bytes {
		return
	}
	idle, free := k.idleTailsLocked(except)
	if need+held-free > k.budget.Bytes {
		return
	}
	for _, it := range idle {
		if need+held <= k.budget.Bytes {
			break
		}
		bytes := it.e.tail.Bytes()
		held -= bytes
		k.drop(it.e)
		delete(k.tables, it.key)
		k.forgetAskLocked(it.key)
		slog.Info("Engine Routing: a tail no statement read for a while was forgotten to make room for another table's",
			"table", it.e.table.Schema+"."+it.e.table.Table, "for", strings.Replace(except, "\x00", ".", 1),
			"unread_for", unreadFor(k.now(), it.at), "freed_mib", bytes>>20)
	}
}

// statementAsks is when a statement last asked for each table, for a keeper
// whose follower keeps the tails up to date (pub.auto): there every update
// sets used, a statement's or the follower's, and the follower updates every
// table a statement asked for in its own idle (tailFollowIdle, 15 minutes),
// so used says nothing of what statements read. nil for a keeper with no
// follower, whose updates are all statements' and whose used says it. Takes
// pub.mu under k.mu, the order a statement's published never reverses: it
// holds pub.mu alone.
func (k *tailKeeper) statementAsks() map[string]time.Time {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.auto {
		return nil
	}
	out := make(map[string]time.Time, len(p.asked))
	for key, a := range p.asked {
		out[key] = a.at
	}
	return out
}

// forgetAskLocked drops key's ask, under k.mu, for a tail makeRoomLocked
// forgot: no statement asked for it in roomIdle, and while the ask stood the
// follower kept it on its list for up to its own idle and built it again at
// its next update, reading the table's window from the index for nothing
// (and, past roomIdle, taking another idle tail's room). Without the ask the
// follower leaves it, and the next statement that asks for it builds it.
// Takes pub.mu under k.mu, as statementAsks does.
func (k *tailKeeper) forgetAskLocked(key string) {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.asked, key)
}

// unreadFor is how long since at, for the log line; "a while" when at is
// zero (no statement asked within the follower's own idle).
func unreadFor(now, at time.Time) string {
	if at.IsZero() {
		return "a while"
	}
	return now.Sub(at).Round(time.Second).String()
}

// judge says why tail is over a budget given others, the bytes the other
// tails hold; "" when it is not. Reads k.budget, which never changes.
func (k *tailKeeper) judge(tail tailTable, others int64) string {
	if tail.Keys() > k.budget.Keys {
		return k.keysBudgetWhy()
	}
	if k.budget.Bytes > 0 {
		if own := tail.Bytes(); own+others > k.budget.Bytes {
			return fmt.Sprintf("the tails would hold more memory than their budget (%d MiB, BINTRAIL_SQL_TAIL_MAX_BYTES: this table's %d MiB, the others' %d MiB)",
				k.budget.Bytes>>20, own>>20, others>>20)
		}
	}
	return ""
}

// heldBytesOf is heldBytesLocked under the lock, for a caller without it.
func (k *tailKeeper) heldBytesOf(except string) int64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.heldBytesLocked(except)
}

func (k *tailKeeper) keysBudgetWhy() string {
	return fmt.Sprintf("more keys changed since its snapshot than a tail holds (%d, BINTRAIL_SQL_TAIL_MAX_KEYS)", k.budget.Keys)
}

// heldBytesLocked is the heap the tails of every table but except hold,
// frozen ones included (they are served), refused ones not (they hold none:
// refuse lets the tail go).
func (k *tailKeeper) heldBytesLocked(except string) int64 {
	var n int64
	for key, e := range k.tables {
		if key != except && e.tail != nil && e.refused == "" {
			n += e.tail.Bytes()
		}
	}
	return n
}

// refuse ends e's tail for why, said once: statements over the table read
// its copy as of its snapshot until its next one, or until a later try
// finds the room it was refused for (roomRetryDue). The tail is let go and
// its files retired (#3699): nothing reads a refused tail, and the bytes
// budget counts none for it (heldBytesLocked), so one kept would be memory
// held that no budget sees. Callers read what they need of the tail before
// (install: roomNeed). A frozen tail refused (a build's catch-up froze it,
// then met another case of its name) is no longer frozen: install would
// otherwise take the budget that froze it for the reason, over a tail that
// is gone.
func (k *tailKeeper) refuse(e *tailEntry, why string) {
	if e.refused != "" {
		return
	}
	e.refused = why
	e.tail, e.frozen, e.frozenWhy = nil, false, ""
	k.retire(e)
	slog.Info("Engine Routing: a table has no tail; statements over it read the copy as of its snapshot",
		"table", e.table.Schema+"."+e.table.Table, "reason", why)
}

// note says, once per reason, that no statement reads tails now (the index
// or the keeper's directory cannot be read), and when they are read again:
// every statement then reads the copy as of its snapshots, which an
// operator must be able to find out without debug logs.
func (k *tailKeeper) note(err error) {
	k.noteMu.Lock()
	defer k.noteMu.Unlock()
	switch {
	case err == nil && k.failing != "":
		slog.Info("Engine Routing: the copy's tails are read again")
		k.failing = ""
	case err != nil && err.Error() != k.failing:
		slog.Warn("Engine Routing: no statement reads the copy's tails; they read the copy as of its snapshots", "error", err)
		k.failing = err.Error()
	case err != nil:
		slog.Debug("Engine Routing: the copy's tails could not be read", "error", err)
	}
}

// build starts t's tail over its published cut and folds its events up to
// upTo, read from src. It runs without the keeper's lock: it reads nothing of
// the keeper's but what never changes.
func (k *tailKeeper) build(ctx context.Context, src tailSource, t views.BaselineTable, cut string, upTo uint64, others int64) (*tailEntry, error) {
	refused := func(why string) (*tailEntry, error) { return &tailEntry{table: t, cut: cut, refused: why}, nil }
	// Where the read below starts, from the same footer Fill reads it from;
	// none on record (Fill refuses then) leaves a tail that is never pruned.
	var from *tailFloor
	if f, why := src.Cut(t); why == "" {
		from = &f
	}
	// The file Start reads the definition from, named before and after it
	// reads it: kept only when both say the same file, so the identity is of
	// the file the checks were made against ("" otherwise: not known).
	base := src.BaseFile(t)
	tail, why, err := src.Start(ctx, t)
	if err != nil {
		return nil, err
	}
	if base != "" && src.BaseFile(t) != base {
		base = ""
	}
	if why != "" {
		return refused(why)
	}
	var foldErr error
	var budgetWhy string
	judge := k.judgeAgainst(others)
	why, err = src.Fill(ctx, t, upTo, func(page []query.ResultRow) error {
		if foldErr = tail.Apply(page); foldErr != nil {
			return foldErr
		}
		if budgetWhy = judge(tailKey(t.Schema, t.Table), tail); budgetWhy != "" {
			return errTailBudget
		}
		return nil
	})
	switch {
	case errors.Is(err, errTailBudget):
		e, _ := refused(budgetWhy)
		if tail.Keys() <= k.budget.Keys {
			// The bytes budget (judge asks the keys first): install keeps
			// what it needed, for roomRetryDue.
			e.roomNeed = tail.Bytes()
		}
		return e, nil
	case foldErr != nil:
		return refused("its changes could not be folded: " + foldErr.Error())
	case err != nil:
		return nil, err
	case why != "":
		return refused(why)
	}
	return &tailEntry{table: t, cut: cut, from: from, base: base, tail: tail, dirty: true, pgFile: k.pgFileOf(t)}, nil
}

// view is what a statement reads of e: its newest version, written first if
// the tail changed. A tail that holds nothing has no file: the published copy
// is all there is, current through the cursor. A frozen tail keeps the
// instant it stopped at. A version that cannot be written leaves the last
// one, with its own instant; a refusal from the writer ends the tail.
func (k *tailKeeper) view(t views.BaselineTable, e *tailEntry) (tailView, bool) {
	if !e.frozen && e.dirty {
		if err := k.write(t, e); err != nil {
			var r *reconstruct.TailRefusal
			if errors.As(err, &r) {
				k.refuse(e, r.Reason)
				return tailView{}, false
			}
			slog.Debug("Engine Routing: a table's tail could not be written; its last version stays", "table", t.Schema+"."+t.Table, "error", err)
			// Not a version written over an older copy: laid over a newer
			// one, its values would replace newer published ones.
			if e.through.IsZero() || e.fileCut != tailCutOf(t) {
				return tailView{}, false
			}
			return tailView{Paths: e.segs, PK: e.tail.PKColumns(), Through: e.through, ThroughID: e.throughID}, true
		}
	}
	if !e.frozen {
		e.through, e.throughID = k.through, k.mark.ID
	}
	if e.through.IsZero() {
		// Frozen before any version was written: nothing to read, and no
		// instant to say.
		return tailView{}, false
	}
	return tailView{Paths: e.segs, PK: e.tail.PKColumns(), Through: e.through, ThroughID: e.throughID}, true
}

// write publishes e's tail under a name never used before (a statement reads
// a file more than once), or retires its files when the tail holds nothing.
// Only the keys changed since the last write are written, as a new file at
// the end of its chain (#2495), so a cycle costs what changed and not the
// whole tail; the whole tail is written, starting a new chain, when there is
// none, when it was written over another cut (a prune, or a tail standing
// for a newer cut), or when the chain holds past tailMergeRatio times the
// tail's rows. A chain at tailMaxSegments files has its newest files merged
// into one (mergeNewest, #3743), and is written whole only where that
// declines. Each version is the whole chain:
// files are only added or retired, so a statement holding an older one reads
// it until keepOld.
func (k *tailKeeper) write(t views.BaselineTable, e *tailEntry) error {
	if e.tail.Keys() == 0 {
		k.retire(e)
		e.dirty = false
		return nil
	}
	whole := len(e.segs) == 0 || e.fileCut != e.cut || len(e.segs) >= tailMaxSegments ||
		e.segRows > int64(tailMergeRatio)*int64(e.tail.Keys())
	if _, err := k.makeDir(); err != nil {
		return err
	}
	k.written++
	path := filepath.Join(k.dir, fmt.Sprintf("%d-%s.%s.parquet", k.written, url.PathEscape(t.Schema), url.PathEscape(t.Table)))
	// A chain at tailMaxSegments files, unless mergeNewest declines it.
	if merged, err := k.mergeNewest(e, path); merged {
		return err
	}
	if !whole {
		n, err := e.tail.WriteDelta(path)
		if err != nil {
			return err
		}
		k.rowsWritten += n
		// A new slice: the version a statement was handed keeps its own.
		e.segs = append(slices.Clip(e.segs), path)
		e.segRows += n
		e.dirty = false
		k.noteSegment(e, path, n)
		return nil
	}
	n, err := e.tail.WriteFile(path)
	if err != nil {
		return err
	}
	k.rowsWritten += n
	k.retire(e)
	e.segs, e.segRows, e.dirty, e.fileCut = []string{path}, n, false, e.cut
	k.noteSegment(e, path, n)
	return nil
}

// ensureDir is the keeper's own directory, made if it is not yet: a
// statement's sandbox is allowed to read it before the first version is
// written into it.
func (k *tailKeeper) ensureDir() (string, error) {
	if !k.mu.TryLock() {
		// An update of the tails holds the lock, for as long as it takes, and
		// checked the directory when it began. A statement needs no more than
		// the directory's name while that is still the very directory the
		// keeper made: Lstat, so a link put under its name is not taken for
		// it, against the handle the keeper holds open, so its number cannot
		// have gone to another. Anything else waits and takes the normal way.
		if seen := k.dirNow.Load(); seen != nil {
			if fi, err := os.Lstat(seen.path); err == nil && os.SameFile(fi, seen.id) {
				return seen.path, nil
			}
		}
		k.mu.Lock()
	}
	defer k.mu.Unlock()
	// The directory a statement's sandbox allows must be the one its tails
	// are in: one found gone is made again here, not after.
	k.dirCheckLocked()
	return k.makeDir()
}

// dirCheckLocked makes k forget a directory found gone (dirGoneLocked): it
// warns, lets the lock go, and drops every tail, so the next write makes a new
// directory and every tail is built again from the index. The files of the
// old one are forgotten, not removed later: they are gone, or under a name
// another now holds. Not for a closed keeper, whose directory is removed on
// purpose (removeDirAfter) and which nothing reads again.
func (k *tailKeeper) dirCheckLocked() {
	if k.life.Err() != nil || !k.dirGoneLocked() {
		return
	}
	slog.Warn("Engine Routing: the directory of the copy's tails was removed while this process used it; "+
		"it is made again and every tail is built again from the index", "dir", k.dir)
	// Before the handle goes: what it vouches for is over.
	k.dirNow.Store(nil)
	if k.dirLock != nil {
		k.dirLock.Close()
	}
	k.dir, k.dirLock = "", nil
	k.dropAll()
	k.orphans = nil
}

// tailDirSeen is a directory of the tails by name and by what it is, read
// from the handle the keeper holds open on it.
type tailDirSeen struct {
	path string
	id   os.FileInfo
}

func (k *tailKeeper) makeDir() (string, error) {
	if k.dir == "" {
		// Made here, by this process, under a name no one could have made
		// before (0700): a fixed name under a shared temporary directory is
		// one another user can make first, and then own.
		dir, err := os.MkdirTemp(k.parent, "bintrail-tails-")
		if err != nil {
			return "", err
		}
		// Locked before any file is written into it: until then only its
		// age keeps it from another process's sweep (sweepTailDirs).
		lock, err := lockTailDir(dir)
		if err != nil {
			tailDirLockWarn.Do(func() {
				slog.Warn("Engine Routing: the directory of the copy's tails could not be locked; another process's start "+
					"keeps it only while a tail changed in the last 30 minutes, and this one makes it again if it is removed",
					"dir", dir, "error", err)
			})
		}
		k.dir, k.dirLock = dir, lock
		if lock != nil {
			if id, err := lock.Stat(); err == nil {
				k.dirNow.Store(&tailDirSeen{path: dir, id: id})
			}
		}
	}
	return k.dir, nil
}

// tailDirLockWarn says once per process that a directory could not be
// locked: every keeper of the process would fail the same way.
var tailDirLockWarn sync.Once

// dirGoneLocked says the directory k made is no longer there: removed under
// it (by hand, by a cleaner of the temporary directory, by the sweep of a
// version from before the lock), or replaced by another under its name. Its
// tails' files went with it. A Stat that fails otherwise cannot tell, and the
// next write says so.
func (k *tailKeeper) dirGoneLocked() bool {
	if k.dir == "" {
		return false
	}
	now, err := os.Stat(k.dir)
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	if !now.IsDir() {
		return true
	}
	if k.dirLock == nil {
		return false
	}
	held, err := k.dirLock.Stat()
	return err == nil && !os.SameFile(held, now)
}

// removeDirAfter removes k's directory once d has passed, the time a statement
// may still read its last version, and only then lets its lock go: let go
// before, an idle directory is another process's to sweep while a statement
// reads it. The directory is the one k has when d has passed, as a build
// still running when k was closed may have made it.
func (k *tailKeeper) removeDirAfter(d time.Duration) {
	time.AfterFunc(d, func() {
		k.mu.Lock()
		dir, lock := k.dir, k.dirLock
		k.mu.Unlock()
		if dir != "" {
			if err := os.RemoveAll(dir); err != nil {
				// What stays, no process holds: the sweep of a later start
				// removes it once it is 30 minutes old.
				slog.Debug("Engine Routing: a replaced keeper's tails could not be removed", "dir", dir, "error", err)
			}
		}
		if lock != nil {
			lock.Close()
		}
	})
}

// retire moves every file of e's chain among the old ones.
func (k *tailKeeper) retire(e *tailEntry) {
	for _, p := range e.segs {
		e.old = append(e.old, tailOldFile{p, k.now()})
	}
	e.segs, e.segRows = nil, 0
}

// drop retires every file of e, which is being replaced or forgotten.
func (k *tailKeeper) drop(e *tailEntry) {
	if e == nil {
		return
	}
	k.retire(e)
	k.orphans = append(k.orphans, e.old...)
	e.old = nil
}

// dropAll forgets every tail, keeping their files until no statement reads
// them.
func (k *tailKeeper) dropAll() {
	k.drops.Add(1)
	k.dropBuilds()
	for key, e := range k.tables {
		k.drop(e)
		delete(k.tables, key)
	}
	k.mark, k.through = tailMark{}, time.Time{}
}

// forgetIdle forgets the tails no statement asked for in a while: they are
// not folded for nothing, and the next statement over one builds it again.
func (k *tailKeeper) forgetIdle() {
	cutoff := k.now().Add(-k.idle)
	for key, e := range k.tables {
		if e.used.Before(cutoff) {
			k.drop(e)
			delete(k.tables, key)
		}
	}
	// And a failed build no statement asked for since: a running one is
	// installed, then forgotten like any tail.
	for key, b := range k.builds {
		if !b.running && b.asked.Before(cutoff) {
			delete(k.builds, key)
		}
	}
}

// tidy forgets idle tails and removes old versions without waiting for a
// statement to refresh: a server nobody queries any more would otherwise
// keep its last tails for as long as the process runs (#2407).
func (k *tailKeeper) tidy() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.forgetIdle()
	k.collect()
}

// collect removes the files replaced longer ago than a statement may still
// read them.
func (k *tailKeeper) collect() {
	cutoff := k.now().Add(-k.keepOld)
	keep := func(files []tailOldFile) []tailOldFile {
		out := files[:0]
		for _, f := range files {
			if f.at.After(cutoff) {
				out = append(out, f)
				continue
			}
			if err := os.Remove(f.path); err != nil && !os.IsNotExist(err) {
				slog.Debug("Engine Routing: an old version of a table's tail could not be removed", "path", f.path, "error", err)
			}
		}
		return out
	}
	for _, e := range k.tables {
		e.old = keep(e.old)
	}
	k.orphans = keep(k.orphans)
}
