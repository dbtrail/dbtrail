package console

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/snapshotdir"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// The MySQL port's statements over a copy just published (#3378). Its tails
// take an update to be laid over it, which after a refresh can take tens of
// seconds (a long update of the old tails runs first, and the next folds what
// was indexed meanwhile). The tails already published over the copy before
// are still there all that time: files are only added or retired, and a
// retired one is kept for tailKeepOld. So until the newer copy's tails are
// ready, a statement runs over the copy before it, with those tails, and does
// not wait.
//
// The statement runs again, whole, on that one copy (runSQLAt with its time,
// the way a statement over unmerged changes does, #2210): its tables, hidden
// rules, pin, checks and age are then all the earlier copy's, never two
// copies' in one answer.

// tailPrevLimit is how long after the index was read for them the tails of
// the copy before may still be read. A statement with none to wait for would
// otherwise read older and older ones behind a follower that fails. Two of
// the follower's deadlines, the point where the keeper itself says an update
// is stuck: one update that was running when the copy was published, and one
// that lays the tails over it.
const tailPrevLimit = 2 * tailFollowTimeout

// tailPrev is a table's tail as last published over cut, by an update that
// began, no later than its read of the index, at began.
type tailPrev struct {
	view  tailView
	cut   string
	began time.Time
	// drops is the keeper's when the update ended: with another since, every
	// tail was started over, and this one is of an index, or in a directory,
	// that is gone.
	drops uint64
}

// keepPrevLocked keeps the views about to be replaced whose table the update
// was asked for over another cut. p.mu held.
func (p *tailPublish) keepPrevLocked(cuts map[string]string) {
	if !p.prevOn {
		return
	}
	for key, v := range p.views {
		if cut, ok := cuts[key]; ok && cut != p.cuts[key] {
			if p.prev == nil {
				p.prev = map[string]tailPrev{}
			}
			p.prev[key] = tailPrev{view: v, cut: p.cuts[key], began: p.pubBegan, drops: p.pubDrops}
		}
	}
}

// previousCopy is a copy a statement reads in place of the newest, with the
// tails published over it.
type previousCopy struct {
	at time.Time
	// keeper and drops are the tails' own: another keeper, or one that
	// started every tail over, does not lay them.
	keeper *tailKeeper
	drops  uint64
	tails  map[string]tailPrev
	// newest are the statement's tables as the newest copy has them.
	newest map[string]views.BaselineTable
}

// previous is the copy before snapshot with a tail published for every table
// of read (the newest copy's), or nil: when they need not be waited for, when
// the tails are not all of one earlier copy and one instant, when they are
// older than tailPrevLimit, or when they hold less than floor, the index
// event the connection has already read through. A copy earlier than
// notBefore was already followed by a newer one on the connection.
//
// It records what the statement reads, for the next update, and wakes the
// follower for a cut no update was asked for yet.
func (k *tailKeeper) previous(read []views.BaselineTable, snapshot, notBefore time.Time, floor uint64) *previousCopy {
	p := &k.pub
	p.mu.Lock()
	on := p.prevOn
	p.mu.Unlock()
	if !on || len(read) == 0 {
		return nil
	}
	out := p.previousOf(k.now(), k.drops.Load(), read, snapshot, notBefore, floor)
	if out == nil {
		return nil
	}
	if _, wake := k.published(read); wake {
		k.wakeFollower()
	}
	if k.life.Err() != nil {
		return nil
	}
	out.keeper = k
	return out
}

func (p *tailPublish) previousOf(now time.Time, drops uint64, read []views.BaselineTable, snapshot, notBefore time.Time, floor uint64) *previousCopy {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.tailsPendingLocked(read) {
		return nil
	}
	out := &previousCopy{drops: drops, tails: map[string]tailPrev{}, newest: map[string]views.BaselineTable{}}
	var through time.Time
	var throughID uint64
	for i, t := range read {
		key := tailKey(t.Schema, t.Table)
		e, ok := p.prev[key]
		if v, has := p.views[key]; has && p.cuts[key] != tailCutOf(t) {
			// Still the version last published: no update was asked for
			// the newer cut yet.
			e, ok = tailPrev{view: v, cut: p.cuts[key], began: p.pubBegan, drops: p.pubDrops}, true
		}
		at, named := snapshotOfCut(e.cut)
		switch {
		case !ok || !named || !at.Before(snapshot) || at.Before(notBefore):
			return nil
		case now.Sub(e.began) > tailPrevLimit || e.drops != drops:
			return nil
		case e.view.ThroughID == 0 || e.view.ThroughID < floor:
			return nil
		case i > 0 && (!at.Equal(out.at) || !e.view.Through.Equal(through) || e.view.ThroughID != throughID):
			// The event too: two updates within one second of the source
			// say the same time.
			return nil
		}
		out.at, through, throughID = at, e.view.Through, e.view.ThroughID
		out.tails[key], out.newest[key] = e, t
	}
	return out
}

// snapshotOfCut is the time of the snapshot a cut's first file is in
// (<root>/<snapshot>/<schema>/<table>.parquet), as its directory says it.
func snapshotOfCut(cut string) (time.Time, bool) {
	path, _, _ := strings.Cut(cut, "\x00")
	return snapshotdir.ParseTime(filepath.Base(filepath.Dir(filepath.Dir(path))))
}

// lay returns tables, the earlier copy's, with the tails of read laid over
// them, as statementTailsMark does. ok is false when read is not what the
// tails were published over: another file, another table, or a table whose
// shape the newest copy changed; or when the tails are no longer there: k is
// another keeper, every tail was started over, a file is gone.
func (pc *previousCopy) lay(k *tailKeeper, tables, read []views.BaselineTable) (out []views.BaselineTable, through time.Time, throughID uint64, ok bool) {
	if len(read) != len(pc.tails) || k != pc.keeper || k.drops.Load() != pc.drops || pc.filesGone() {
		return tables, time.Time{}, 0, false
	}
	for _, t := range read {
		key := tailKey(t.Schema, t.Table)
		e, has := pc.tails[key]
		if !has || e.cut != tailCutOf(t) || !sameShape(t, pc.newest[key]) {
			return tables, time.Time{}, 0, false
		}
		through, throughID = e.view.Through, e.view.ThroughID // previousOf: the same of all
	}
	out = make([]views.BaselineTable, len(tables))
	copy(out, tables)
	for i := range out {
		if e, has := pc.tails[tailKey(out[i].Schema, out[i].Table)]; has && len(e.view.Paths) > 0 {
			out[i].Tail = &views.TableTail{Paths: e.view.Paths, PK: e.view.PK}
		}
	}
	return out, through, throughID, true
}

// filesGone says a file of the tails is no longer there.
func (pc *previousCopy) filesGone() bool {
	for _, e := range pc.tails {
		for _, path := range e.view.Paths {
			if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
				return true
			}
		}
	}
	return false
}

// sameShape says whether two copies of one table differ in their files alone:
// the statement was screened for, and is named in, the newest copy's columns.
func sameShape(a, b views.BaselineTable) bool {
	for _, t := range []*views.BaselineTable{&a, &b} {
		t.Path, t.Rel, t.DeltaFiles, t.DeltaResolved = "", "", nil, nil
		t.Delta, t.DeltaLegacy, t.DeltaNoDead, t.DeltaNoRows, t.DeltaDeadRange, t.Tail = false, false, false, false, nil, nil
	}
	return reflect.DeepEqual(a, b)
}

// sqlPreviousCopy ends a statement's run on the newest copy: it is to run on
// an earlier one. phases is what that run paid.
type sqlPreviousCopy struct {
	copy   *previousCopy
	phases sqlParentPhases
}

func (e *sqlPreviousCopy) Error() string {
	return "the newest snapshot's recent changes are not ready yet; the one before it answers"
}

type previousCopyKey struct{}

// withPreviousCopy marks ctx as a run on pc. nil: one that must not be sent
// to an earlier copy.
func withPreviousCopy(ctx context.Context, pc *previousCopy) context.Context {
	return context.WithValue(ctx, previousCopyKey{}, pc)
}

// previousCopyOf is the copy ctx runs on (nil: the newest), and whether ctx
// was marked at all.
func previousCopyOf(ctx context.Context) (*previousCopy, bool) {
	pc, ok := ctx.Value(previousCopyKey{}).(*previousCopy)
	return pc, ok
}

type aloneSinceKey struct{}

// withAloneSince marks ctx with the newest snapshot an earlier answer of the
// connection read without tails for some table.
func withAloneSince(ctx context.Context, unixNano int64) context.Context {
	if unixNano == 0 {
		return ctx
	}
	return context.WithValue(ctx, aloneSinceKey{}, time.Unix(0, unixNano))
}

// statementPreviousCopy is the copy before in's that a statement over read
// runs on instead of waiting for in's tails, or nil. Not a statement that
// waits for the source's own position (#2645), which asks for what was just
// written; not one over the change log, which is not of one moment with an
// earlier copy; and never the PostgreSQL port's.
func (s *Server) statementPreviousCopy(ctx context.Context, k *tailKeeper, statement string, in views.Input, read []views.BaselineTable) *previousCopy {
	if _, marked := previousCopyOf(ctx); marked || s.freshWait > 0 || pgPortStatement(ctx) || sqlMentionsEvents(statement) {
		return nil
	}
	notBefore, _ := ctx.Value(aloneSinceKey{}).(time.Time)
	return k.previous(read, in.BaselineSnapshot, notBefore, seenFloor(ctx))
}

// previousCopyCannotAnswer says whether err is the earlier copy's, so that
// the newest one is to be asked as if there were none: it or its tails are no
// longer what they were, or it is past a limit. An error of the statement
// itself, or of its time, is the statement's.
func previousCopyCannotAnswer(ctx context.Context, err error, used string, pc *previousCopy) bool {
	if ctx.Err() != nil {
		return false
	}
	var refusal *sqlRefusal
	var behind *sqlBehindRefusal
	var changed *sqlChangedRefusal
	var query *sqlsandbox.QueryError
	var worker *sqlsandbox.WorkerError
	switch {
	case errors.As(err, &refusal), errors.As(err, &behind), errors.As(err, &changed):
		return true
	case errors.As(err, &query), errors.As(err, &worker):
		return sqlCopyGone(used) || pc.filesGone()
	}
	return false
}

// sqlSlotHold keeps a statement's slot between two runs of it.
type sqlSlotHold struct {
	// keep says whether the run that ended with this error is followed by
	// another in its slot; nil: none is.
	keep func(error) bool
	slot sqlSlot
}

type sqlSlotHoldKey struct{}

func (h *sqlSlotHold) wants(err error) bool {
	return h != nil && err != nil && h.keep != nil && h.keep(err)
}

// take is the slot held, nil when none is.
func (h *sqlSlotHold) take() sqlSlot {
	if h == nil {
		return nil
	}
	slot := h.slot
	h.slot = nil
	return slot
}

func (h *sqlSlotHold) release() {
	if slot := h.take(); slot != nil {
		slot.Release()
	}
}
