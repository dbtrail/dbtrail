package console

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/views"
)

// A statement does not bring the tails up to date itself: it reads the
// version the keeper's follower last published. Bringing them up to date
// reads the index (its newest event, the events after the cursor, which
// tables changed definition) and writes every changed tail again, whole; on
// a table under a steady write load that is every statement, and on the
// statement's clock it cost more than laying the tail over the copy did. The
// follower does it in the background, about once a second while statements
// ask for tails, so an answer can be that much older than the index.
const (
	// tailFollowEvery is the pause between the end of one update and the
	// start of the next.
	tailFollowEvery = time.Second
	// tailFollowIdle is how long the follower goes on after the last
	// statement that asked for a table's tail: a table no statement asked for
	// in that long is left out, and with none left the follower stops.
	//
	// Minutes, not seconds: a client's statements can sit on MySQL for
	// minutes (a report the copy refuses, a long forward) and ask for no
	// tail all that while. Had the follower stopped, the client's next
	// statement on the copy would have to bring minutes of changes up to date
	// within its own small budget (copyUnchangedTimeout), which under a
	// steady write load it cannot, and would read the published copy, as
	// old as the last snapshot. Measured on a 100-warehouse CH-benCHmark at
	// 500 tx/s: with one minute, answers were 200 to 330 s behind the source.
	// An update with no new events is one read of the index's newest event;
	// the keeper forgets an unused tail on its own, longer clock (tailIdle).
	tailFollowIdle = 15 * time.Minute
	// tailFollowSlowEvery is the pause between updates once no statement has
	// asked for a tail in tailFollowIdle, and tailFollowSlowIdle how long
	// after the last statement the follower goes on at that pace (#3645).
	//
	// When the follower stopped at tailFollowIdle, the first statement after
	// it brought the tail up to date on its own clock: every change written
	// since the follower stopped, read from the index. Measured with one
	// UPDATE of 300 rows a second and a report that takes 0.7 s: 1.6 s after
	// 17 minutes with no statement, 3.3 s after 22 (past the statement's 2 s
	// for it), and after 32 minutes, with the tail forgotten (tailIdle), 5.5
	// s and the answer was MySQL's. At this pace the first statement has at
	// most this pause of changes to read, and the cost while nobody asks is
	// one update every ten seconds: with no change written, one read of the
	// index's newest event.
	//
	// A day, not for ever: a server nobody queries any more keeps no tail
	// (#2407), and a report run once a day finds its tail up to date.
	tailFollowSlowEvery = 10 * time.Second
	tailFollowSlowIdle  = 24 * time.Hour
	// tailFollowTimeout bounds one update; one that runs out keeps what it
	// folded (the cursor moves with every page) and publishes nothing.
	tailFollowTimeout = 30 * time.Second
	// tailRelistEvery is how often the follower lists the copy for a cut
	// newer than the one statements last read (#3682). A table's tail is
	// pruned to a newer cut only when an update is over it, and the follower
	// only knew the cuts statements read: between two statements a refresh
	// every minute published cuts it never saw, so the tail held every change
	// since the cut the last statement read and stopped over its budget. On
	// a table at 3,000 changes a second, read every 5 minutes, that was
	// 500,000 keys about 160 s after each statement. Seconds, not one listing
	// per update: a refresh publishes at most once a minute, and the listing
	// reads the snapshot directories.
	tailRelistEvery = 10 * time.Second
)

// tailPublish is what the follower last published, and what statements asked
// for since. Its own lock, never held across an update: a statement takes it
// while an update holds the keeper's.
type tailPublish struct {
	mu sync.Mutex
	// asked are the tables statements read, by tailKey, as the last one to
	// ask saw them (its cut), and when.
	asked map[string]tailAsk
	// views are the last update's, by tailKey; nil when there is none to
	// read (no update yet, the last one failed, the follower stopped).
	views map[string]tailView
	// cuts are the cuts the last update brought the tails up to date over,
	// by tailKey, views or not: a view is read only over its own cut, and a
	// table the update was asked for that has no view (refused, building)
	// does not wake the follower again.
	cuts map[string]string
	// running while the follower's goroutine is.
	running bool
	// gen numbers the updates as they start, pubGen is the one published;
	// updating, since started, while the last one to start runs, and stuck
	// once that was said to run past its deadline.
	gen, pubGen     uint64
	updating, stuck bool
	started         time.Time
	// panics in a row ended the follower; none starts before restartAt.
	panics    int
	restartAt time.Time
	// auto starts the follower on demand. Off in tests, which step it
	// (followOnce).
	auto                  bool
	every, idle, deadline time.Duration
	// slowEvery and slowIdle: past idle with no statement, the follower
	// goes on at slowEvery until slowIdle has passed since the last one
	// (#3645); slowIdle 0, or not over idle, stops it at idle. slow says
	// the last update found no statement within idle, so the next pause is
	// slowEvery; the first statement to read while it is set clears it,
	// wakes the follower and brings the tails up to date itself (latest).
	slowEvery, slowIdle time.Duration
	slow                bool
	// building are, by tailKey, the tables the last update said have no
	// view only because their tail is being built over their cut
	// (refreshWithinBuilding); nil when the last update failed.
	building map[string]bool
	// wake cuts the follower's pause short: one pending wake, however many
	// statements asked. pubCh is closed at every publish and replaced, so a
	// statement can wait for the next one.
	wake  chan struct{}
	pubCh chan struct{}
	// okAt is when an update last published without an error: views kept
	// over failures are kept only while their files are (tailKeepOld).
	okAt time.Time
	// pubBegan is when the update whose views are published began, no later
	// than its first read of the index (#2645). Not moved by a failed
	// update: the views kept then are the earlier one's.
	pubBegan time.Time
	// prevOn keeps in prev, by tailKey, each table's views as last published
	// over an earlier cut (tail_previous_copy.go); the MySQL keeper sets it.
	// pubDrops is the keeper's drops when the update whose views are
	// published ended: the views are of tails started over since when it
	// has another.
	prevOn   bool
	prev     map[string]tailPrev
	pubDrops uint64
	// relist lists the copy's tables at its newest snapshot, as a statement
	// reads them (followNewestCuts); nil: the follower follows the cuts
	// statements read, and only those (a PostgreSQL keeper sets none). relistedAt is when the last listing
	// began.
	relist      func(context.Context) ([]views.BaselineTable, error)
	relistEvery time.Duration
	relistedAt  time.Time
	// relistErr is the last listing's error, "" when it listed: a failure
	// is said once, not every relistEvery. relistOff is set when a listing
	// panicked: setRelist, which every statement calls, does not set it
	// again.
	relistErr string
	relistOff bool
}

type tailAsk struct {
	table views.BaselineTable
	at    time.Time
}

func newTailPublish() tailPublish {
	return tailPublish{every: tailFollowEvery, idle: tailFollowIdle, deadline: tailFollowTimeout,
		relistEvery: tailRelistEvery, wake: make(chan struct{}, 1), pubCh: make(chan struct{})}
}

// setRelist sets how the follower lists the copy (followNewestCuts).
func (k *tailKeeper) setRelist(relist func(context.Context) ([]views.BaselineTable, error)) {
	k.pub.mu.Lock()
	if !k.pub.relistOff {
		k.pub.relist = relist
	}
	k.pub.mu.Unlock()
}

// followNewestCuts moves each table statements asked for onto the cut the
// copy's newest snapshot has for it, as if a statement had read it there, so
// the next update prunes its tail to that cut (or builds it there) instead of
// folding every change since the cut the last statement read (#3682).
//
//   - At most once per relistEvery, and only for tables already asked for: a
//     listing never adds a tail no statement wanted.
//   - Only forward: the listed cut's snapshot must be later than the asked
//     one's, both as their directories say (snapshotOfCut). A listing that
//     read an older snapshot (the newest unreadable, a bundle that lists
//     another location) moves nothing back, so a listing that skipped
//     directories it could not read is followed for what it did read.
//   - An ask recorded after the listing began is the statement's own and
//     stays. When a table was asked is not moved: one no statement reads
//     still leaves the follower after idle.
//   - A listing that fails or panics moves nothing. A failure is said once
//     (and again when it changes, and when listing works again): while it
//     lasts the tails follow the cuts statements read, as before #3682. A
//     panic turns the listing off for this keeper (relistOff), so the
//     updates go on; a listing slower than tailSlowUpdate is said, since
//     the next update waits for it.
func (k *tailKeeper) followNewestCuts(ctx context.Context) {
	p := &k.pub
	p.mu.Lock()
	due := p.relist != nil && len(p.asked) > 0 && (p.relistedAt.IsZero() || k.now().Sub(p.relistedAt) >= p.relistEvery)
	relist := p.relist
	if due {
		p.relistedAt = k.now()
	}
	began := p.relistedAt
	p.mu.Unlock()
	if !due {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, baselineListTimeout)
	start := time.Now()
	tables, stack, err := relistRecovered(ctx, relist)
	took := time.Since(start)
	cancel()
	if took >= tailSlowUpdate {
		slog.Info("Engine Routing: listing the copy for newer snapshots was slow; the tails' next update waited for it", "took", took)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case stack != "":
		p.relist, p.relistOff, p.relistErr = nil, true, ""
		slog.Error("Engine Routing: listing the copy for newer snapshots panicked; the tails follow the snapshots statements read until the process restarts",
			"error", err, "stack", stack)
		return
	case err != nil:
		if k.life.Err() != nil {
			return
		}
		if err.Error() != p.relistErr {
			slog.Warn("Engine Routing: the copy could not be listed for newer snapshots; until it can, a table's tail follows the snapshot the last statement read, and a busy table's tail can stop over its budget between statements",
				"error", err)
		}
		p.relistErr = err.Error()
		return
	case p.relistErr != "":
		slog.Info("Engine Routing: the copy is listed for newer snapshots again")
		p.relistErr = ""
	}
	for _, t := range tables {
		key := tailKey(t.Schema, t.Table)
		a, ok := p.asked[key]
		if !ok || !a.at.Before(began) || !cutIsNewer(tailCutOf(t), tailCutOf(a.table)) {
			continue
		}
		p.asked[key] = tailAsk{table: t, at: a.at}
	}
}

// cutIsNewer says whether cut is in a later snapshot than than, as their
// directories say; false when either cannot be told.
func cutIsNewer(cut, than string) bool {
	at, ok := snapshotOfCut(cut)
	was, wasOK := snapshotOfCut(than)
	return ok && wasOK && at.After(was)
}

// relistRecovered calls relist, and turns a panic into an error with its
// stack: relist runs on the follower's goroutine, whose own recover would
// stop every update.
func relistRecovered(ctx context.Context, relist func(context.Context) ([]views.BaselineTable, error)) (tables []views.BaselineTable, stack string, err error) {
	defer func() {
		if r := recover(); r != nil {
			tables, stack, err = nil, string(debug.Stack()), fmt.Errorf("panic: %v", r)
		}
	}()
	tables, err = relist(ctx)
	return tables, "", err
}

// wakeFollower ends the follower's pause now, so its next update starts as
// soon as the running one (if any) ends. Many calls before it wakes are one
// wake.
func (k *tailKeeper) wakeFollower() {
	select {
	case k.pub.wake <- struct{}{}:
	default:
	}
}

// nextPublish is closed at the next publish (or when the keeper closes).
func (k *tailKeeper) nextPublish() <-chan struct{} {
	k.pub.mu.Lock()
	defer k.pub.mu.Unlock()
	return k.pub.pubCh
}

// tailState is what the last update said of a table a statement reads
// that has no published view: being built over its cut, known not to have
// a tail now (asked over this cut, not being built), or not known (not
// asked over this cut yet, or the last update failed).
type tailState int

const (
	tailUnknown tailState = iota
	tailBuilding
	tailNone
)

// stateOf is tailState for t, over the cut t is read at.
func (k *tailKeeper) stateOf(t views.BaselineTable) tailState {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	key := tailKey(t.Schema, t.Table)
	if c, ok := p.cuts[key]; !ok || c != tailCutOf(t) || p.building == nil {
		return tailUnknown
	}
	if p.building[key] {
		return tailBuilding
	}
	return tailNone
}

// publishedSince says whether the published views come from an update that
// began at or after since.
func (k *tailKeeper) publishedSince(since time.Time) bool {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.views != nil && !p.pubBegan.Before(since)
}

// waitPublishedSince waits until an update that began at or after since has
// published views, and says whether one did before ctx ended (#2645).
func (k *tailKeeper) waitPublishedSince(ctx context.Context, since time.Time) bool {
	for {
		ch := k.nextPublish()
		if k.publishedSince(since) {
			return true
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return false
		case <-k.life.Done():
			return false
		}
	}
}

// markPublishedLocked wakes the statements waiting for a publish (p.mu held).
func (p *tailPublish) markPublishedLocked() {
	close(p.pubCh)
	p.pubCh = make(chan struct{})
}

// latest is what a statement over read reads of the tails: the follower's
// last version of each, when it was brought up to date over the cut the
// statement reads. A table the last update was not asked for, or asked for
// over another cut (a refresh published since), has none: the statement then
// brings them up to date itself, within d, as every statement did before the
// follower (a statement after a minute with none, the first after a newer
// snapshot), so a client that asks less often than the follower lives still
// reads tails; unless an update is running, which publishes them for the
// statements after. Every other statement reads nothing of the index and never
// waits, but the one that ends the follower's long pause while an update
// runs, which waits within d for the follower's next (#3873). The follower is
// started if it is not running.
func (k *tailKeeper) latest(ctx context.Context, d time.Duration, read []views.BaselineTable) map[string]tailView {
	// Before the look at what is published: an update that began at or
	// after it read the index no earlier than this statement arrived.
	since := k.now()
	out, wake := k.published(read)
	paused := false
	if len(read) > 0 && k.endLongPause() {
		// The follower was in its long pause (#3645), so the version
		// published can be that pause old: the statement brings the tails
		// up to date itself, as for a table the follower does not have, and
		// the follower's next update starts now, at the usual pace again,
		// for the statements after this one.
		k.wakeFollower()
		wake, paused = true, true
	}
	if !wake {
		return out
	}
	// Within d counted from here, the wait for the keeper's lock included.
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	if !k.lockUnlessUpdating(ctx) {
		// Not behind it: the update that runs publishes them, and the
		// statement does not wait out a read the follower may take its whole
		// deadline over.
		if !paused {
			return out
		}
		// Out of the long pause it is another matter (#3873): the update
		// that runs may be the one that began the pause, which read the
		// index before this statement arrived, and what is published is
		// then the long pause old, not the usual one. The follower, woken
		// above, starts an update as soon as that one ends: the statement
		// waits for it, within d, and reads the version published as
		// before when d runs out first.
		if k.waitPublishedSince(ctx, since) {
			out, _ = k.published(read)
		}
		return out
	}
	k.follow(ctx, d, true)
	out, _ = k.published(read)
	return out
}

// endLongPause says whether the follower was in its long pause
// (tailPublish.slow), and ends it: one statement brings the tails up to date
// for it, not every statement until the follower's next update.
func (k *tailKeeper) endLongPause() bool {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	was := p.slow
	p.slow = false
	return was
}

// lockUnlessUpdating takes the keeper's lock for a statement's own update,
// and says whether it did: not while an update runs, and not past ctx. An
// update holds that lock for as long as its read of the index takes, up to
// the follower's deadline (and past it on a write, which takes no context).
// Asking whether one runs and then waiting for the lock was not enough: the
// follower that published just started, or one whose pause ended, can mark
// itself running and take the lock between the two, and the statement then
// waited out that read whole, many times its own d. Here the lock is only
// tried, never waited for, and an update marked running ends the try.
func (k *tailKeeper) lockUnlessUpdating(ctx context.Context) bool {
	p := &k.pub
	var tick *time.Ticker
	for {
		p.mu.Lock()
		running := p.updating
		p.mu.Unlock()
		if running {
			return false
		}
		if k.mu.TryLock() {
			return true
		}
		// Held and no update said to run: mostly briefly (a build
		// installing, the directory checked), so the try is made again. It
		// can also be an update whose running mark a later one, finished
		// first, cleared; the try then ends with ctx, never past d.
		if tick == nil {
			tick = time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return false
		case <-k.life.Done():
			return false
		}
	}
}

// published is latest without the update: the views over read's cuts, and
// whether a table of read was not in the last update over its cut.
func (k *tailKeeper) published(read []views.BaselineTable) (map[string]tailView, bool) {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	if k.life.Err() != nil {
		return nil, false
	}
	now := k.now()
	if p.asked == nil {
		p.asked = map[string]tailAsk{}
	}
	out := map[string]tailView{}
	wake := false
	for _, t := range read {
		key, cut := tailKey(t.Schema, t.Table), tailCutOf(t)
		p.asked[key] = tailAsk{table: t, at: now}
		if c, ok := p.cuts[key]; !ok || c != cut {
			wake = true
			continue
		}
		if v, ok := p.views[key]; ok {
			out[key] = v
		}
	}
	switch {
	case p.updating && !p.stuck && now.Sub(p.started) > 2*p.deadline:
		// Its read does not end on its deadline (a write takes no context):
		// statements keep the last version, older at every one, and nothing
		// else would say so.
		p.stuck = true
		slog.Warn("Engine Routing: bringing the copy's tails up to date runs far past its deadline; statements read the last version until it ends",
			"running_for", now.Sub(p.started))
	case p.auto && !p.running && !now.Before(p.restartAt):
		p.running = true
		go k.runFollower()
	}
	return out, wake
}

// followOnce brings the tails statements asked for in the last idle up to
// date, within d, and publishes them, and says whether there were any. With
// none it publishes nothing and, in the same hold of the lock, marks the
// follower stopped, so a statement that asks after starts it again. Of two
// updates that overlap (a statement's and the follower's), the one that
// started last is published.
func (k *tailKeeper) followOnce(ctx context.Context, d time.Duration) bool {
	return k.follow(ctx, d, false)
}

// follow is followOnce; held says the caller holds the keeper's lock
// (lockUnlessUpdating), which follow lets go.
func (k *tailKeeper) follow(ctx context.Context, d time.Duration, held bool) bool {
	p := &k.pub
	// Before the update's first read of the index, so that a statement
	// waiting for an update begun after a moment never takes one that read
	// the index before it (waitPublishedSince).
	began := k.now()
	// The lock is let go however this ends, a panic included: runFollower
	// recovers from one, and a lock kept would stop every update after.
	unlock := func() {}
	if held {
		unlock = sync.OnceFunc(k.mu.Unlock)
		defer unlock()
	}
	tables, cuts, gen := k.toFollow()
	if tables == nil {
		return false
	}
	if !held {
		k.mu.Lock()
		unlock = sync.OnceFunc(k.mu.Unlock)
		defer unlock()
	}
	got, building, dropped, err := k.refreshWithinBuildingLocked(ctx, d, tables)
	drops := k.drops.Load()
	unlock()
	if k.life.Err() == nil {
		// Not a keeper closed under its update: nothing reads it any more.
		k.note(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if gen == p.gen {
		p.updating, p.stuck = false, false
	}
	if gen < p.pubGen {
		return true
	}
	p.pubGen = gen
	defer p.markPublishedLocked()
	p.keepPrevLocked(cuts)
	if err != nil {
		// The last views published stay, where their cut is still the one
		// statements read: older than the index by the time the update took,
		// and saying how old (their through), which a statement reading the
		// snapshot alone in their place would not. Dropping them sent every
		// statement back minutes, to the snapshot, until an update succeeded,
		// with nothing in the answer to say so (the update that failed may be
		// a statement's own, run in its 2 s). The cuts move: statements do
		// not wake the follower for tables it just failed on, which it tries
		// again in its own time.
		kept := map[string]tailView{}
		if dropped || k.now().Sub(p.okAt) > k.keepOld/2 {
			// dropped: the update started every tail over (the index was
			// rebuilt, the directory removed) before it failed, and the last
			// views are of what it threw away. Past half of keepOld: replaced
			// versions are removed after it, and the files these views read
			// may be the next to go.
			p.views = nil
		}
		for key, v := range p.views {
			if c, ok := p.cuts[key]; ok && c == cuts[key] {
				kept[key] = v
			}
		}
		if len(kept) == 0 {
			kept = nil
		}
		// What was being built is not known any more: a statement waits
		// for the next update to say.
		p.building = nil
		p.views, p.cuts = kept, cuts
		return true
	}
	p.views, p.cuts, p.building, p.okAt, p.pubBegan, p.pubDrops = got, cuts, building, k.now(), began, drops
	return true
}

// toFollow is the tables of the next update with their cuts and the update's
// number, nil when no statement asked in idle (the follower is then marked
// stopped).
func (k *tailKeeper) toFollow() ([]views.BaselineTable, map[string]string, uint64) {
	p := &k.pub
	p.mu.Lock()
	defer p.mu.Unlock()
	now := k.now()
	recent := now.Add(-p.idle)
	cutoff := recent
	if p.slowIdle > p.idle && p.slowEvery > 0 {
		cutoff = now.Add(-p.slowIdle)
	}
	var tables []views.BaselineTable
	cuts := map[string]string{}
	// slow: no statement asked for any table within idle.
	slow := true
	for key, a := range p.asked {
		if a.at.Before(cutoff) {
			delete(p.asked, key)
			continue
		}
		if !a.at.Before(recent) {
			slow = false
		}
		tables = append(tables, a.table)
		cuts[key] = tailCutOf(a.table)
	}
	if len(tables) == 0 {
		p.views, p.cuts, p.running, p.slow = nil, nil, false, false
		return nil, nil, 0
	}
	p.slow = slow
	p.gen++
	p.updating, p.stuck, p.started = true, false, k.now()
	return tables, cuts, p.gen
}

// runFollower is the follower's goroutine: an update, a pause of every (or
// less, when a statement wakes it), until no statement has asked in idle or
// the keeper is closed. Its last act is to publish nothing, so a statement
// never reads a version no follower keeps up to date. A panic ends it like
// that too: left marked running, no statement would start another and every
// statement would read the copy without tails until the process restarts.
// The next one starts after a wait that doubles with each panic in a row, and
// only the first of a run is said with its stack: one that recurs would
// otherwise log a stack per statement.
func (k *tailKeeper) runFollower() {
	p := &k.pub
	stopped := func() {
		p.mu.Lock()
		p.views, p.cuts, p.running, p.slow = nil, nil, false, false
		p.markPublishedLocked()
		p.mu.Unlock()
	}
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		p.mu.Lock()
		p.views, p.cuts, p.running, p.updating, p.slow = nil, nil, false, false, false
		p.markPublishedLocked()
		p.panics++
		wait := k.retryWait(p.panics)
		p.restartAt = k.now().Add(wait)
		n := p.panics
		p.mu.Unlock()
		k.note(fmt.Errorf("keeping them up to date stopped on a panic: %v", r))
		attrs := []any{"error", fmt.Sprint(r), "panics", n, "restart_in", wait}
		if n == 1 {
			attrs = append(attrs, "stack", string(debug.Stack()))
		}
		slog.Error("Engine Routing: keeping the copy's tails up to date stopped on a panic; a statement starts it again", attrs...)
	}()
	for {
		if k.life.Err() != nil {
			stopped()
			return
		}
		if !k.followOnce(k.life, p.deadline) {
			return
		}
		// After the update, never before it: a statement that woke the
		// follower waits for that update, not for a listing.
		k.followNewestCuts(k.life)
		p.mu.Lock()
		if p.pubGen > 0 && p.views != nil {
			p.panics = 0
		}
		pause := p.every
		if p.slow {
			pause = p.slowEvery
		}
		p.mu.Unlock()
		select {
		case <-k.life.Done():
			stopped()
			return
		case <-time.After(pause):
		case <-p.wake:
		}
	}
}
