package reconstruct

import (
	"context"
	"database/sql"
	"sync/atomic"
	"time"

	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/query"
)

// StubLinkFileForTest swaps the hard-link primitive carryForward tries first,
// so an external test can force the copy fallback through the REAL fold. Every
// test machine has one filesystem, so without the stub os.Link always succeeds
// and the fold-level copy arm never executes anywhere (the same blindness that
// let `return nil` replace the copy and pass both tiers — see linkFile's doc).
// Test-only by construction: _test.go files never build into the shipped
// package.
func StubLinkFileForTest(fn func(oldname, newname string) error) (restore func()) {
	prev := linkFile
	linkFile = fn
	return func() { linkFile = prev }
}

// CountSnapshotCutsForTest wraps the cut resolver the fold calls, so an
// external test can assert one fold resolves exactly one cut (#1635). A second
// resolution against a quiet index returns the same coordinate and is
// otherwise invisible.
//
// The counter is atomic: tables fold concurrently, and a regression that
// resolved once per table would bump it from several goroutines at once.
func CountSnapshotCutsForTest(calls *atomic.Int32) (restore func()) {
	prev := resolveSnapshotCut
	resolveSnapshotCut = func(ctx context.Context, db *sql.DB, at time.Time, floored bool) (*query.BinlogPos, uint64, error) {
		calls.Add(1)
		return prev(ctx, db, at, floored)
	}
	return func() { resolveSnapshotCut = prev }
}

// CountFoldWindowsForTest wraps the window fold, so an external test can assert
// that a table whose positional window is empty by construction never queries
// the index (#1689). The empty change map such a fetch would return is
// indistinguishable from the skip in every report field, which is why the call
// itself has to be counted.
//
// It wraps BOTH fold call sites — the baseline merge and the binlog-only
// fallback — so a run that falls back counts too.
//
// Atomic for the same reason as CountSnapshotCutsForTest: tables fold
// concurrently.
func CountFoldWindowsForTest(calls *atomic.Int32) (restore func()) {
	prev := foldWindow
	foldWindow = func(ctx context.Context, fc foldConfig) (*foldResult, error) {
		calls.Add(1)
		return prev(ctx, fc)
	}
	return func() { foldWindow = prev }
}

// CountManifestReuseForTest wraps the manifest writer so an external test can
// see, per run, how many files' digests came from a prior snapshot and how
// many were hashed (#1717). The writer runs once per run on the caller's
// goroutine, after the folds, so a plain variable is enough.
func CountManifestReuseForTest(into *baselineintegrity.ManifestStats) (restore func()) {
	prev := manifestWriter
	manifestWriter = func(dir string, priors []string) (baselineintegrity.ManifestStats, error) {
		st, err := prev(dir, priors)
		*into = st
		return st, err
	}
	return func() { manifestWriter = prev }
}

// AfterDestructiveDDLCheckForTest runs fn right after each table's
// destructive-DDL check (#1912).
func AfterDestructiveDDLCheckForTest(fn func()) (restore func()) {
	prev := afterDestructiveDDLCheck
	afterDestructiveDDLCheck = fn
	return func() { afterDestructiveDDLCheck = prev }
}

// CountPGRowsPutAwayForTest wraps the fold so an external test sees how many
// changed rows a PostgreSQL fold held as bytes (#3447), counted as the fold
// returns, before anything reads them: a fold that stopped putting rows away
// counts none. Atomic: tables fold concurrently.
func CountPGRowsPutAwayForTest(n *atomic.Int64) (restore func()) {
	prev := foldWindow
	foldWindow = func(ctx context.Context, fc foldConfig) (*foldResult, error) {
		r, err := prev(ctx, fc)
		if r != nil && r.pgPacked != nil {
			n.Add(int64(len(r.pgPacked.rows)))
		}
		return r, err
	}
	return func() { foldWindow = prev }
}

// WithoutCutByIDForTest makes the snapshots written until restore carry no
// cut by id, as a build before #3497 wrote them, so the updates from them are
// read by binlog position: what keeps the rule by position under test.
func WithoutCutByIDForTest() (restore func()) {
	prev := stampsCutEventID
	stampsCutEventID = false
	return func() { stampsCutEventID = prev }
}

// ResetWaitWarnsForTest forgets every wait already said at Warn
// (waitWarnDue), so a test that looks for the Warn does not depend on which
// test of the same binary warned about the same table and read before it.
func ResetWaitWarnsForTest() {
	waitWarnMu.Lock()
	defer waitWarnMu.Unlock()
	clear(waitWarned)
}

// SetAfterAdoptionHookForTest runs fn in a table's run right after it took
// its base from a stage (#3681), so an external test can panic there.
func SetAfterAdoptionHookForTest(fn func(schema, table string)) (restore func()) {
	prev := afterAdoptionHook
	afterAdoptionHook = fn
	return func() { afterAdoptionHook = prev }
}

// ShortStoredValuesWalkForTest makes the walk of #3836 read page changes per
// query and end after strangers changes read with another snapshot.
func ShortStoredValuesWalkForTest(page, strangers int) (restore func()) {
	p, s := storedWalkPage, storedWalkStrangers
	storedWalkPage, storedWalkStrangers = page, strangers
	return func() { storedWalkPage, storedWalkStrangers = p, s }
}
