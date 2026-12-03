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
	resolveSnapshotCut = func(ctx context.Context, db *sql.DB, at time.Time, floored bool) (*query.BinlogPos, error) {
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

// FoldPagesForTest records the page size each window fold is given (#3445).
// For a run of one table at a time: not safe for concurrent folds.
func FoldPagesForTest(into *[]int) (restore func()) {
	prev := foldWindow
	foldWindow = func(ctx context.Context, fc foldConfig) (*foldResult, error) {
		*into = append(*into, fc.BatchSize)
		return prev(ctx, fc)
	}
	return func() { foldWindow = prev }
}
