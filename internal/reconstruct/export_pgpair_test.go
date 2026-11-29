package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

// SetPGTableDeltas sets the PostgreSQL table delta switch for one test.
func SetPGTableDeltas(t *testing.T, on bool) {
	t.Helper()
	prev := pgTableDeltas
	pgTableDeltas = func() bool { return on }
	t.Cleanup(func() { pgTableDeltas = prev })
}

// SetPGChainMaxAge sets, for one test, how old a chain beside a PostgreSQL
// table file may be before it is folded into a new file.
func SetPGChainMaxAge(t *testing.T, d time.Duration) {
	t.Helper()
	prev := pgChainMaxAge
	pgChainMaxAge = d
	t.Cleanup(func() { pgChainMaxAge = prev })
}

// CountPGFoldsByEngine counts, for one test, the tables the engine wrote in
// full from a file and its delta; with on false the engine's fold fails
// instead, so the table is written the row-by-row way.
func CountPGFoldsByEngine(t *testing.T, on bool) *int {
	t.Helper()
	prev, n := pgFoldPair, new(int)
	pgFoldPair = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck, dst string, md map[string]string) (string, int64, error) {
		if !on {
			return "", 0, errors.New("the engine's fold is turned off for this test")
		}
		folded, total, err := prev(ctx, duck, base, dead, rows, key, dst, md)
		if err == nil {
			*n++
		}
		return folded, total, err
	}
	t.Cleanup(func() { pgFoldPair = prev })
	return n
}

// LosePGPositionOnce makes, for one test, the next pair written lose the
// file's row of key: its .pgdead does not take that row away, as a fault in
// finding the changed rows would leave it. The rows are found as they are
// at every later pair.
func LosePGPositionOnce(t *testing.T, key string) {
	t.Helper()
	prev, done := pgBasePositionsOf, false
	pgBasePositionsOf = func(ctx context.Context, db *sql.DB, basePath string, keyColumns []string, keys []string) (map[string]int64, error) {
		found, err := prev(ctx, db, basePath, keyColumns, keys)
		if err == nil && !done {
			if _, ok := found[key]; ok {
				delete(found, key)
				done = true
			}
		}
		return found, err
	}
	t.Cleanup(func() { pgBasePositionsOf = prev })
}

// SkewPGFoldTotal makes, for one test, every fold by the engine report one
// row more than it wrote, as a chain whose recorded count is wrong would
// meet it; the folds are counted.
func SkewPGFoldTotal(t *testing.T) *int {
	t.Helper()
	prev, n := pgFoldPair, new(int)
	pgFoldPair = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck, dst string, md map[string]string) (string, int64, error) {
		folded, total, err := prev(ctx, duck, base, dead, rows, key, dst, md)
		if err == nil {
			*n++
			total++
		}
		return folded, total, err
	}
	t.Cleanup(func() { pgFoldPair = prev })
	return n
}

// WithoutPGPairCheck makes, for one test, every pair written as a build
// before the check of each pair wrote it: not checked before it is
// published, and not marked checked in its footer.
func WithoutPGPairCheck(t *testing.T) {
	t.Helper()
	prev := pgPairCheckOff
	pgPairCheckOff = true
	t.Cleanup(func() { pgPairCheckOff = prev })
}

// CountPGChainChecks counts, for one test, the checks of a chain whose last
// pair is not marked checked (pgChainSound), and forgets the chains found
// sound before it.
func CountPGChainChecks(t *testing.T) *int {
	t.Helper()
	prev, n := pgUnmarkedCheck, new(int)
	pgUnmarkedCheck = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck) error {
		*n++
		return prev(ctx, duck, base, dead, rows, key)
	}
	pgCheckedChains.Clear()
	t.Cleanup(func() { pgUnmarkedCheck = prev; pgCheckedChains.Clear() })
	return n
}

// FailPGChainChecks makes, for one test, every check of a chain's keys fail
// to run, as the engine running out of memory or disk would: no count is
// known.
func FailPGChainChecks(t *testing.T) {
	t.Helper()
	prevPair, prevUnmarked := pgChainCheck, pgUnmarkedCheck
	fail := func(context.Context, *sql.DB, string, []string, []string, pgKeyCheck) error {
		return &pgChainKeysError{err: errors.New("Out of Memory Error: could not allocate block (test)")}
	}
	pgChainCheck, pgUnmarkedCheck = fail, fail
	pgCheckedChains.Clear()
	t.Cleanup(func() { pgChainCheck, pgUnmarkedCheck = prevPair, prevUnmarked; pgCheckedChains.Clear() })
}

// CancelInPGPairCheck cancels, for one test, the given context from inside
// the check of a pair before it is published, and counts those checks.
func CancelInPGPairCheck(t *testing.T, cancel func()) *int {
	t.Helper()
	prev, n := pgChainCheck, new(int)
	pgChainCheck = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck) error {
		*n++
		cancel()
		return prev(ctx, duck, base, dead, rows, key)
	}
	t.Cleanup(func() { pgChainCheck = prev })
	return n
}

// CancelInPGUnmarkedCheck cancels, for one test, the given context from
// inside the check of an unmarked chain, and counts those checks.
func CancelInPGUnmarkedCheck(t *testing.T, cancel func()) *int {
	t.Helper()
	prev, n := pgUnmarkedCheck, new(int)
	pgUnmarkedCheck = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck) error {
		*n++
		cancel()
		return prev(ctx, duck, base, dead, rows, key)
	}
	pgCheckedChains.Clear()
	t.Cleanup(func() { pgUnmarkedCheck = prev; pgCheckedChains.Clear() })
	return n
}

// FailPGUnmakeOnce makes, for one test, the first removal of a file a pair
// write made (writePGPair's unmake) fail, leaving the file there.
func FailPGUnmakeOnce(t *testing.T) {
	t.Helper()
	prev, done := pgRemoveMade, false
	pgRemoveMade = func(name string) error {
		if !done {
			done = true
			return errors.New("remove failed (test)")
		}
		return prev(name)
	}
	t.Cleanup(func() { pgRemoveMade = prev })
}

// OmitPGPairRows makes, for one test, every pair written without the count
// of rows its footer records, as an earlier build or an update whose count
// did not add up writes it.
func OmitPGPairRows(t *testing.T) {
	t.Helper()
	prev := pgPairOmitRows
	pgPairOmitRows = true
	t.Cleanup(func() { pgPairOmitRows = prev })
}

// WithoutPGPairCheckOff ends, within a test, what WithoutPGPairCheck began:
// the pairs written after it are checked and marked again.
func WithoutPGPairCheckOff(t *testing.T) {
	t.Helper()
	pgPairCheckOff, pgPairMarkAnyway = false, false
}

// SkipPGPairCheckKeepMark makes, for one test, every pair published
// unchecked but marked checked, until WithoutPGPairCheckOff: a chain that
// says it was checked and was not, which only the fold's and the slow
// path's own checks then find.
func SkipPGPairCheckKeepMark(t *testing.T) {
	t.Helper()
	prevOff, prevMark := pgPairCheckOff, pgPairMarkAnyway
	pgPairCheckOff, pgPairMarkAnyway = true, true
	t.Cleanup(func() { pgPairCheckOff, pgPairMarkAnyway = prevOff, prevMark })
}
