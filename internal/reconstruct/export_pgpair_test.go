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

// CountPGChainChecks counts, for one test, the checks of a chain read beside
// a previous file whose last pair is not marked checked (pgPrevPairOf), and
// forgets the chains found sound before it.
func CountPGChainChecks(t *testing.T) *int {
	t.Helper()
	prev, n := pgPrevChainCheck, new(int)
	pgPrevChainCheck = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck) error {
		*n++
		return prev(ctx, duck, base, dead, rows, key)
	}
	pgCheckedChains.Clear()
	t.Cleanup(func() { pgPrevChainCheck = prev; pgCheckedChains.Clear() })
	return n
}

// CancelOnPGPositions cancels, for one test, the given context right after
// the next pair finds its rows: the check before the pair is published runs
// on a cancelled context.
func CancelOnPGPositions(t *testing.T, cancel func()) {
	t.Helper()
	prev := pgBasePositionsOf
	pgBasePositionsOf = func(ctx context.Context, db *sql.DB, basePath string, keyColumns []string, keys []string) (map[string]int64, error) {
		found, err := prev(ctx, db, basePath, keyColumns, keys)
		cancel()
		return found, err
	}
	t.Cleanup(func() { pgBasePositionsOf = prev })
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
