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
