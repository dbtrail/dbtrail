package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/pgdelta"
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

// SetPGChainMaxPairs sets, for one test, how many pairs a chain beside a
// PostgreSQL table file may have before it is folded into a new file.
func SetPGChainMaxPairs(t *testing.T, n int) {
	t.Helper()
	prev := pgChainMaxPairs
	pgChainMaxPairs = n
	t.Cleanup(func() { pgChainMaxPairs = prev })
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

// CountPGChainChecks counts, for one test, the checks of a chain's keys
// (pgChainCheck), which read the table file's key columns whole.
func CountPGChainChecks(t *testing.T) *int {
	t.Helper()
	prev, n := pgChainCheck, new(int)
	pgChainCheck = func(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck) error {
		*n++
		return prev(ctx, duck, base, dead, rows, key)
	}
	t.Cleanup(func() { pgChainCheck = prev })
	return n
}

// FailPGChainChecks makes, for one test, every check of a chain's keys fail
// to run, as the engine running out of memory or disk would: no count is
// known.
func FailPGChainChecks(t *testing.T) {
	t.Helper()
	prev := pgChainCheck
	pgChainCheck = func(context.Context, *sql.DB, string, []string, []string, pgKeyCheck) error {
		return &pgChainKeysError{err: errors.New("Out of Memory Error: could not allocate block (test)")}
	}
	t.Cleanup(func() { pgChainCheck = prev })
}

// CancelInPGChainCheck cancels, for one test, the given context from inside
// the check of a chain's keys, and counts those checks.
func CancelInPGChainCheck(t *testing.T, cancel func()) *int {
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

// MarkPGPairKeysChecked writes the two files of a pair again with the line
// 0.155.0 left in the footer of a pair whose keys it had checked, and
// nothing else of them changed.
func MarkPGPairKeysChecked(t *testing.T, files ...string) {
	t.Helper()
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	for _, f := range files {
		md, err := pgdelta.Footer(ctx, duck, f)
		if err != nil {
			t.Fatal(err)
		}
		md["bintrail.pgdelta_keys_checked"] = "1"
		tmp := f + ".marked"
		if _, err := duck.ExecContext(ctx, "COPY (SELECT * FROM read_parquet("+pgSQLLit(f)+", hive_partitioning=false)) TO "+pgSQLLit(tmp)+" (FORMAT PARQUET"+pgKVMetadata(md)+")"); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, f); err != nil {
			t.Fatal(err)
		}
	}
}
