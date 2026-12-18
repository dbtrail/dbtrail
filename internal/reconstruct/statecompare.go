package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The state comparator of #3681, step 1.
//
// A table rewritten outside the refresh is folded by one job and taken as
// the table's base by a later refresh. A wrong fold publishes a snapshot
// with a valid _SUCCESS and a fresh digest, and nothing downstream reads the
// table against its chain again, so the job compares the two states itself
// before it offers the result: the base with its chain as the views read it,
// and the file it wrote. This file is that comparison, and nothing calls it
// yet.
//
// What it can and cannot see. It catches a writer that drops, repeats,
// truncates or changes rows. It does not judge how a chain is read: the
// caller hands it the state as SQL, and a wrong reading of the chain on that
// side is compared against itself. Type normalization is also the caller's:
// two relations that spell one value differently (a DECIMAL as text and as a
// number) are different states here.

// StateFingerprint is what one pass over a table state measures.
type StateFingerprint struct {
	// Rows is count(*).
	Rows int64
	// Keys is the number of distinct keys. A state with Keys < Rows holds a
	// key more than once, which no table state may.
	Keys int64
	// Sum and SaltedSum are the sums of two different 64-bit hashes of every
	// row, kept exact (DuckDB sums UBIGINT into HUGEINT), as decimal text.
	// A sum, never an XOR: two equal rows cancel under XOR.
	Sum, SaltedSum string
}

// StateVerdict is the outcome of CompareTableStates.
type StateVerdict struct {
	Left, Right StateFingerprint
	// Match is true when the two states hold the same rows and neither holds
	// a key twice. Reason says why not when it is false.
	Match  bool
	Reason string
}

// CompareTableStates measures the table states left and right, each a SQL
// relation (a SELECT, or a read_parquet call wrapped in one), in db and
// says whether they hold the same rows.
//
// columns are the table's columns, which both relations must have, by name;
// the order does not matter (they are hashed sorted by name). keys are the
// primary key's columns, a subset of columns. buckets splits the distinct-key
// count into that many passes over the key columns, each counting the keys
// whose hash falls in one bucket, so the count's memory follows the bucket
// rather than the table; 1 or less counts in the same pass as the rest.
func CompareTableStates(ctx context.Context, db *sql.DB, left, right string, columns, keys []string, buckets int) (StateVerdict, error) {
	cols, err := stateColumns(columns, keys)
	if err != nil {
		return StateVerdict{}, err
	}
	var v StateVerdict
	if v.Left, err = stateFingerprint(ctx, db, left, cols, keys, buckets); err != nil {
		return StateVerdict{}, fmt.Errorf("measure the left state: %w", err)
	}
	if v.Right, err = stateFingerprint(ctx, db, right, cols, keys, buckets); err != nil {
		return StateVerdict{}, fmt.Errorf("measure the right state: %w", err)
	}
	switch {
	case v.Left.Keys != v.Left.Rows:
		v.Reason = fmt.Sprintf("the left state holds a key more than once (%d rows, %d distinct keys)", v.Left.Rows, v.Left.Keys)
	case v.Right.Keys != v.Right.Rows:
		v.Reason = fmt.Sprintf("the right state holds a key more than once (%d rows, %d distinct keys)", v.Right.Rows, v.Right.Keys)
	case v.Left.Rows != v.Right.Rows:
		v.Reason = fmt.Sprintf("the states hold %d and %d rows", v.Left.Rows, v.Right.Rows)
	case v.Left.Sum != v.Right.Sum || v.Left.SaltedSum != v.Right.SaltedSum:
		v.Reason = fmt.Sprintf("the states hold the same number of rows (%d) with different contents", v.Left.Rows)
	default:
		v.Match = true
	}
	return v, nil
}

// stateColumns checks columns and keys and returns columns sorted by name.
func stateColumns(columns, keys []string) ([]string, error) {
	if len(columns) == 0 {
		return nil, errors.New("compare table states: no columns")
	}
	if len(keys) == 0 {
		return nil, errors.New("compare table states: no key columns")
	}
	cols := slices.Clone(columns)
	slices.Sort(cols)
	for i := 1; i < len(cols); i++ {
		if cols[i] == cols[i-1] {
			return nil, fmt.Errorf("compare table states: column %q is listed twice", cols[i])
		}
	}
	for _, k := range keys {
		if _, found := slices.BinarySearch(cols, k); !found {
			return nil, fmt.Errorf("compare table states: key column %q is not a column", k)
		}
	}
	return cols, nil
}

// rowExpr is a struct of the named columns, quoted: hashing a struct keeps
// the boundary between two columns ("ab","c" is not "a","bc") and a NULL
// apart from an empty string.
func rowExpr(cols []string, extra ...string) string {
	parts := make([]string, 0, len(cols)+len(extra))
	for _, c := range cols {
		parts = append(parts, quoteIdent(c))
	}
	return "ROW(" + strings.Join(append(parts, extra...), ", ") + ")"
}

// stateSalt is a constant field the second hash adds to every row, so the
// two sums are of two different hashes.
const stateSalt = "'bintrail-state-salt'"

func stateFingerprint(ctx context.Context, db *sql.DB, relation string, cols, keys []string, buckets int) (StateFingerprint, error) {
	row, salted, key := rowExpr(cols), rowExpr(cols, stateSalt), rowExpr(keys)
	from := "FROM (" + relation + ") AS bintrail_state"
	sums := fmt.Sprintf("count(*), CAST(coalesce(sum(hash(%s)), 0) AS VARCHAR), CAST(coalesce(sum(hash(%s)), 0) AS VARCHAR)", row, salted)
	var f StateFingerprint
	if buckets <= 1 {
		q := fmt.Sprintf("SELECT %s, count(DISTINCT %s) %s", sums, key, from)
		if err := db.QueryRowContext(ctx, q).Scan(&f.Rows, &f.Sum, &f.SaltedSum, &f.Keys); err != nil {
			return StateFingerprint{}, err
		}
		return f, nil
	}
	if err := db.QueryRowContext(ctx, "SELECT "+sums+" "+from).Scan(&f.Rows, &f.Sum, &f.SaltedSum); err != nil {
		return StateFingerprint{}, err
	}
	for b := range buckets {
		var n int64
		q := fmt.Sprintf("SELECT count(DISTINCT %s) %s WHERE hash(%s) %% %d = %d", key, from, key, buckets, b)
		if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil {
			return StateFingerprint{}, fmt.Errorf("count the distinct keys of bucket %d of %d: %w", b, buckets, err)
		}
		f.Keys += n
	}
	return f, nil
}
