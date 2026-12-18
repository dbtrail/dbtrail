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
// before it offers the result: the base with its chain (baseWithChainSQL) and
// the file it wrote. This file is that comparison, and nothing calls it yet.
//
// What it can and cannot see. It catches a writer that drops, repeats,
// truncates or changes rows, adds or drops a column, or changes a column's
// type. It does not judge how a chain is read: baseWithChainSQL is the same
// statement the rewrite writes its file from, so a wrong reading of the chain
// is on both sides. And it compares values as the two relations type them:
// a writer that spells a value differently (a DECIMAL kept as text, "1.10"
// against "1.1") is a different state here, never normalized away.

// StateFingerprint is what one table state measures.
type StateFingerprint struct {
	// Columns are the relation's columns as "name type", sorted by name.
	Columns []string
	// Rows is count(*).
	Rows int64
	// Keys is the number of distinct keys. A state with Keys < Rows holds a
	// key more than once, which no table state may.
	Keys int64
	// Sum and SaltedSum are the sums of two hashes of every row, kept exact
	// (DuckDB sums UBIGINT into HUGEINT), as decimal text. A sum, never an
	// XOR: two equal rows cancel under XOR. The second hash starts from a
	// constant, so it is not a function of the first.
	Sum, SaltedSum string
}

// StateVerdict is the outcome of CompareTableStates.
type StateVerdict struct {
	Left, Right StateFingerprint
	// Match is true when the two states have the same columns, hold the same
	// rows and neither holds a key twice. Reason says why not when false.
	Match  bool
	Reason string
}

// CompareTableStates measures the table states left and right, each a SQL
// relation (a SELECT, which may start with WITH), in db and says whether
// they hold the same rows. keys are the primary key's columns, which both
// relations must have.
//
// Each side is read twice: once for the row count and the two sums, once
// for the distinct keys, counted with a GROUP BY that DuckDB can spill to
// its temporary directory. db must compare text as bytes (DuckDB's default
// collation): under a collation that folds case, as the console's SQL
// sandbox sets, 'a' and 'A' are one key and a good state is refused as
// holding a key twice.
func CompareTableStates(ctx context.Context, db *sql.DB, left, right string, keys []string) (StateVerdict, error) {
	if len(keys) == 0 {
		return StateVerdict{}, errors.New("compare table states: no key columns")
	}
	var v StateVerdict
	var err error
	if v.Left, err = stateFingerprint(ctx, db, left, keys); err != nil {
		return StateVerdict{}, fmt.Errorf("measure the left state: %w", err)
	}
	if v.Right, err = stateFingerprint(ctx, db, right, keys); err != nil {
		return StateVerdict{}, fmt.Errorf("measure the right state: %w", err)
	}
	v.Match, v.Reason = stateVerdict(v.Left, v.Right)
	return v, nil
}

// stateVerdict judges two fingerprints. The order of the checks is the
// order of the reasons: a key held twice is a defect of that side whatever
// the other holds.
func stateVerdict(l, r StateFingerprint) (bool, string) {
	switch {
	case !slices.Equal(l.Columns, r.Columns):
		return false, fmt.Sprintf("the states have different columns: %s against %s",
			strings.Join(l.Columns, ", "), strings.Join(r.Columns, ", "))
	case l.Keys != l.Rows:
		return false, fmt.Sprintf("the left state holds a key more than once (%d rows, %d distinct keys)", l.Rows, l.Keys)
	case r.Keys != r.Rows:
		return false, fmt.Sprintf("the right state holds a key more than once (%d rows, %d distinct keys)", r.Rows, r.Keys)
	case l.Rows != r.Rows:
		return false, fmt.Sprintf("the states hold %d and %d rows", l.Rows, r.Rows)
	case l.Sum != r.Sum || l.SaltedSum != r.SaltedSum:
		return false, fmt.Sprintf("the states hold the same number of rows (%d) with different contents", l.Rows)
	}
	return true, ""
}

// stateSalt is the constant field the second hash starts from.
const stateSalt = "'bintrail-state-salt'"

// stateAlias names the relation in the statements below. A key column of
// the same name is still grouped as the column, not as the row the alias
// names: the tests pin it.
const stateAlias = "bintrail_state"

func stateFingerprint(ctx context.Context, db *sql.DB, relation string, keys []string) (StateFingerprint, error) {
	from := "FROM (" + relation + ") AS " + stateAlias
	var f StateFingerprint
	names, err := stateColumns(ctx, db, from, &f)
	if err != nil {
		return StateFingerprint{}, err
	}
	for _, k := range keys {
		if !slices.Contains(names, k) {
			return StateFingerprint{}, fmt.Errorf("key column %q is not a column of the state (%s)", k, strings.Join(names, ", "))
		}
	}
	// A struct of the columns: hashing a struct keeps the boundary between
	// two columns ("ab","c" is not "a","bc") and a NULL apart from an empty
	// string.
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = quoteIdent(n)
	}
	row := "ROW(" + strings.Join(quoted, ", ") + ")"
	salted := "ROW(" + stateSalt + ", " + strings.Join(quoted, ", ") + ")"
	q := fmt.Sprintf("SELECT count(*), CAST(coalesce(sum(hash(%s)), 0) AS VARCHAR), CAST(coalesce(sum(hash(%s)), 0) AS VARCHAR) %s",
		row, salted, from)
	if err := db.QueryRowContext(ctx, q).Scan(&f.Rows, &f.Sum, &f.SaltedSum); err != nil {
		return StateFingerprint{}, err
	}
	qk := make([]string, len(keys))
	for i, k := range keys {
		qk[i] = quoteIdent(k)
	}
	q = fmt.Sprintf("SELECT count(*) FROM (SELECT 1 %s GROUP BY %s)", from, strings.Join(qk, ", "))
	if err := db.QueryRowContext(ctx, q).Scan(&f.Keys); err != nil {
		return StateFingerprint{}, fmt.Errorf("count the distinct keys: %w", err)
	}
	return f, nil
}

// stateColumns describes the relation: it fills f.Columns ("name type",
// sorted by name) and returns the names in the same order.
func stateColumns(ctx context.Context, db *sql.DB, from string, f *StateFingerprint) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT column_name, column_type FROM (DESCRIBE SELECT * "+from+")")
	if err != nil {
		return nil, fmt.Errorf("describe the state: %w", err)
	}
	defer rows.Close()
	type col struct{ name, typ string }
	var cols []col
	for rows.Next() {
		var c col
		if err := rows.Scan(&c.name, &c.typ); err != nil {
			return nil, fmt.Errorf("describe the state: %w", err)
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("describe the state: %w", err)
	}
	if len(cols) == 0 {
		return nil, errors.New("describe the state: no columns")
	}
	slices.SortFunc(cols, func(a, b col) int { return strings.Compare(a.name, b.name) })
	names := make([]string, len(cols))
	f.Columns = make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.name
		f.Columns[i] = c.name + " " + c.typ
	}
	return names, nil
}
