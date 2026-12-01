package reconstruct

import (
	"errors"
	"testing"
)

// FailPGTypedWrites makes, for one test, every typed write of a fold or a
// merge fail for a reason that is not one of the table's values, so the
// table is written with every column as text.
func FailPGTypedWrites(t *testing.T) {
	t.Helper()
	prev := pgTypedWriteFault
	pgTypedWriteFault = func() error { return errors.New("the typed write is turned off for this test") }
	t.Cleanup(func() { pgTypedWriteFault = prev })
}

// FailPGSorts makes, for one test, every sorted write fail.
func FailPGSorts(t *testing.T) {
	t.Helper()
	failPGSorts(t, errors.New("the sort is turned off for this test"))
}

// PGFileInKeyOrder says whether the rows of the file at path, keyed by id,
// are in its order.
func PGFileInKeyOrder(t *testing.T, path string) bool {
	t.Helper()
	return outOfOrder(t, openDuck(t), path, "id") == 0
}
