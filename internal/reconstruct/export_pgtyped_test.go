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
