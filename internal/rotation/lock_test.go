package rotation

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Edge cases of the lock name, written before the function:
//   - MySQL refuses a named lock over 64 characters (error 3057): every name
//     fits, the longest database name MySQL allows (64) included;
//   - the same database always gets the same name, in every process;
//   - a database name that differs only in case shares the lock, because on
//     lower_case_table_names=1/2 it is the same database;
//   - two different databases do not share a lock;
//   - a name with spaces, backticks or a slash is hashed, never quoted.
func TestLockName(t *testing.T) {
	long := strings.Repeat("x", 64)
	for _, db := range []string{"binlog_index", "a", long, "my db", "we`ird/name", "ÍNDICE"} {
		n := LockName(db)
		if len(n) > 64 {
			t.Errorf("LockName(%q) = %q is %d characters, MySQL refuses more than 64", db, n, len(n))
		}
		if !strings.HasPrefix(n, rotationLockPrefix) {
			t.Errorf("LockName(%q) = %q, want the %q prefix", db, n, rotationLockPrefix)
		}
		if strings.ContainsAny(n, " `/") {
			t.Errorf("LockName(%q) = %q carries the raw database name", db, n)
		}
		if again := LockName(db); again != n {
			t.Errorf("LockName(%q) is not deterministic: %q then %q", db, n, again)
		}
	}
	if LockName("Binlog_Index") != LockName("binlog_index") {
		t.Error("database names that differ only in case get two locks; on lower_case_table_names=1 they are one database")
	}
	if LockName("binlog_index") == LockName("binlog_index_2") {
		t.Error("two different databases share a lock name")
	}
	if got := len(LockName("binlog_index")); got != 56 {
		t.Errorf("lock name length = %d, want 56 (prefix + 40 hex)", got)
	}
	// The name is the one the docs give operators to look for.
	if got, want := LockName("binlog_index"), "bintrail_rotate_"; !strings.HasPrefix(got, want) {
		t.Errorf("LockName = %q", got)
	}
}

// The refusal an operator reads, with and without what the processlist
// showed. Printed so the PR can show the real text.
func TestBusyErrorText(t *testing.T) {
	full := &BusyError{DBName: "binlog_index", Lock: LockName("binlog_index"), HolderID: 4821,
		Holder: "bintrail@10.0.3.7:51122, in its current state for 12s", Waited: 2 * time.Minute}
	bare := &BusyError{DBName: "binlog_index", Lock: LockName("binlog_index")}
	for _, e := range []*BusyError{full, bare} {
		if !errors.Is(e, ErrBusy) {
			t.Errorf("%v is not ErrBusy", e)
		}
		t.Log(e.Error())
	}
	msg := full.Error()
	for _, want := range []string{`"binlog_index"`, "MySQL connection 4821", "bintrail@10.0.3.7:51122", "after waiting 2m0s", "nothing was changed", full.Lock} {
		if !strings.Contains(msg, want) {
			t.Errorf("message %q lacks %q", msg, want)
		}
	}
	if m := bare.Error(); !strings.Contains(m, "another session holds") || strings.Contains(m, "waiting") {
		t.Errorf("bare message = %q", m)
	}
}
