package rotation

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestIsLockWaitTimeout(t *testing.T) {
	lock := &mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"1205":              {lock, true},
		"1205 wrapped":      {fmt.Errorf("drop: %w", lock), true},
		"another number":    {&mysql.MySQLError{Number: 1507, Message: "Error in list of partitions to DROP"}, false},
		"deadlock is not":   {&mysql.MySQLError{Number: 1213}, false},
		"not a MySQL error": {errors.New("Lock wait timeout exceeded"), false},
		"nil":               {nil, false},
	} {
		if got := isLockWaitTimeout(c.err); got != c.want {
			t.Errorf("%s: isLockWaitTimeout = %v, want %v", name, got, c.want)
		}
	}
}

func TestIsQueryTimeout(t *testing.T) {
	timeout := &mysql.MySQLError{Number: 3024, Message: "Query execution was interrupted, maximum statement execution time exceeded"}
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"3024":              {timeout, true},
		"3024 wrapped":      {fmt.Errorf("count: %w", timeout), true},
		"1317 interrupted":  {&mysql.MySQLError{Number: 1317, Message: "Query execution was interrupted"}, true},
		"1205 is not":       {&mysql.MySQLError{Number: 1205}, false},
		"1044 is not":       {&mysql.MySQLError{Number: 1044}, false},
		"not a MySQL error": {errors.New("Query execution was interrupted"), false},
		"nil":               {nil, false},
	} {
		if got := isQueryTimeout(c.err); got != c.want {
			t.Errorf("%s: isQueryTimeout = %v, want %v", name, got, c.want)
		}
	}
}

// The bound of the count made with the table locked: twice the unlocked
// count, between the floor and the ceiling, in whole seconds.
func TestLockedCheckLimit(t *testing.T) {
	for _, c := range []struct {
		took, want time.Duration
	}{
		{0, 10 * time.Second},
		{250 * time.Millisecond, 10 * time.Second},
		{5 * time.Second, 10 * time.Second},
		{6200 * time.Millisecond, 12 * time.Second},
		{29 * time.Second, 58 * time.Second},
		{31 * time.Second, 60 * time.Second},
		{10 * time.Minute, 60 * time.Second},
	} {
		if got := lockedCheckLimit(c.took); got != c.want {
			t.Errorf("unlocked count took %s: limit = %s, want %s", c.took, got, c.want)
		}
	}
}

func TestLimitedSelectHint(t *testing.T) {
	for _, c := range []struct {
		limit time.Duration
		want  string
	}{
		{10 * time.Second, "/*+ MAX_EXECUTION_TIME(10000) */"},
		{1500 * time.Microsecond, "/*+ MAX_EXECUTION_TIME(1) */"},
		// 0 would mean no limit to the server: never sent.
		{0, "/*+ MAX_EXECUTION_TIME(1) */"},
	} {
		if got := limitedSelectHint(c.limit); got != c.want {
			t.Errorf("limit %s: hint = %q, want %q", c.limit, got, c.want)
		}
	}
}
