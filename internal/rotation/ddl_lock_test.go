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

func TestIsQueryTimeoutAndAccessDenied(t *testing.T) {
	timeout := &mysql.MySQLError{Number: 3024, Message: "Query execution was interrupted, maximum statement execution time exceeded"}
	for name, c := range map[string]struct {
		err             error
		timeout, denied bool
	}{
		"3024":              {timeout, true, false},
		"3024 wrapped":      {fmt.Errorf("count: %w", timeout), true, false},
		"1317 interrupted":  {&mysql.MySQLError{Number: 1317, Message: "Query execution was interrupted"}, true, false},
		"1044 database":     {&mysql.MySQLError{Number: 1044}, false, true},
		"1142 table":        {fmt.Errorf("lock: %w", &mysql.MySQLError{Number: 1142}), false, true},
		"1227 global":       {&mysql.MySQLError{Number: 1227}, false, true},
		"1205 is neither":   {&mysql.MySQLError{Number: 1205}, false, false},
		"1045 login is not": {&mysql.MySQLError{Number: 1045}, false, false},
		"not a MySQL error": {errors.New("Access denied"), false, false},
		"nil":               {nil, false, false},
	} {
		if got := isQueryTimeout(c.err); got != c.timeout {
			t.Errorf("%s: isQueryTimeout = %v, want %v", name, got, c.timeout)
		}
		if got := isAccessDenied(c.err); got != c.denied {
			t.Errorf("%s: isAccessDenied = %v, want %v", name, got, c.denied)
		}
	}
}

func TestLimitedSelectHint(t *testing.T) {
	old := lockedCheckLimit
	t.Cleanup(func() { lockedCheckLimit = old })
	for _, c := range []struct {
		limit time.Duration
		want  string
	}{
		{10 * time.Second, "/*+ MAX_EXECUTION_TIME(10000) */"},
		{1500 * time.Microsecond, "/*+ MAX_EXECUTION_TIME(1) */"},
		// 0 would mean no limit to the server: never sent.
		{0, "/*+ MAX_EXECUTION_TIME(1) */"},
	} {
		lockedCheckLimit = c.limit
		if got := limitedSelectHint(); got != c.want {
			t.Errorf("limit %s: hint = %q, want %q", c.limit, got, c.want)
		}
	}
}
