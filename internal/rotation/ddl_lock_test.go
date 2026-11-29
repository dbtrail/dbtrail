package rotation

import (
	"errors"
	"fmt"
	"strings"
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

// Only a closed list of errors from LOCK TABLES means the server will never
// lock the table, and sends the drop down the two-step path. A deadlock or a
// KILL is asked again, and anything else is an error of its own.
func TestLockErrorKinds(t *testing.T) {
	for name, c := range map[string]struct {
		err                  error
		refused, interrupted bool
	}{
		"1044 database privilege": {&mysql.MySQLError{Number: 1044}, true, false},
		"1142 table privilege":    {fmt.Errorf("lock: %w", &mysql.MySQLError{Number: 1142}), true, false},
		"1227 global privilege":   {&mysql.MySQLError{Number: 1227}, true, false},
		"1235 not supported":      {&mysql.MySQLError{Number: 1235}, true, false},
		"1105 pxc_strict_mode": {&mysql.MySQLError{Number: 1105, Message: "Percona-XtraDB-Cluster prohibits use of LOCK TABLE/FLUSH TABLE <table> WITH READ LOCK/FOR EXPORT with pxc_strict_mode = ENFORCING"},
			true, false},
		"1105 anything else":        {&mysql.MySQLError{Number: 1105, Message: "Unknown error"}, false, false},
		"1213 deadlock":             {&mysql.MySQLError{Number: 1213}, false, true},
		"1317 killed":               {&mysql.MySQLError{Number: 1317}, false, true},
		"1205 lock wait is neither": {&mysql.MySQLError{Number: 1205}, false, false},
		"1045 login is neither":     {&mysql.MySQLError{Number: 1045}, false, false},
		"a connection error":        {errors.New("invalid connection"), false, false},
		"nil":                       {nil, false, false},
	} {
		if got := lockRefused(c.err); got != c.refused {
			t.Errorf("%s: lockRefused = %v, want %v", name, got, c.refused)
		}
		if got := lockInterrupted(c.err); got != c.interrupted {
			t.Errorf("%s: lockInterrupted = %v, want %v", name, got, c.interrupted)
		}
	}
}

// A count stopped at its limit is a slow count; a 1317 well before the
// limit is someone stopping it, and the message must not say it was slow.
func TestLockedCheckFailure(t *testing.T) {
	limit := 10 * time.Second
	for name, c := range map[string]struct {
		err     error
		took    time.Duration
		want    error
		wantMsg string
	}{
		"3024 at the limit":         {&mysql.MySQLError{Number: 3024}, limit, errLockedCheckTooSlow, "took too long with the table locked (10s)"},
		"3024 is slow whatever":     {&mysql.MySQLError{Number: 3024}, time.Second, errLockedCheckTooSlow, "(10s)"},
		"1317 at the limit":         {&mysql.MySQLError{Number: 1317}, limit, errLockedCheckTooSlow, "(10s)"},
		"1317 just short of it":     {&mysql.MySQLError{Number: 1317}, 9500 * time.Millisecond, errLockedCheckTooSlow, "(10s)"},
		"1317 early is a KILL":      {&mysql.MySQLError{Number: 1317}, 1200 * time.Millisecond, errLockedCheckStopped, "stopped before its time limit (after 1.2s of 10s)"},
		"another error is not mine": {&mysql.MySQLError{Number: 1146}, time.Second, nil, ""},
		"not a server error":        {errors.New("invalid connection"), time.Second, nil, ""},
	} {
		got := lockedCheckFailure(c.err, c.took, limit)
		if c.want == nil {
			if got != nil {
				t.Errorf("%s: got %v, want nil", name, got)
			}
			continue
		}
		t.Logf("%s: %v", name, got)
		if !errors.Is(got, c.want) || !strings.Contains(got.Error(), c.wantMsg) {
			t.Errorf("%s: got %v, want %v containing %q", name, got, c.want, c.wantMsg)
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
