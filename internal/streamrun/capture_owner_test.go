package streamrun

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	drivermysql "github.com/go-sql-driver/mysql"
)

// A cleanup that found the owner row held past ownerLockWaitSeconds carries
// the server's lock wait error too. It must stop the run as a capture taken
// over, never be tagged ErrResumeCleanupLockWait: that tag restarts the main
// source of `watch`, whose new run would claim the capture back (#3393).
func TestOwnedCleanupFailure_takenOverIsNotARestartableLockWait(t *testing.T) {
	lockWait := &drivermysql.MySQLError{Number: mysqlErrLockWaitTimeout, Message: "Lock wait timeout exceeded"}
	for name, err := range map[string]error{
		"owner changed": ErrCaptureOwnerChanged,
		"owner busy":    &ownerBusyError{err: lockWait},
	} {
		t.Run(name, func(t *testing.T) {
			got := ownedCleanupFailure(err)
			if !errors.Is(got, ErrCaptureOwnerChanged) {
				t.Errorf("ownedCleanupFailure(%v) = %v, want ErrCaptureOwnerChanged", err, got)
			}
			if errors.Is(got, ErrResumeCleanupLockWait) {
				t.Errorf("ownedCleanupFailure(%v) is tagged ErrResumeCleanupLockWait, which restarts the run that lost the capture", err)
			}
		})
	}
	// The cleanup's own lock wait (on binlog_events rows) keeps its tag.
	if got := ownedCleanupFailure(fmt.Errorf("delete: %w", lockWait)); !errors.Is(got, ErrResumeCleanupLockWait) {
		t.Errorf("a cleanup lock wait lost its ErrResumeCleanupLockWait tag: %v", got)
	}
}

// The message is what an operator reads when the old run stops: it must say
// another capture took over, and that nothing was saved.
func TestCaptureOwnerChangedMessage(t *testing.T) {
	for _, err := range []error{ErrCaptureOwnerChanged, &ownerBusyError{err: errors.New("x")}} {
		msg := err.Error()
		t.Log(msg)
		if !strings.Contains(msg, "another capture run") || !strings.Contains(msg, "without saving its position") {
			t.Errorf("message %q does not say another capture took over and nothing was saved", msg)
		}
		if !errors.Is(err, ErrCaptureOwnerChanged) {
			t.Errorf("%T is not ErrCaptureOwnerChanged", err)
		}
	}
	// A single run during an index-server hang gets the busy error too: the
	// message must not blame another run only.
	if msg := (&ownerBusyError{err: errors.New("x")}).Error(); !strings.Contains(msg, "or the index database is not responding") {
		t.Errorf("busy message %q does not say the index may not be responding", msg)
	}
}
