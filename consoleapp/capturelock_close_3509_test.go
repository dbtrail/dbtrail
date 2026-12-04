package consoleapp

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

// fakeLockSession is a database/sql driver with one answer: "yes, this
// session owns the lock". It gives the lock a real *sql.Conn, so Release
// closes it through database/sql as it does against MySQL.
type fakeLockSession struct{}

func (fakeLockSession) Connect(context.Context) (driver.Conn, error) { return fakeLockSession{}, nil }
func (fakeLockSession) Driver() driver.Driver                        { return nil }
func (fakeLockSession) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("fakeLockSession: no prepared statements")
}
func (fakeLockSession) Close() error              { return nil }
func (fakeLockSession) Begin() (driver.Tx, error) { return nil, errors.New("fakeLockSession: no transactions") }
func (fakeLockSession) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}
func (fakeLockSession) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err // as the MySQL driver does for a cancelled question
	}
	return &fakeLockYes{}, nil
}

type fakeLockYes struct{ read bool }

func (*fakeLockYes) Columns() []string { return []string{"owns"} }
func (*fakeLockYes) Close() error      { return nil }
func (r *fakeLockYes) Next(dest []driver.Value) error {
	if r.read {
		return io.EOF
	}
	r.read = true
	dest[0] = int64(1)
	return nil
}

// heldQuestion starts the heartbeat of a lock on a real *sql.Conn whose first
// question is cut and then held: after its context is cancelled, it reaches
// the connection only when proceed closes. That is the moment #3509 is
// about: the heartbeat has already given the question up, but the goroutine
// asking it has not yet entered database/sql. The answer the question got
// arrives on checked.
func heldQuestion(t *testing.T) (l *captureLock, asked chan struct{}, proceed func(), checked chan error) {
	t.Helper()
	db := sql.OpenDB(fakeLockSession{})
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	l = newCaptureLock("test_lock", db, conn, time.Now())
	asked, gate, checked := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var once sync.Once
	proceed = func() { once.Do(func() { close(gate) }) }
	var first sync.Once
	l.checkFn = func(ctx context.Context) error {
		held := false
		first.Do(func() { held = true })
		if !held {
			return l.check(ctx)
		}
		close(asked)
		<-ctx.Done()
		<-gate
		err := l.check(ctx)
		checked <- err
		return err
	}
	go l.heartbeat()
	// A failure below must not leave the question held, or Release would
	// never return.
	t.Cleanup(func() { proceed(); l.Release() })
	return l, asked, proceed, checked
}

// releaseWaitsForTheQuestion releases l while its cut question is held, and
// fails if Release returns (and so closes the connection) before the
// question has finished with it.
func releaseWaitsForTheQuestion(t *testing.T, l *captureLock, proceed func(), checked chan error) {
	t.Helper()
	released := make(chan struct{})
	go func() { l.Release(); close(released) }()
	select {
	case <-released:
		t.Fatal("Release closed the connection while the heartbeat's cut question could still start on it: database/sql can then run the question on a nil connection and the process panics (#3509)")
	case <-time.After(300 * time.Millisecond):
	}
	proceed()
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("Release did not return once the cut question had ended")
	}
	select {
	case err := <-checked:
		if errors.Is(err, sql.ErrConnDone) {
			t.Fatalf("the cut question found its connection already closed: %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the cut question returned %v, want the cancellation", err)
		}
	default:
		t.Fatal("the cut question never ran")
	}
}

// A stop while a question is in flight: Release closes the connection only
// after the cut question has returned.
func TestCaptureLockReleaseDoesNotCloseTheConnectionUnderACutQuestion(t *testing.T) {
	setCaptureLockTimings(t, time.Second, 20*time.Millisecond, 5*time.Second)
	l, asked, proceed, checked := heldQuestion(t)
	select {
	case <-asked:
	case <-time.After(2 * time.Second):
		t.Fatal("no question was asked")
	}
	releaseWaitsForTheQuestion(t, l, proceed, checked)
	if lostWithin(l, 0) {
		t.Fatal("a clean stop closed Lost")
	}
}

// The limit running out with a question in flight cuts it too, and the
// holder's Release follows: the same rule holds there. The loss itself is
// not held back by the question.
func TestCaptureLockReleaseAfterTheLimitDoesNotCloseTheConnectionUnderACutQuestion(t *testing.T) {
	setCaptureLockTimings(t, time.Second, 20*time.Millisecond, 200*time.Millisecond)
	l, asked, proceed, checked := heldQuestion(t)
	select {
	case <-asked:
	case <-time.After(2 * time.Second):
		t.Fatal("no question was asked")
	}
	if !lostWithin(l, time.Second) {
		t.Fatal("Lost did not close at the limit while the cut question was held: the loss must not wait for it")
	}
	releaseWaitsForTheQuestion(t, l, proceed, checked)
}
