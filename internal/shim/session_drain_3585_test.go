package shim

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// drainHandler answers SELECT 1 at once; any other statement waits for
// release and then answers err (nil: a result).
type drainHandler struct {
	server.EmptyHandler
	started chan struct{}
	release chan struct{}
	err     error
}

func (h *drainHandler) HandleQuery(q string) (*mysql.Result, error) {
	if q == "SELECT 1" {
		return mysql.NewResultReserveResultset(0), nil
	}
	close(h.started)
	<-h.release
	if h.err != nil {
		return nil, h.err
	}
	return mysql.NewResultReserveResultset(0), nil
}

// fakeDrainer is a Drainer a test drives.
type fakeDrainer struct {
	mu                    sync.Mutex
	refuse, cut, closeOut bool
	entered, left         int
}

func (d *fakeDrainer) Enter() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entered++
	return !d.refuse
}

func (d *fakeDrainer) Leave() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.left++
	return !d.closeOut
}

func (d *fakeDrainer) Cut() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cut
}

func (d *fakeDrainer) set(f func(d *fakeDrainer)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	f(d)
}

// serveDrainSession serves one connection with h and d (d nil: none), and
// returns the client and what the session's last HandleCommand returned.
func serveDrainSession(t *testing.T, h server.Handler, d Drainer) (*client.Conn, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ended := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			ended <- err
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(30 * time.Second))
		auth, _ := NewTenantAuth(map[string]string{"u": "p"})
		mc, err := server.NewCustomizedConn(c, server.NewDefaultServer(), auth, h)
		if err != nil {
			ended <- err
			return
		}
		s := NewSession(mc, h)
		if d != nil {
			s.SetDrainer(d)
		}
		for {
			if err := s.HandleCommand(); err != nil {
				ended <- err
				return
			}
		}
	}()
	conn, err := client.Connect(ln.Addr().String(), "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, ended
}

func myCode(err error) uint16 {
	var me *mysql.MyError
	if errors.As(err, &me) {
		return me.Code
	}
	return 0
}

// A command read once the port began to shut down is not handled: it is
// answered 1053 and the connection ends.
func TestSessionDrain_aCommandAfterTheShutdownGets1053(t *testing.T) {
	h := &drainHandler{started: make(chan struct{}), release: make(chan struct{})}
	d := &fakeDrainer{}
	conn, ended := serveDrainSession(t, h, d)
	if _, err := conn.Execute("SELECT 1"); err != nil {
		t.Fatalf("before the shutdown: %v", err)
	}
	d.set(func(d *fakeDrainer) { d.refuse = true })
	_, err := conn.Execute("SELECT 1")
	if myCode(err) != mysql.ER_SERVER_SHUTDOWN {
		t.Fatalf("after the shutdown began: %v, want error 1053", err)
	}
	select {
	case e := <-ended:
		if !errors.Is(e, ErrServerShutdown) {
			t.Fatalf("the session ended with %v, want ErrServerShutdown", e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the session did not end")
	}
}

// A statement the shutdown stopped is answered 1053, not the stop's own
// error (1317 here).
func TestSessionDrain_aStoppedStatementIsAnswered1053(t *testing.T) {
	h := &drainHandler{started: make(chan struct{}), release: make(chan struct{}),
		err: mysql.NewError(mysql.ER_QUERY_INTERRUPTED, "the query was cancelled")}
	d := &fakeDrainer{}
	conn, ended := serveDrainSession(t, h, d)
	got := make(chan error, 1)
	go func() { _, err := conn.Execute("SELECT long"); got <- err }()
	<-h.started
	d.set(func(d *fakeDrainer) { d.cut, d.closeOut = true, true })
	close(h.release)
	if err := <-got; myCode(err) != mysql.ER_SERVER_SHUTDOWN {
		t.Fatalf("the stopped statement read %v, want error 1053", err)
	}
	if e := <-ended; !errors.Is(e, ErrServerShutdown) {
		t.Fatalf("the session ended with %v, want ErrServerShutdown", e)
	}
}

// A statement that finishes while the port shuts down is answered with its
// result; then the connection ends, with no next command read.
func TestSessionDrain_aStatementThatFinishesIsAnsweredThenTheConnectionEnds(t *testing.T) {
	h := &drainHandler{started: make(chan struct{}), release: make(chan struct{})}
	d := &fakeDrainer{}
	conn, ended := serveDrainSession(t, h, d)
	got := make(chan error, 1)
	go func() { _, err := conn.Execute("SELECT long"); got <- err }()
	<-h.started
	d.set(func(d *fakeDrainer) { d.closeOut = true })
	close(h.release)
	if err := <-got; err != nil {
		t.Fatalf("the statement that finished read %v, want its result", err)
	}
	if e := <-ended; !errors.Is(e, ErrServerShutdown) {
		t.Fatalf("the session ended with %v, want ErrServerShutdown", e)
	}
}

// Without a Drainer an error is answered as it is: the port inside watch
// and the standalone shim keep their behavior.
func TestSessionDrain_noDrainerLeavesErrorsAsTheyAre(t *testing.T) {
	h := &drainHandler{started: make(chan struct{}), release: make(chan struct{}),
		err: mysql.NewError(mysql.ER_QUERY_INTERRUPTED, "the query was cancelled")}
	conn, _ := serveDrainSession(t, h, nil)
	close(h.release)
	if _, err := conn.Execute("SELECT long"); myCode(err) != mysql.ER_QUERY_INTERRUPTED {
		t.Fatalf("without a drainer: %v, want 1317 as the handler answered", err)
	}
	if _, err := conn.Execute("SELECT 1"); err != nil {
		t.Fatalf("the connection should go on: %v", err)
	}
}

// An error answered when the shutdown did NOT stop the statement keeps its
// own code: Cut is what decides, not the shutdown alone.
func TestSessionDrain_anErrorNotCausedByTheStopKeepsItsCode(t *testing.T) {
	h := &drainHandler{started: make(chan struct{}), release: make(chan struct{}),
		err: mysql.NewError(mysql.ER_NO_SUCH_TABLE, "no such table")}
	d := &fakeDrainer{}
	conn, _ := serveDrainSession(t, h, d)
	got := make(chan error, 1)
	go func() { _, err := conn.Execute("SELECT long"); got <- err }()
	<-h.started
	d.set(func(d *fakeDrainer) { d.closeOut = true })
	close(h.release)
	if err := <-got; myCode(err) != mysql.ER_NO_SUCH_TABLE {
		t.Fatalf("got %v, want the statement's own 1146", err)
	}
}

// A command the shutdown stopped is answered 1053 even when the handler
// answered it as if it had run: KILL QUERY ends a SLEEP on MySQL with the
// value 1, not an error.
func TestSessionDrain_aStoppedStatementThatAnsweredIsStill1053(t *testing.T) {
	h := &drainHandler{started: make(chan struct{}), release: make(chan struct{})}
	d := &fakeDrainer{}
	conn, _ := serveDrainSession(t, h, d)
	got := make(chan error, 1)
	go func() { _, err := conn.Execute("SELECT long"); got <- err }()
	<-h.started
	d.set(func(d *fakeDrainer) { d.cut, d.closeOut = true, true })
	close(h.release)
	if err := <-got; myCode(err) != mysql.ER_SERVER_SHUTDOWN {
		t.Fatalf("a stopped statement that answered read %v, want error 1053", err)
	}
}
