package streamrun

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// fakeServer answers the identity queries the way one server would.
type fakeServer struct {
	uuid     string
	serverID string
	wsrep    string // "" = the variable does not exist
	err      error
	asked    int
}

func (f *fakeServer) read(query string, col int) (string, bool, error) {
	f.asked++
	if f.err != nil {
		return "", false, f.err
	}
	switch {
	case query == "SELECT @@server_uuid":
		return f.uuid, true, nil
	case query == "SELECT @@server_id":
		return f.serverID, true, nil
	case strings.Contains(query, "wsrep_on"):
		if f.wsrep == "" {
			return "", false, nil
		}
		return f.wsrep, true, nil
	}
	return "", false, errors.New("unexpected query " + query)
}

const (
	uuidA = "ab7d6873-efe2-11f1-8328-b225e853546b"
	uuidB = "c5d1e2f0-efe2-11f1-9a1b-0242ac1e000d"
)

func TestConnIdentity_isSourceIdentitysRule(t *testing.T) {
	for _, tc := range []struct {
		name   string
		flavor string
		srv    fakeServer
		want   string
	}{
		{"mysql", gomysql.MySQLFlavor, fakeServer{uuid: uuidA}, uuidA},
		{"mysql, upper case and spaces", gomysql.MySQLFlavor, fakeServer{uuid: "  " + strings.ToUpper(uuidA) + "\n"}, uuidA},
		{"mysql, empty answer", gomysql.MySQLFlavor, fakeServer{uuid: ""}, ""},
		{"mariadb", gomysql.MariaDBFlavor, fakeServer{serverID: "2", wsrep: "OFF"}, "server_id:2"},
		{"mariadb built without wsrep", gomysql.MariaDBFlavor, fakeServer{serverID: "3"}, "server_id:3"},
		{"mariadb galera node", gomysql.MariaDBFlavor, fakeServer{serverID: "1", wsrep: "on"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := connIdentity(tc.srv.read, tc.flavor)
			if err != nil || got != tc.want {
				t.Fatalf("connIdentity = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

func TestServerWatch(t *testing.T) {
	t.Run("same server: nothing to say", func(t *testing.T) {
		w := newServerWatch(uuidA, gomysql.MySQLFlavor)
		for range 3 { // the first connection and two reconnects
			if err := w.observe((&fakeServer{uuid: strings.ToUpper(uuidA)}).read); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.check(); err != nil {
			t.Fatalf("check = %v, want nil", err)
		}
	})
	t.Run("another server: check stops the run", func(t *testing.T) {
		w := newServerWatch(uuidA, gomysql.MySQLFlavor)
		if err := w.observe((&fakeServer{uuid: uuidB}).read); err != nil {
			t.Fatalf("observe = %v: a different server must not fail the connection, the client would retry it forever", err)
		}
		err := w.check()
		var moved *SourceServerChangedError
		if !errors.Is(err, ErrSourceServerChanged) || !errors.As(err, &moved) || moved.From != uuidA || moved.To != uuidB {
			t.Fatalf("check = %v, want a SourceServerChangedError from %s to %s", err, uuidA, uuidB)
		}
	})
	t.Run("away and back before the first event: still stops", func(t *testing.T) {
		w := newServerWatch(uuidA, gomysql.MySQLFlavor)
		_ = w.observe((&fakeServer{uuid: uuidB}).read)
		_ = w.observe((&fakeServer{uuid: uuidA}).read)
		if !errors.Is(w.check(), ErrSourceServerChanged) {
			t.Fatal("a connection that reached another server must not be forgotten")
		}
	})
	t.Run("a failed read fails the connection, not the check", func(t *testing.T) {
		w := newServerWatch(uuidA, gomysql.MySQLFlavor)
		boom := errors.New("lost connection")
		if err := w.observe((&fakeServer{err: boom}).read); !errors.Is(err, boom) {
			t.Fatalf("observe = %v, want the read's error (the client then connects again)", err)
		}
		if err := w.check(); err != nil {
			t.Fatalf("check = %v", err)
		}
	})
	t.Run("no identity to compare: nothing is read", func(t *testing.T) {
		w := newServerWatch("", gomysql.MariaDBFlavor)
		srv := &fakeServer{serverID: "9"}
		if err := w.observe(srv.read); err != nil || srv.asked != 0 || w.check() != nil {
			t.Fatalf("observe = %v, queries %d, check %v; want nothing read and nothing said", err, srv.asked, w.check())
		}
	})
	t.Run("mariadb, another server_id", func(t *testing.T) {
		w := newServerWatch("server_id:1", gomysql.MariaDBFlavor)
		_ = w.observe((&fakeServer{serverID: "2", wsrep: "OFF"}).read)
		if !errors.Is(w.check(), ErrSourceServerChanged) {
			t.Fatal("want a stop")
		}
	})
	t.Run("nil watch", func(t *testing.T) {
		var w *serverWatch
		if w.check() != nil || w.observe(nil) != nil {
			t.Fatal("a nil watch says nothing")
		}
	})
}

// One restarts a run whose connection reached another server, at once and in
// process, like a cut transaction (#3497).
func TestOne_restartsWhenTheConnectionReachedAnotherServer(t *testing.T) {
	prevFn, prevDelay := oneRunFn, cutRestartDelay
	t.Cleanup(func() { oneRunFn, cutRestartDelay = prevFn, prevDelay })
	cutRestartDelay = time.Millisecond
	moved := &SourceServerChangedError{From: uuidA, To: uuidB}
	calls := 0
	oneRunFn = func(context.Context, Config) error {
		calls++
		if calls == 1 {
			return moved
		}
		return nil
	}
	if err := One(context.Background(), Config{}); err != nil || calls != 2 {
		t.Fatalf("err=%v calls=%d, want nil after 2 runs", err, calls)
	}
	if !strings.Contains(moved.Error(), uuidA) || !strings.Contains(moved.Error(), uuidB) {
		t.Errorf("message %q does not name both servers", moved.Error())
	}
}
