package shim

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// namingFreeSQL is a copy that says which statements name a table of
// another server (OtherServerNamer).
type namingFreeSQL struct {
	*fakeFreeSQL
	asked []string
}

func (n *namingFreeSQL) NamesOtherServer(statement string) bool {
	n.asked = append(n.asked, statement)
	return strings.Contains(statement, "west.")
}

func newOtherServerRig(t *testing.T, r *fakeRouter, f *fakeFreeSQL, cfg RouterConfig) (*hintRig, *namingFreeSQL) {
	t.Helper()
	rig := newHintRig(t, r, f, cfg)
	n := &namingFreeSQL{fakeFreeSQL: f}
	rig.h.BindFreeSQL(n)
	return rig, n
}

const namesWest = "SELECT e.id FROM shop.orders e JOIN west.shop.orders w ON w.id = e.id"

// On a routed connection, a statement that names a table of another server
// is the copy's: no EXPLAIN on the source, nothing forwarded, counted under
// other_server (#3928). One that names none is routed as before.
func TestOtherServer_routedConnectionAnswersFromTheCopy_3928(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig, _ := newOtherServerRig(t, r, f, RouterConfig{AnyCopyAge: true})
	res, err := rig.h.HandleQuery(namesWest)
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, res); got != "copy" {
		t.Fatalf("answered by %s, want the copy", got)
	}
	if len(r.explained) != 0 || len(r.forwarded) != 0 {
		t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
	}
	if want := []string{"answered:copy/other_server", "observe:copy/other_server"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("told %q, want %q", rig.told, want)
	}

	rig.told = nil
	if _, err := rig.h.HandleQuery("SELECT id FROM shop.orders WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if len(r.explained) != 1 {
		t.Errorf("a statement of one server was not planned on the source: EXPLAIN %q", r.explained)
	}
}

// What the copy cannot answer of such a statement is refused with the copy's
// reason, and never handed to MySQL.
func TestOtherServer_copyRefusalIsNotForwarded_3928(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{err: errors.New(`server "west" has no snapshot to read yet`), updatedAt: time.Now()}
	rig, _ := newOtherServerRig(t, r, f, RouterConfig{AnyCopyAge: true})
	_, err := rig.h.HandleQuery(namesWest)
	if err == nil || !strings.Contains(err.Error(), "has no snapshot to read yet") {
		t.Fatalf("error %v, want the copy's reason", err)
	}
	if len(r.explained) != 0 || len(r.forwarded) != 0 {
		t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
	}
	if want := []string{"observe:refused/other_server"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("told %q, want %q", rig.told, want)
	}
}

// A connection that sends nothing to the copy refuses it in words about the
// other server, not about a hint the statement does not carry.
func TestOtherServer_refusalNamesTheOtherServer_3928(t *testing.T) {
	r := &fakeRouter{}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig, _ := newOtherServerRig(t, r, f, RouterConfig{})
	_, err := rig.h.HandleQuery(namesWest)
	var me *mysql.MyError
	if !errors.As(err, &me) || me.Code != mysql.ER_NOT_SUPPORTED_YET ||
		!strings.Contains(me.Message, "names a table of another server") ||
		strings.Contains(me.Message, "DBTRAIL_COPY") || !strings.Contains(me.Message, "not sent to MySQL") {
		t.Fatalf("error %v, want 1235 about the other server", err)
	}
	if f.calls != 0 || len(r.forwarded) != 0 {
		t.Errorf("the copy was asked %d times, MySQL forwarded %q", f.calls, r.forwarded)
	}
}

// A copy that does not say (the standalone shim's, a PostgreSQL router's) is
// never asked, and its statements are routed as before.
func TestOtherServer_copyThatDoesNotSay_3928(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	if _, err := rig.h.HandleQuery(namesWest); err != nil {
		t.Fatal(err)
	}
	if len(r.explained) != 1 || f.calls != 0 {
		t.Errorf("EXPLAIN %q, the copy asked %d times: want the statement routed", r.explained, f.calls)
	}
}
