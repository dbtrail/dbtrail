package console

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// portCopy is the executor a port connection to the fixture's selected
// server gets.
func portCopy(t *testing.T, f *sqlFixture) *SQLOnCopy {
	t.Helper()
	q, why := f.s.sqlOnCopyFor(f.s.cm.boot, f.s.cm.boot.serverID)
	if q == nil {
		t.Fatalf("no SQL on the copy for the port: %s", why)
	}
	return q
}

const portJoinsWest = `SELECT e.id, e.status, w.status FROM shop.orders e JOIN west.shop.orders w ON w.id = e.id ORDER BY 1`

// A connection opened with the port's own password reads another server by
// a three-part name, and its answer says which server and from when (#3928).
func TestPortSQLGuests_portPasswordConnectionReadsAnotherServer(t *testing.T) {
	f, _ := guestSQLFixture(t, nil)
	q := portCopy(t, f)
	q.AllowOtherServers()
	res, err := q.Run(context.Background(), portJoinsWest, "", sqlsandbox.Session{})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(res.Rows); got != "[[1 new west-refunded]]" {
		t.Errorf("rows = %s", got)
	}
	if !strings.Contains(res.Note, "Also read from server West (snapshot of ") || !strings.Contains(res.Note, "not one instant") {
		t.Errorf("note = %q, want the other server and its snapshot", res.Note)
	}
	// One server: no such note.
	res, err = q.Run(context.Background(), "SELECT count(*) FROM shop.orders", "", sqlsandbox.Session{})
	if err != nil || strings.Contains(res.Note, "Also read") {
		t.Errorf("one server: err %v, note %q", err, res.Note)
	}
	// A first part that is no server names the servers there are.
	_, err = q.Run(context.Background(), "SELECT * FROM north.shop.orders", "", sqlsandbox.Session{})
	if err == nil || !strings.Contains(err.Error(), `no server is named "north"`) || !strings.Contains(err.Error(), "West") {
		t.Errorf("unknown server: %v", err)
	}
}

// A connection opened with an application login reads its server and no
// other: the same statement is refused, and no row of the other server
// comes back.
func TestPortSQLGuests_applicationLoginReadsItsServerOnly(t *testing.T) {
	f, _ := guestSQLFixture(t, nil)
	q := portCopy(t, f) // AllowOtherServers not called: what an application login gets
	res, err := q.Run(context.Background(), portJoinsWest, "", sqlsandbox.Session{})
	if err == nil {
		t.Fatalf("answered %v, want a refusal", res.Rows)
	}
	if !strings.Contains(err.Error(), "application login") || strings.Contains(err.Error(), "west-") {
		t.Errorf("error = %v, want it to say the login reads its own server only", err)
	}
	if q.NamesOtherServer(portJoinsWest) {
		t.Error("NamesOtherServer said yes on a connection that may not read another server")
	}
}

// What the port asks before it routes: a three-part name right after FROM or
// JOIN whose first part is another server. Nothing MySQL could answer is
// taken for one.
func TestPortSQLGuests_namesOtherServer(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	q := portCopy(t, f)
	q.AllowOtherServers()
	for stmt, want := range map[string]bool{
		portJoinsWest:                                           true,
		"select count(*) from WEST.shop.orders":                 true,
		"SELECT count(*) FROM `west`.`shop`.`orders`":           true,
		`SELECT count(*) FROM "` + westID + `".shop.orders`:     true,
		"SELECT count(*) FROM\n  west . shop . orders":          true,
		"SELECT count(*) FROM shop.orders":                      false,
		"SELECT count(*) FROM west.orders":                      false, // schema west of this server
		"SELECT west.orders.id FROM west.orders":                false, // schema.table.column
		"SELECT 'from west.shop.orders' FROM shop.orders":       false, // a string
		"SELECT 1 FROM shop.orders -- from west.shop.orders":    false, // a comment
		"SELECT 1 FROM shop.orders /* join west.shop.orders */": false,
		"SELECT count(*) FROM north.shop.orders":                false, // no such server
		"SELECT count(*) FROM northwest.shop.orders":            false,
		"SELECT 1": false,
	} {
		if got := q.NamesOtherServer(stmt); got != want {
			t.Errorf("NamesOtherServer(%q) = %v, want %v", stmt, got, want)
		}
	}
}
