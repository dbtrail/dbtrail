package console

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/hiderules"
)

// guestHome is the fixture's selected server.
func guestHome(t *testing.T, f *sqlFixture, _ string) *bundle {
	t.Helper()
	return f.s.cm.boot
}

// The MCP sql tool reads another server by a three-part name, as the SQL
// page does, and its answer names the server and its snapshot (#3928).
func TestMCPSQLGuests_joinAcrossTwoServers(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	run := f.s.mcpSQLRunner(guestHome(t, f, westID))

	ans, err := run(context.Background(),
		"SELECT e.id, e.status, w.status FROM shop.orders e JOIN west.shop.orders w ON w.id = e.id ORDER BY 1", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(ans.Result.Rows); got != "[[1 new west-refunded]]" {
		t.Errorf("rows = %s, want the call's server beside west", got)
	}
	if len(ans.OtherServers) != 1 || ans.OtherServers[0].ID != westID || ans.OtherServers[0].Name != "West" || ans.OtherServers[0].CopyUpdatedAt == nil {
		t.Fatalf("other servers = %+v, want west with its snapshot's time", ans.OtherServers)
	}

	// A statement that names no other server lists none.
	ans, err = run(context.Background(), "SELECT count(*) FROM shop.orders", "", 10)
	if err != nil || len(ans.OtherServers) != 0 {
		t.Errorf("two-part names: err %v, other servers %+v", err, ans.OtherServers)
	}
}

// Another server's archive switch holds for an MCP call too.
func TestMCPSQLGuests_archiveOffRefuses(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	f.s.cm.bundles[westID] = &bundle{serverID: westID, baselineSrc: f.root, baselineConfigured: true, noArchive: true}
	_, err := f.s.mcpSQLRunner(guestHome(t, f, westID))(context.Background(), "SELECT count(*) FROM west.shop.orders", "", 10)
	if err == nil || !strings.Contains(err.Error(), "West") {
		t.Fatalf("err = %v, want a refusal that names West", err)
	}
}

// Another server's hidden columns stay hidden from an MCP call.
func TestMCPSQLGuests_hiddenRulesHold(t *testing.T) {
	f, westID := guestSQLFixture(t, &hiderules.Rules{Columns: []string{"shop.orders.status"}})
	ans, err := f.s.mcpSQLRunner(guestHome(t, f, westID))(context.Background(), "SELECT * FROM west.shop.orders ORDER BY 1", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ans.Result.Columns) != 1 || ans.Result.Columns[0].Name != "id" || strings.Contains(fmt.Sprint(ans.Result.Rows), "west-") {
		t.Fatalf("columns %+v rows %v, want id alone", ans.Result.Columns, ans.Result.Rows)
	}
}

// A first part that is no server is told so, with the servers there are,
// on the SQL page and on MCP.
func TestSQLGuests_unknownServerNamesTheServers(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	_, code, body := guestAnswer(t, f, "SELECT * FROM north.shop.orders")
	if code != http.StatusBadRequest || !strings.Contains(body, `no server is named \"north\"`) || !strings.Contains(body, "West") {
		t.Errorf("SQL page: %d %s, want a refusal that lists West", code, body)
	}
	_, err := f.s.mcpSQLRunner(guestHome(t, f, westID))(context.Background(), "SELECT * FROM north.shop.orders", "", 10)
	if err == nil || !strings.Contains(err.Error(), `no server is named "north"`) || !strings.Contains(err.Error(), "West") {
		t.Errorf("MCP: %v, want a refusal that lists West", err)
	}
	// The selected server named as a first part: said in its own words.
	home := guestHome(t, f, westID)
	_, code, body = guestAnswer(t, f, `SELECT * FROM "`+home.serverID+`".shop.orders`)
	if code != http.StatusBadRequest || !strings.Contains(body, "is the selected server") {
		t.Errorf("the selected server's id as a first part: %d %s", code, body)
	}
	// An unknown TABLE is still DuckDB's own error, not this one.
	_, code, body = guestAnswer(t, f, "SELECT * FROM shop.nothere")
	if strings.Contains(body, "no server is named") {
		t.Errorf("an unknown table: %d %s", code, body)
	}
}
