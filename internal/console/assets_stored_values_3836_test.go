package console

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
)

// #3836: the page says which tables of an update may hold values an earlier
// version wrote wrong, and what to set to have them read again. The page's
// own function runs in node over a document marshalled from the server's
// own type.
func TestStoredValueWords_namesTheTablesAndTheOption(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv(requireNodeEnv) != "" {
			t.Fatalf("%s is set and node is not on PATH", requireNodeEnv)
		}
		t.Skip("node is not installed")
	}
	kept, omitted := StoredValueTablesOf([][2]string{{"shop.orders", "the copy may hold a value of `memo` as the index stores it"}, {"shop.items", "x"}})
	one, _ := json.Marshal(backupScheduleRunDTO{Method: "refresh", OK: true, StoredValueTables: kept[:1], StoredValueTablesOmitted: omitted})
	two, _ := json.Marshal(backupScheduleRunDTO{Method: "refresh", OK: true, StoredValueTables: kept})
	hidden, _ := json.Marshal(backupScheduleRunDTO{Method: "refresh", OK: true, StoredValueTablesOmitted: 2})
	none, _ := json.Marshal(backupScheduleRunDTO{Method: "refresh", OK: true})
	script := functionBody(t, readAsset(t, "app.js"), "function storedValueWords(") +
		"\nconsole.log(JSON.stringify([" + strings.Join([]string{string(one), string(two), string(hidden), string(none)}, ",") + "].map(storedValueWords)));"
	path := filepath.Join(t.TempDir(), "stored.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got []*struct {
		Head string `json:"head"`
		Rows []struct{ Name, Reason string }
		More string `json:"more"`
	}
	if err := json.Unmarshal(raw, &got); err != nil || len(got) != 4 {
		t.Fatalf("parse %s: %v", raw, err)
	}
	if got[3] != nil {
		t.Errorf("a run with no such table drew %+v", got[3])
	}
	for i, want := range []string{
		"1 table of this copy may hold wrong values",
		"baseline-reread-stored-values = shop.orders and restart",
	} {
		if got[0] == nil || !strings.Contains(got[0].Head, want) {
			t.Errorf("one table, sentence %d: %+v does not say %q", i, got[0], want)
		}
	}
	if got[0] != nil && (len(got[0].Rows) != 1 || got[0].Rows[0].Name != "shop.orders" || !strings.Contains(got[0].Rows[0].Reason, "`memo`")) {
		t.Errorf("one table: rows = %+v", got[0].Rows)
	}
	if got[1] == nil || !strings.Contains(got[1].Head, "2 tables") || !strings.Contains(got[1].Head, "= shop.orders,shop.items and restart") {
		t.Errorf("two tables: %+v", got[1])
	}
	// A session whose profile hides table names: the count, and where the
	// names are.
	if got[2] == nil || !strings.Contains(got[2].Head, "2 tables") || !strings.Contains(got[2].Head, "the tables DBTrail's log names") || len(got[2].Rows) != 0 {
		t.Errorf("names withheld: %+v", got[2])
	}
}

// A session with a data profile gets the count of such tables, not their
// names, on the status and on the schedule's last run.
func TestStoredValueTables_withheldFromASessionWithAProfile(t *testing.T) {
	kept, _ := StoredValueTablesOf([][2]string{{"shop.orders", "x"}})
	r := httptest.NewRequest("GET", "/api/baselines", nil)
	open := withholdRefusedTables(r, BaselineStatus{StoredValueTables: kept})
	if len(open.StoredValueTables) != 1 || open.StoredValueTablesOmitted != 0 || open.StoredValueTables[0].Verdict != VerdictStoredValues {
		t.Errorf("a session with no profile got %+v / %d", open.StoredValueTables, open.StoredValueTablesOmitted)
	}
	profiled := r.WithContext(context.WithValue(r.Context(), policyCtxKey{},
		&ext.AccessPolicy{Profile: "analyst", Permissions: ext.AllPermissions()}))
	if !sessionRestricted(profiled) {
		t.Fatal("the fixture session is not restricted; this test covers nothing")
	}
	got := withholdRefusedTables(profiled, BaselineStatus{StoredValueTables: kept})
	if got.StoredValueTables != nil || got.StoredValueTablesOmitted != 1 {
		t.Errorf("status for a session with a profile: %+v / %d, want no name and a count of 1", got.StoredValueTables, got.StoredValueTablesOmitted)
	}
	dto := withholdScheduleTables(profiled, &backupScheduleDTO{LastRun: &backupScheduleRunDTO{StoredValueTables: kept}})
	if dto.LastRun.StoredValueTables != nil || dto.LastRun.StoredValueTablesOmitted != 1 {
		t.Errorf("schedule for a session with a profile: %+v / %d", dto.LastRun.StoredValueTables, dto.LastRun.StoredValueTablesOmitted)
	}
}
