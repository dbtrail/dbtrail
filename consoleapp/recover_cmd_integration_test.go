//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/audittest"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Against the daemon's real handler: what `recover` writes is the `sql` the
// route answers for the same server and filters, the filters reach the
// route under the names it reads (a wrong key would be ignored and the
// script would undo more), and going through the route records the one
// audit event the web interface's Undo records.
func TestRecoverCommandIsTheRoutesScript(t *testing.T) {
	for _, cs := range []struct {
		name, flavor, schema string
		// want is in the script; never is in nothing the reader sees.
		want, never string
	}{
		{"mysql", "", "shop", "INSERT INTO `shop`.`orders`", ""},
		{"postgres", console.FlavorPostgres, "public", `INSERT INTO "public"."orders"`, "MySQL"},
	} {
		t.Run(cs.name, func(t *testing.T) {
			db, dbName := testutil.CreateTestDB(t)
			testutil.InitIndexTables(t, db)
			if cs.flavor == console.FlavorPostgres {
				testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, flavor, last_checkpoint, server_id, source_health) VALUES (1, 'gtid', 'postgres', UTC_TIMESTAMP(), 1, '{}')`)
			}
			for i, col := range []string{"id", "note"} {
				key, typ := "", "varchar"
				if col == "id" {
					key, typ = "PRI", "int"
				}
				testutil.InsertSnapshot(t, db, 1, "2026-01-01 00:00:00", cs.schema, "orders", col, i+1, key, typ, "NO")
			}
			// Three deletes in orders, one in another table, one in orders
			// before --since: the filters must leave out the last two.
			del := func(ts, table, pk, row string) {
				testutil.InsertEvent(t, db, "binlog.000001", 100, 200, ts, nil, cs.schema, table, uint8(event.EventDelete), pk, nil, []byte(row), nil)
			}
			del("2026-12-07 09:00:01", "orders", "1", `{"id":1,"note":"first"}`)
			del("2026-12-07 09:00:02", "orders", "2", `{"id":2,"note":"it's two"}`)
			del("2026-12-07 09:00:03", "orders", "3", `{"id":3,"note":"three"}`)
			del("2026-12-07 09:00:02", "customers", "9", `{"id":9,"note":"other table"}`)
			del("2026-12-07 08:00:00", "orders", "4", `{"id":4,"note":"before since"}`)

			reg, err := console.LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reg.Add(console.ServerEntry{Name: "other", DSN: testutil.IntegrationDSN(dbName), Flavor: cs.flavor}); err != nil {
				t.Fatal(err)
			}
			shop, err := reg.Add(console.ServerEntry{Name: "shop", DSN: testutil.IntegrationDSN(dbName), Flavor: cs.flavor})
			if err != nil {
				t.Fatal(err)
			}
			srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg})
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewServer(srv.Handler())
			t.Cleanup(ts.Close)
			c := &ctlClient{base: ts.URL, token: "tok", hc: ts.Client()}
			rec := audittest.Install(t)

			filters := recoverFilters{Schema: cs.schema, Table: "orders", EventType: "DELETE", Since: "2026-12-07 09:00:00"}
			body, _ := json.Marshal(filters)
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/recover", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer tok")
			req.Header.Set(console.ServerHeader, shop.ID)
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("the route answered %d: %s", resp.StatusCode, raw)
			}
			var route struct {
				SQL string `json:"sql"`
			}
			if err := json.Unmarshal(raw, &route); err != nil {
				t.Fatal(err)
			}
			rec.Reset()

			var out, note bytes.Buffer
			if err := runRecover(context.Background(), c, "shop", filters, "", &out, &note); err != nil {
				t.Fatal(err)
			}
			if out.String() != route.SQL {
				t.Fatalf("the command's script differs from the route's.\ncommand:\n%s\nroute:\n%s", out.String(), route.SQL)
			}
			script := out.String()
			if strings.Count(script, cs.want) != 3 {
				t.Errorf("want 3 x %s (ids 1, 2, 3):\n%s", cs.want, script)
			}
			for _, left := range []string{"other table", "before since"} {
				if strings.Contains(script, left) {
					t.Errorf("the script undoes the change filtered out (%s): a filter did not reach the route\n%s", left, script)
				}
			}
			if !strings.Contains(note.String(), `undoes 3 changes of "shop"`) {
				t.Errorf("note = %q", note.String())
			}
			if cs.never != "" && strings.Contains(script+note.String(), cs.never) {
				t.Errorf("what the reader sees says %s:\n%s\n%s", cs.never, script, note.String())
			}

			var generated int
			for _, ev := range rec.Events() {
				if ev.Surface == "console" && ev.Action == "recover.generate" {
					generated++
					if ev.Schema != cs.schema || ev.Table != "orders" {
						t.Errorf("audited %s.%s, want %s.orders", ev.Schema, ev.Table, cs.schema)
					}
				}
			}
			if generated != 1 {
				t.Errorf("the command recorded %d console recover.generate events, want 1: %+v", generated, rec.Events())
			}

			// A filter that matches nothing: exit 0, the route's empty
			// script, and a line that says so.
			out.Reset()
			note.Reset()
			if err := runRecover(context.Background(), c, "shop", recoverFilters{Schema: cs.schema, Table: "no_such_table"}, "", &out, &note); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(note.String(), "No recorded change") {
				t.Errorf("no-match note = %q", note.String())
			}
			if cs.never != "" && strings.Contains(out.String()+note.String(), cs.never) {
				t.Errorf("the no-match texts say %s:\n%s%s", cs.never, out.String(), note.String())
			}
		})
	}
}
