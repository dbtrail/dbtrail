//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Against the daemon's real handler: what `views` writes is what
// GET /api/views.sql answers for the same server and the same boxes, byte
// for byte. The file's header carries the second it was made, so two reads
// in different seconds differ there and nowhere else; the comparison is
// retried until both land in one second, and any other difference fails.
func TestViewsCommandIsTheRoutesFile(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)

	base := t.TempDir()
	for _, table := range []string{"orders.parquet", "users.parquet"} {
		p := filepath.Join(base, "2026-06-10T12-00-00Z", "shop", table)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	reg, err := console.LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "billing", DSN: testutil.IntegrationDSN(dbName)}); err != nil {
		t.Fatal(err)
	}
	shop, err := reg.Add(console.ServerEntry{Name: "shop", DSN: testutil.IntegrationDSN(dbName), BaselineDir: base})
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

	route := func(t *testing.T, query string) []byte {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/views.sql"+query, nil)
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set(console.ServerHeader, shop.ID)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("the route answered %d: %s", resp.StatusCode, body)
		}
		return body
	}
	withoutStamp := func(b []byte) string {
		var keep []string
		for _, l := range strings.Split(string(b), "\n") {
			if !strings.Contains(l, "Generated") && !strings.Contains(l, "generated") {
				keep = append(keep, l)
			}
		}
		return strings.Join(keep, "\n")
	}

	for _, cs := range []struct {
		name  string
		opts  viewsOptions
		query string
		want  string
	}{
		{"as the button by default", viewsOptions{}, "", `CREATE OR REPLACE VIEW "shop"."orders"`},
		{"with the change log", viewsOptions{IncludeEvents: true}, "?include_events=1", "events"},
	} {
		t.Run(cs.name, func(t *testing.T) {
			var got, want []byte
			same := false
			for range 5 {
				var out bytes.Buffer
				if err := runViews(context.Background(), c, "shop", cs.opts, &out, io.Discard); err != nil {
					t.Fatal(err)
				}
				got, want = out.Bytes(), route(t, cs.query)
				if bytes.Equal(got, want) {
					same = true
					break
				}
				if withoutStamp(got) != withoutStamp(want) {
					t.Fatalf("the command's file differs from the route's beyond the time it was made.\ncommand:\n%s\nroute:\n%s", got, want)
				}
			}
			if !same {
				t.Fatalf("five reads never landed in one second:\ncommand:\n%s\nroute:\n%s", got, want)
			}
			if !strings.Contains(string(got), cs.want) {
				t.Errorf("the file has no %q:\n%s", cs.want, got)
			}
			if strings.Contains(string(got), `"billing"`) {
				t.Errorf("the file names the other server:\n%s", got)
			}
		})
	}
}
