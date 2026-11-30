package console

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #3377, through the real copy: the privilege check the port puts in the
// statement's context is asked about what the copy will really read. The
// copy has the change history (events, in main, which holds a row image of
// shop.orders: "paid") and a captured table that is itself called
// shop.events. The forwarding account may read shop.events only. A bare
// "events" with no schema in use is the history, not shop.events: it is
// refused, and the source is never asked about shop.events for it.
func TestSQLSourceReadCheck_throughTheCopy(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	runner := sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	f := newSQLFixture(t, runner, true)
	schemaFile := filepath.Join(t.TempDir(), "shop.events-schema.sql")
	ddl := "CREATE TABLE `events` (\n  `id` int NOT NULL,\n  `kind` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	if err := os.WriteFile(schemaFile, []byte(ddl), 0o644); err != nil {
		t.Fatal(err)
	}
	cols, err := baseline.ParseSchema(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(f.schemaDir, "events.parquet"), cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]string{"7", "click"}, []bool{false, false}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		stmt  string
		asked []string // the tables the source is asked about
		ok    bool     // answered
		body  string   // a piece of the body
	}{
		// The history, under its bare name and under main: refused, and no
		// table is asked about.
		{"SELECT table_name, row_after::text AS img FROM events", nil, false, "written in the copy's SQL"},
		{"SELECT table_name, row_after::text AS img FROM main.events", nil, false, "written in the copy's SQL"},
		// The captured table, qualified: asked about, and answered.
		{"SELECT kind::text AS k FROM shop.events", []string{"shop.events"}, true, "click"},
		// A table the account may not read: asked about, and refused.
		{"SELECT status::text AS s FROM shop.orders", []string{"shop.orders"}, false, "SELECT command denied"},
	}
	for _, c := range cases {
		var asked []string
		canRead := func(_ context.Context, tables []sqlsandbox.TableRef) error {
			for _, tb := range tables {
				asked = append(asked, tb.Schema+"."+tb.Name)
			}
			for _, tb := range tables {
				if !(strings.EqualFold(tb.Schema, "shop") && strings.EqualFold(tb.Name, "events")) {
					return errors.New("SELECT command denied for " + tb.Schema + "." + tb.Name)
				}
			}
			return nil
		}
		f.expectArchive()
		req := httptest.NewRequest("POST", "/api/sql", strings.NewReader(`{"sql":"`+c.stmt+`"}`))
		req = req.WithContext(sqlsandbox.WithSourceCanRead(req.Context(), canRead))
		rec := httptest.NewRecorder()
		f.s.handleSQL(rec, req)
		body := rec.Body.String()
		t.Logf("%s\n  asked %v, %d %.300s", c.stmt, asked, rec.Code, body)
		if (rec.Code == 200) != c.ok || !strings.Contains(body, c.body) || !slices.Equal(asked, c.asked) {
			t.Errorf("%s: %d %q asked %v; want answered %v with %q, asked %v", c.stmt, rec.Code, body, asked, c.ok, c.body, c.asked)
		}
		if strings.Contains(body, "paid") {
			t.Errorf("%s: the history's row image of shop.orders was served: %s", c.stmt, body)
		}
	}
}
