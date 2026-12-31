package console

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// keepRows3935 writes one kept-rows file of schema.table under root, each
// row an (id, status, deleted at), and the record that covers from..through.
func keepRows3935(t *testing.T, root, schema, table, name string, from, through time.Time, rows ...string) string {
	t.Helper()
	dir := baseline.KeptTableDir(root, schema, table)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, baseline.KeptPKFileName), []byte("id\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(dir, name)
	if _, err := db.Exec(fmt.Sprintf(`COPY (SELECT id, status, id::VARCHAR AS %s, epoch(gone::TIMESTAMPTZ)::BIGINT AS %s, id::BIGINT AS %s
		FROM (VALUES %s) t(id, status, gone)) TO '%s' (FORMAT parquet)`,
		baseline.KeptPKColumn, baseline.KeptDeletedAtColumn, baseline.KeptSeqColumn, strings.Join(rows, ", "), path)); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteKeptCoverage(root, baseline.KeptCoverage{From: from, Through: through}); err != nil {
		t.Fatal(err)
	}
	return path
}

func newestSnapshot3935(t *testing.T, root string) time.Time {
	t.Helper()
	files, _, err := reconstruct.ListBaselinesReport(context.Background(), root)
	if err != nil || len(files) == 0 {
		t.Fatalf("list the fixture: %v, %v", files, err)
	}
	return files[0].SnapshotTime
}

// A statement on the copy reads a table together with the rows deleted from
// it since a moment, through the real worker.
func TestSQLSince_3935(t *testing.T) {
	f, _ := hiddenSQLFixture(t, nil)
	snap := newestSnapshot3935(t, f.root)
	const count = `{"sql":"SELECT count(*) AS n, string_agg(id || ':' || status, ' ' ORDER BY id) AS ids FROM shop.orders_since('%s')"}`

	// Nothing is kept here: refused with what it takes, not DuckDB's "does
	// not exist", and not the table alone.
	w := postSQL(t, f.s, fmt.Sprintf(count, "2026-01-01"))
	if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), "baseline-keep-deleted-rows") {
		t.Fatalf("with nothing kept: %d %s", w.Code, w.Body.String())
	}

	from := snap.Add(-48 * time.Hour)
	day := func(d int) string {
		return snap.Add(time.Duration(d) * 24 * time.Hour).Format("2006-01-02 15:04:05+00")
	}
	path := keepRows3935(t, f.root, "shop", "orders", "A.kept", from, snap,
		fmt.Sprintf("(1, 'old', '%s')", day(-1)), // alive again: the table's row wins
		fmt.Sprintf("(70, 'recent', '%s')", day(-1)), fmt.Sprintf("(71, 'older', '%s')", day(-2)))

	_, table := sqlAnswer(t, postSQL(t, f.s, `{"sql":"SELECT count(*) AS n, string_agg(id || ':' || status, ' ' ORDER BY id) AS ids FROM shop.orders"}`))
	if strings.Contains(table, "recent") {
		t.Fatalf("the table itself shows a deleted row: %s", table)
	}
	since := snap.Add(-36 * time.Hour).Format("2006-01-02 15:04:05")
	_, body := sqlAnswer(t, postSQL(t, f.s, fmt.Sprintf(count, since)))
	if !strings.Contains(body, "70:recent") || strings.Contains(body, "71:older") || strings.Contains(body, "1:old") {
		t.Fatalf("since %s: %s", since, body)
	}
	if strings.Contains(body, "Every deleted row is saved since") {
		t.Fatalf("a note about missing rows on a moment that is covered: %s", body)
	}
	// Before the kept rows start: answered, and said.
	_, body = sqlAnswer(t, postSQL(t, f.s, fmt.Sprintf(count, "2001-01-01")))
	if !strings.Contains(body, "71:older") || !strings.Contains(body, "Every deleted row is saved since "+from.Format("2006-01-02 15:04:05")) {
		t.Fatalf("since 2001: %s", body)
	}
	// With the table's schema in use, joined to the table itself.
	out, err := f.s.runSQL(context.Background(), f.s.cm.boot, "u", "SELECT count(*) FROM orders_since('"+since+"') s LEFT JOIN orders o ON o.id = s.id WHERE o.id IS NULL",
		"shop", 0, sqlsandbox.Session{})
	if err != nil || fmt.Sprint(out.Result.Rows) != "[[1]]" {
		t.Fatalf("with USE shop: %v, %v", out.Result.Rows, err)
	}

	// A file being replaced is not read beside the one that replaces it.
	body1, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), "A~B.kept"), body1, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, body = sqlAnswer(t, postSQL(t, f.s, fmt.Sprintf(count, since))); strings.Count(body, "70:recent") != 1 {
		t.Fatalf("a replaced file was read too: %s", body)
	}

	// The update that published this snapshot has not put its rows in place.
	staging := baseline.KeptStagingDir(f.root, reconstruct.SnapshotDirName(snap))
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	if w := postSQL(t, f.s, fmt.Sprintf(count, since)); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "has not finished saving") {
		t.Fatalf("with rows still staged: %d %s", w.Code, w.Body.String())
	}
	if err := os.RemoveAll(staging); err != nil {
		t.Fatal(err)
	}
	// A snapshot whose window was not kept.
	if err := baseline.WriteKeptCoverage(f.root, baseline.KeptCoverage{From: from, Through: snap.Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, body = sqlAnswer(t, postSQL(t, f.s, fmt.Sprintf(count, since))); !strings.Contains(body, "may be missing") {
		t.Fatalf("no note about a window that was not kept: %s", body)
	}
}

// A table no row was deleted from is read as it is, and a moment is still
// needed.
func TestSQLSince_tableWithNothingDeleted_3935(t *testing.T) {
	f, _ := hiddenSQLFixture(t, nil)
	snap := newestSnapshot3935(t, f.root)
	if err := baseline.WriteKeptCoverage(f.root, baseline.KeptCoverage{From: snap.Add(-time.Hour), Through: snap}); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/api/sql", nil)
	info := httptest.NewRecorder()
	f.s.handleSQLInfo(info, req)
	if !strings.Contains(info.Body.String(), "deleted at the source are saved since") {
		t.Fatalf("the SQL page does not say deleted rows can be read: %s", info.Body.String())
	}
	_, want := sqlAnswer(t, postSQL(t, f.s, `{"sql":"SELECT count(*) AS n FROM shop.orders"}`))
	_, got := sqlAnswer(t, postSQL(t, f.s, `{"sql":"SELECT count(*) AS n FROM shop.orders_since(now())"}`))
	rows := func(s string) string { i := strings.Index(s, `"rows":`); return s[i : i+20] }
	if rows(got) != rows(want) {
		t.Fatalf("since: %s, table: %s", got, want)
	}
	if w := postSQL(t, f.s, `{"sql":"SELECT * FROM shop.nothere_since('2026-01-01')"}`); w.Code == http.StatusOK || !strings.Contains(w.Body.String(), "nothere_since") {
		t.Fatalf("a table that is not there: %d %s", w.Code, w.Body.String())
	}
}

// What a server hides stays hidden in its deleted rows.
func TestSQLSince_hidden_3935(t *testing.T) {
	for _, c := range []struct {
		rules *hiderules.Rules
		sql   string
		want  string
	}{
		{&hiderules.Rules{Columns: []string{"shop.orders.status"}}, "SELECT * FROM shop.orders_since('2001-01-01')", ""},
		{&hiderules.Rules{Columns: []string{"shop.orders.status"}}, "SELECT status FROM shop.orders_since('2001-01-01')", "hides some tables and columns"},
		{&hiderules.Rules{Columns: []string{"shop.orders.id"}}, "SELECT * FROM shop.orders_since('2001-01-01')", "is hidden"},
		{&hiderules.Rules{Tables: []string{"shop.orders"}}, "SELECT * FROM shop.orders_since('2001-01-01')", "hidden by"},
	} {
		f, _ := hiddenSQLFixture(t, c.rules)
		snap := newestSnapshot3935(t, f.root)
		keepRows3935(t, f.root, "shop", "orders", "A.kept", snap.Add(-time.Hour), snap, "(70, 'secret', '2026-01-01 00:00:00+00')")
		w := postSQL(t, f.s, `{"sql":`+jsonString(c.sql)+`}`)
		if strings.Contains(w.Body.String(), "secret") {
			t.Errorf("%+v %s: shows a hidden value: %s", c.rules, c.sql, w.Body.String())
		}
		if c.want == "" && (w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "70")) {
			t.Errorf("%+v %s: %d %s", c.rules, c.sql, w.Code, w.Body.String())
		}
		if c.want != "" && (w.Code == http.StatusOK || !strings.Contains(w.Body.String(), c.want)) {
			t.Errorf("%+v %s: %d %s, want %q", c.rules, c.sql, w.Code, w.Body.String(), c.want)
		}
	}
}

// The kept rows a statement was reading are replaced while it runs: it runs
// once more over the ones that stand now.
func TestSQLSince_filesReplacedMeanwhile_3935(t *testing.T) {
	f, _ := hiddenSQLFixture(t, nil)
	snap := newestSnapshot3935(t, f.root)
	path := keepRows3935(t, f.root, "shop", "orders", "A.kept", snap.Add(-time.Hour), snap, "(70, 'gone', '2026-01-01 00:00:00+00')")
	runs := 0
	f.s.sqlViewsObserver = func(views.Input) {
		if runs++; runs == 1 {
			if err := os.Rename(path, filepath.Join(filepath.Dir(path), "A~B.kept")); err != nil {
				t.Error(err)
			}
		}
	}
	w := postSQL(t, f.s, `{"sql":"SELECT status FROM shop.orders_since('2001-01-01') WHERE id = 70"}`)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "gone") || runs != 2 {
		t.Fatalf("%d %s after %d runs", w.Code, w.Body.String(), runs)
	}
}

func TestSQLSinceNames_3935(t *testing.T) {
	if sqlsandbox.SinceSuffix != views.SinceMacroSuffix {
		t.Fatalf("two spellings of the suffix: %q and %q", sqlsandbox.SinceSuffix, views.SinceMacroSuffix)
	}
	q := &SQLOnCopy{}
	for stmt, want := range map[string]bool{
		"SELECT * FROM shop.orders_since('2026-01-01')":               true,
		"select * from `shop`.`orders_since`('2026-01-01')":           true,
		"SELECT 1 FROM a JOIN orders_since ('2026-01-01') o USING(i)": true,
		"SELECT days_since(created) FROM orders":                      false,
		"SELECT * FROM orders_since WHERE id = 1":                     false,
		"SELECT * FROM orders WHERE note = 'x from orders_since(1)'":  false,
		"SELECT * FROM orders /* from orders_since(1) */":             false,
	} {
		if got := q.NamesDeletedRows(stmt); got != want {
			t.Errorf("%s: %v, want %v", stmt, got, want)
		}
	}
}
