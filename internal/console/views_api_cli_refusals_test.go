package console

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
)

// The refusals `bintrail-console views` tells apart by their sentence
// (ViewsNothingToDescribe, ViewsNoViewPrefix, ViewsNoPortableBaselinePrefix)
// are the ones this route really gives. Reworded here without the shared
// value, the command would fall back to the route's web-interface wording.
func TestViewsRefusalsTheCLIRecognizes(t *testing.T) {
	errorOf := func(t *testing.T, body []byte) string {
		t.Helper()
		var e struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(body, &e); err != nil {
			t.Fatalf("not a JSON error: %s", body)
		}
		return e.Error
	}

	t.Run("nothing to describe", func(t *testing.T) {
		srv := newViewsServer(t, "", false)
		rec, body := doServersReq(t, srv, "GET", "/api/views.sql", "")
		if rec.Code != 404 || errorOf(t, body) != ViewsNothingToDescribe {
			t.Errorf("code = %d, body = %s; want 404 with %q", rec.Code, body, ViewsNothingToDescribe)
		}
	})

	t.Run("no view without the change log", func(t *testing.T) {
		dir := t.TempDir()
		local := filepath.Join(dir, "bintrail_id=only-local", "event_date=2026-06-05", "event_hour=10")
		if err := os.MkdirAll(local, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(local, "events.parquet"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		mock.ExpectQuery("FROM archive_state").WillReturnRows(sqlmock.NewRows(
			[]string{"bintrail_id", "sample_local", "sample_bucket", "sample_key"}).
			AddRow("only-local", filepath.Join(local, "events.parquet"), nil, nil))
		srv := newViewsServer(t, "", false)
		srv.cm.boot.db = db
		rec, body := doServersReq(t, srv, "GET", "/api/views.sql", "")
		if rec.Code != 404 || !strings.HasPrefix(errorOf(t, body), ViewsNoSnapshotNoViewPrefix+" ") {
			t.Errorf("code = %d, body = %s; want 404 starting %q", rec.Code, body, ViewsNoSnapshotNoViewPrefix)
		}
	})

	t.Run("portable with one location", func(t *testing.T) {
		dir := t.TempDir()
		writeBaselineFixture(t, dir, "2026-06-10T12-00-00Z", "shop", "orders.parquet")
		srv := newViewsServer(t, dir, false)
		rec, body := doServersReq(t, srv, "GET", "/api/views.sql?portable_baseline=1", "")
		if rec.Code != 422 || !strings.HasPrefix(errorOf(t, body), ViewsNoPortableBaselinePrefix+": ") {
			t.Errorf("code = %d, body = %s; want 422 starting %q", rec.Code, body, ViewsNoPortableBaselinePrefix)
		}
	})
}
