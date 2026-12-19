package console

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/query"
)

// More history token cases, through the whole handler chain: a Bearer beside
// a full-access cookie, the remaining allowed routes at 200, path spellings
// the outer router cleans, the authzMiddleware branch, server selection, a
// trailing slash, and a startup profile.

// historyEventRow is one INSERT row of app.users with the given email.
func historyEventRow(t *testing.T, id int64, email string) *sqlmock.Rows {
	t.Helper()
	cols := []string{
		"event_id", "binlog_file", "start_pos", "end_pos", "event_timestamp",
		"gtid", "connection_id", "schema_name", "table_name", "event_type", "pk_values",
		"changed_columns", "row_before", "row_after", "schema_version", "query_text", "query_hash",
		"commit_ts_us",
	}
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	return sqlmock.NewRows(cols).AddRow(
		id, "bin.000001", int64(4), int64(40), ts,
		nil, nil, "app", "users", int64(parser.EventInsert), "42",
		nil, nil, []byte(`{"id":42,"email":"`+email+`"}`), int64(0), nil, nil, nil,
	)
}

// The history Bearer is judged on its own even when the request also carries
// a valid full-access session cookie: the refused routes get the history 403
// and the handler is never reached.
func TestHistoryBearerBesideAFullAccessCookie(t *testing.T) {
	srv, id := newHistoryServer(t)
	sess, _, err := srv.sessions.Issue()
	if err != nil {
		t.Fatal(err)
	}
	send := func(method, path, bearer string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://"+histTestHost+path, strings.NewReader(`{"sql":"SELECT 1","schema":"app","table":"users"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(serverHeader, id)
		req.AddCookie(&http.Cookie{Name: sessionCookieNameFor(req), Value: sess})
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}
	wantBody, _ := json.Marshal(map[string]string{"error": historyRouteMessage})
	for _, path := range []string{"/api/sql", "/api/recover-cascade"} {
		// The cookie alone is a full-access session: it reaches the handler.
		if rec := send("POST", path, ""); rec.Code == http.StatusUnauthorized || rec.Code == http.StatusForbidden {
			t.Fatalf("POST %s with the cookie alone = %d %s, want the handler reached", path, rec.Code, rec.Body)
		}
		rec := send("POST", path, histTestToken)
		if rec.Code != http.StatusForbidden || strings.TrimSpace(rec.Body.String()) != string(wantBody) {
			t.Errorf("POST %s with the history Bearer and the cookie = %d %s, want exactly the history 403 %s", path, rec.Code, rec.Body, wantBody)
		}
	}
}

// GET /api/schema-changes and GET /api/coverage answer 200 with content to
// the history token, on a mocked index.
func TestHistoryTokenReadsSchemaChangesAndCoverage(t *testing.T) {
	db, mock, closeDB := newSQLMock(t)
	defer closeDB()
	at := time.Date(2026, 6, 1, 12, 0, 5, 0, time.UTC)
	rows := sqlmock.NewRows(schemaChangesCols)
	schemaChangeRow(rows, 7, at, "app", "users", "ALTER TABLE", "ALTER TABLE users ADD COLUMN x INT", "bin.000002", 300)
	mock.ExpectQuery(regexp.QuoteMeta(schemaChangesOrderBy)).WillReturnRows(rows)
	s := historyBootServer(t, db)
	w := histDo(t, s, "GET", "/api/schema-changes", histTestToken, "", "")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "ALTER TABLE users ADD COLUMN x INT") {
		t.Errorf("GET /api/schema-changes = %d %s, want 200 with the DDL text", w.Code, w.Body)
	}

	now := time.Now().UTC().Truncate(time.Second)
	latest := now.Add(-30 * time.Second)
	part := now.Add(-100 * time.Hour).Format("p_2006010215")
	cs := historyBootServer(t, coverageMockDB(t, part, latest, nil))
	cs.cm.boot.dbName = "binlog_index"
	w = histDo(t, cs, "GET", "/api/coverage", histTestToken, "", "")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /api/coverage = %d %s, want 200", w.Code, w.Body)
	}
	got := coverageGetBody(t, w.Body.Bytes())
	if got.DeltaFrom == "" || got.DeltaTo != latest.Format(consoleTSFormat) || got.Continuity != "none" {
		t.Errorf("GET /api/coverage = %+v, want the window ending at %s", got, latest.Format(consoleTSFormat))
	}
}

// A path the outer router cleans (a doubled slash, "." or "..", encoded or
// not) gets a redirect to the cleaned path, or the history 403: never a
// handler's answer.
func TestHistoryTokenCleanedPaths(t *testing.T) {
	srv, id := newHistoryServer(t)
	for _, p := range []string{
		"//api//sql", "/api//recover-cascade", "/api/./sql",
		"/api/events/../sql", "/api/events/%2e%2e/sql", "/api/events/%2E%2E/sql",
		"/api/events/../recover-cascade", "/api//events", "/api/events/./head",
	} {
		for _, method := range []string{"GET", "POST"} {
			rec := histDo(t, srv, method, p, histTestToken, id, `{}`)
			loc := rec.Header().Get("Location")
			switch {
			case rec.Code >= 300 && rec.Code < 400:
				low := strings.ToLower(loc)
				if loc == "" || strings.Contains(low, "//") || strings.Contains(low, "/./") || strings.Contains(low, "..") || strings.Contains(low, "%2e") {
					t.Errorf("%s %s = %d to %q, want a cleaned Location", method, p, rec.Code, loc)
				}
			case rec.Code == http.StatusForbidden && strings.Contains(rec.Body.String(), historyRouteMessage):
			default:
				t.Errorf("%s %s = %d %s, want a redirect or the history 403", method, p, rec.Code, rec.Body)
			}
		}
	}
}

// The authzMiddleware branch for the history token: a route put on the list
// by mistake, on a tier the policy does not hold, is still refused, naming
// the permission. POST /api/recover-cascade is kept off by the list ONLY:
// put on it, authzMiddleware lets it through, since its tier is held.
func TestHistoryTokenAuthzIsTheSecondCheck(t *testing.T) {
	saved := historyAllowedRoutes
	t.Cleanup(func() { historyAllowedRoutes = saved })
	historyAllowedRoutes = append(append([]historyRoute(nil), saved...),
		historyRoute{"GET", "/api/flashback"}, historyRoute{"POST", "/api/recover-cascade"})
	srv, id := newHistoryServer(t)

	rec := histDo(t, srv, "GET", "/api/flashback", histTestToken, id, "")
	want := "forbidden: the history token does not hold the " + string(ext.PermSettingsRead) + " permission this route needs"
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), want) {
		t.Errorf("GET /api/flashback on the list = %d %s, want 403 %q", rec.Code, rec.Body, want)
	}
	rec = histDo(t, srv, "POST", "/api/recover-cascade", histTestToken, id, `{}`)
	if rec.Code == http.StatusForbidden || rec.Code == http.StatusUnauthorized {
		t.Errorf("POST /api/recover-cascade on the list = %d %s, want authzMiddleware to let it through (the list is its only block)", rec.Code, rec.Body)
	}
}

// The X-Bintrail-Server header picks the server: each id reads only its own
// rows, no header reads the default one, and an unknown id is a 404, never
// another server's rows.
func TestHistoryTokenServerSelection(t *testing.T) {
	srv, prod := newHistoryServer(t)
	e, err := srv.cm.reg.Add(ServerEntry{Name: "stage", DSN: "u:x@tcp(127.0.0.1:9)/bintrail_index"})
	if err != nil {
		t.Fatal(err)
	}
	stage := e.ID
	set := func(id string, n int, email string) {
		t.Helper()
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		for range n {
			mock.ExpectQuery("FROM binlog_events").WillReturnRows(historyEventRow(t, 1, email))
		}
		srv.cm.mu.Lock()
		srv.cm.bundles[id] = &bundle{db: db, engine: query.New(db), noArchive: true, serverID: id}
		srv.cm.mu.Unlock()
	}
	set(prod, 2, "prod@x")
	set(stage, 2, "stage@x")

	for _, c := range []struct{ header, want, notWant string }{
		{stage, "stage@x", "prod@x"},
		{prod, "prod@x", "stage@x"},
		{"", "prod@x", "stage@x"},
	} {
		rec := histDo(t, srv, "GET", "/api/events?schema=app&table=users", histTestToken, c.header, "")
		body := rec.Body.String()
		if rec.Code != http.StatusOK || !strings.Contains(body, c.want) || strings.Contains(body, c.notWant) {
			t.Errorf("GET /api/events with %s %q = %d %s, want only %s", serverHeader, c.header, rec.Code, body, c.want)
		}
	}
	// The header picks the server for the undo SQL too: the statement is
	// built from the chosen server's row.
	rec := histDo(t, srv, "POST", "/api/recover", histTestToken, stage, `{"schema":"app","table":"users"}`)
	if body := rec.Body.String(); rec.Code != http.StatusOK || !strings.Contains(body, "DELETE") || !strings.Contains(body, "stage@x") || strings.Contains(body, "prod@x") {
		t.Errorf("POST /api/recover with %s %q = %d %s, want undo SQL from stage's row only", serverHeader, stage, rec.Code, body)
	}
	for _, unknown := range []string{"no-such-id", stage + "x", bootServerID} {
		rec := histDo(t, srv, "GET", "/api/events?schema=app&table=users", histTestToken, unknown, "")
		body := rec.Body.String()
		if rec.Code < 400 || rec.Code >= 500 || strings.Contains(body, "@x") {
			t.Errorf("GET /api/events with %s %q = %d %s, want a 4xx with no rows", serverHeader, unknown, rec.Code, body)
		}
	}
}

// A trailing slash on an allowed route passes the route check, then the
// router answers it as for any credential: 404 or 405, never another
// handler's 200.
func TestHistoryTokenTrailingSlash(t *testing.T) {
	srv, id := newHistoryServer(t)
	for _, c := range []struct{ method, path string }{{"GET", "/api/events/"}, {"POST", "/api/recover/"}, {"GET", "/api/servers/"}, {"GET", "/api/schemas/"}} {
		rec := histDo(t, srv, c.method, c.path, histTestToken, id, `{}`)
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s = %d %s, want 404 or 405", c.method, c.path, rec.Code, rec.Body)
		}
	}
}

// A profile set at startup (the console's global redaction and denied
// tables) applies to the history token as to every caller.
func TestHistoryTokenKeepsTheStartupProfile(t *testing.T) {
	db, mock, closeDB := newSQLMock(t)
	defer closeDB()
	mock.ExpectQuery("FROM binlog_events").WillReturnRows(historyEventRow(t, 1, "secret@x"))
	s := historyBootServer(t, db)
	s.redactCols = []query.SchemaTableColumn{{Schema: "app", Table: "users", Column: "email"}}
	s.profileActive = true
	rec := histDo(t, s, "GET", "/api/events?schema=app&table=users", histTestToken, "", "")
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "secret@x") || !strings.Contains(rec.Body.String(), `"id":42`) {
		t.Errorf("redacted column: GET /api/events = %d %s, want the row without the email", rec.Code, rec.Body)
	}

	db2, mock2, closeDB2 := newSQLMock(t)
	defer closeDB2()
	// Denied tables are kept out by the statement itself: the query must carry
	// the exclusion with the denied names.
	mock2.ExpectQuery(regexp.QuoteMeta("NOT (schema_name = ? AND table_name = ?)")).WillReturnRows(sqlmock.NewRows([]string{"event_id"}))
	s2 := historyBootServer(t, db2)
	s2.denyTables = []query.SchemaTable{{Schema: "app", Table: "users"}}
	s2.profileActive = true
	rec = histDo(t, s2, "GET", "/api/events?schema=app&table=users", histTestToken, "", "")
	if strings.Contains(rec.Body.String(), "secret@x") || strings.Contains(rec.Body.String(), `"id":42`) {
		t.Errorf("denied table: GET /api/events = %d %s, want no row", rec.Code, rec.Body)
	}
	if err := mock2.ExpectationsWereMet(); err != nil {
		t.Errorf("denied table: the history token's query does not exclude app.users: %v", err)
	}
}
