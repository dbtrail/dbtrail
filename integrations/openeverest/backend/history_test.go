package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const instanceQuery = "namespace=ns&instance=db"

// historyGet asks the plugin for a page of history as the tab does, with the
// user's OpenEverest token, and any extra headers a client might add.
func (h *harness) historyGet(t *testing.T, query, token string, headers map[string]string) (int, historyEventsResponse, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/history/events?"+query, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var resp historyEventsResponse
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, resp, rec.Body.String()
}

func (h *harness) undo(t *testing.T, query, token, body string, headers map[string]string) (int, undoResponse, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/history/undo?"+query, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var resp undoResponse
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, resp, rec.Body.String()
}

func errorOf(t *testing.T, body string) string {
	t.Helper()
	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &e); err != nil || e.Error == "" {
		t.Fatalf("no error in %s", body)
	}
	return e.Error
}

// noHistoryAsked fails t when DBTrail was asked for history.
func (h *harness) noHistoryAsked(t *testing.T) {
	t.Helper()
	if calls := h.dt.history.seen(); len(calls) > 0 {
		t.Errorf("DBTrail was asked for history: %+v", calls)
	}
}

// twoServers adds a server that records another database, with rows of its
// own: an answer carrying them is another database's history.
func twoServers(h *harness) {
	h.dt.servers = append(h.dt.servers, dbtrailServer{ID: "id2", Name: "billing", HasSource: true, SourceHost: "billing-haproxy.ns.svc"})
	h.dt.history.events["id1"] = []map[string]any{{
		"event_id": 1, "event_timestamp": "2026-12-19 10:00:00", "anchor": "2026-12-19T10:00:00Z|1",
		"schema_name": "shop", "table_name": "orders", "event_type": "UPDATE", "pk_values": "1",
		"changed_columns": []string{"status"}, "row_before": map[string]any{"id": 1, "status": "new"}, "row_after": map[string]any{"id": 1, "status": "paid"},
		"gtid": "uuid:1", "binlog_file": "binlog.000001",
	}}
	h.dt.history.events["id2"] = []map[string]any{{"event_id": 2, "schema_name": "billing_secret", "table_name": "cards", "event_type": "INSERT", "anchor": "2026-12-19T10:00:00Z|2"}}
}

// The server is the one the plugin matched, whatever the client sends.
func TestHistoryEventsPinsServer(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	twoServers(h)
	code, resp, body := h.historyGet(t, instanceQuery+"&server=id2&X-Bintrail-Server=id2&server_id=id2", "tok",
		map[string]string{"X-Bintrail-Server": "id2"})
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	calls := h.dt.history.seen()
	if len(calls) != 1 || calls[0].path != "/api/events" || calls[0].server != "id1" {
		t.Fatalf("DBTrail was asked: %+v", calls)
	}
	if strings.Contains(body, "billing_secret") || strings.Contains(body, "default_server") {
		t.Fatalf("another server's rows: %s", body)
	}
	if resp.ServerID != "id1" {
		t.Errorf("server id %q", resp.ServerID)
	}
	if resp.Server != "shop" || resp.Family != familyMySQL || len(resp.Events) != 1 || resp.Events[0].TableName != "orders" {
		t.Fatalf("answer: %+v", resp)
	}
	if strings.Contains(body, "binlog") || strings.Contains(body, "gtid") {
		t.Errorf("fields the tab does not show are passed on: %s", body)
	}
	if len(resp.Warnings) != 1 || resp.Warnings[0] != "a warning from DBTrail" {
		t.Errorf("warnings: %v", resp.Warnings)
	}
}

// Only the filters the tab may set reach DBTrail, checked and rewritten.
func TestHistoryEventsFixedFilters(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	q := instanceQuery + "&schema=shop&table=orders&event_type=delete" +
		"&since=" + url.QueryEscape("2026-12-19T05:00:00-05:00") + "&until=" + url.QueryEscape("2026-12-19T11:30:00Z") +
		"&before=" + url.QueryEscape("2026-12-19T11:00:00.123456Z|42") + "&limit=10" +
		"&scope=live&limit_per_pk=1&pk=7&gtid=x&order=ASC&changed_column=status&event=" + url.QueryEscape("2026-12-19T11:00:00Z|1")
	if code, _, body := h.historyGet(t, q, "tok", nil); code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	calls := h.dt.history.seen()
	if len(calls) != 1 {
		t.Fatalf("calls: %+v", calls)
	}
	want := url.Values{
		"schema": {"shop"}, "table": {"orders"}, "event_type": {"DELETE"},
		"since": {"2026-12-19 10:00:00"}, "until": {"2026-12-19 11:30:00"},
		"before": {"2026-12-19T11:00:00.123456Z|42"}, "limit": {"10"}, "order": {"DESC"},
	}
	if got := calls[0].query.Encode(); got != want.Encode() {
		t.Errorf("query sent:\n got %s\nwant %s", got, want.Encode())
	}
}

func TestHistoryEventsDefaults(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	code, resp, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	if got := h.dt.history.seen()[0].query.Encode(); got != "limit=50&order=DESC" {
		t.Errorf("query sent: %s", got)
	}
	// No changes is an empty list, never null.
	if resp.Events == nil || len(resp.Events) != 0 || !strings.Contains(body, `"events":[]`) {
		t.Errorf("empty page: %s", body)
	}
}

func TestHistoryEventsBadFilters(t *testing.T) {
	for _, c := range []struct{ query, want string }{
		{"event_type=TRUNCATE", "event_type must be"},
		{"event_type=SNAPSHOT", "event_type must be"},
		{"since=yesterday", "since must be a time"},
		{"since=" + url.QueryEscape("2026-12-19 10:00:00"), "since must be a time"},
		{"until=2026-12-19", "until must be a time"},
		{"since=" + url.QueryEscape("2026-12-19T12:00:00Z") + "&until=" + url.QueryEscape("2026-12-19T11:00:00Z"), "since is after until"},
		{"limit=0", "limit must be"},
		{"limit=201", "limit must be"},
		{"limit=abc", "limit must be"},
		{"limit=-5", "limit must be"},
		{"before=garbage", "before is not"},
		{"before=" + url.QueryEscape("2026-12-19T11:00:00Z|x"), "before is not"},
		{"schema=" + url.QueryEscape("shop\nDROP"), "schema has a line break"},
		{"table=" + url.QueryEscape("t\x00"), "table has a line break"},
		{"schema=" + strings.Repeat("s", 257), "schema is longer"},
		{"schema=%ff", "schema is not valid UTF-8"},
	} {
		t.Run(c.query, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			code, _, body := h.historyGet(t, instanceQuery+"&"+c.query, "tok", nil)
			if code != http.StatusBadRequest || !strings.Contains(errorOf(t, body), c.want) {
				t.Fatalf("code %d: %s", code, body)
			}
			h.noHistoryAsked(t)
		})
	}
}

// Names are passed on as given: spaces and case are DBTrail's to compare.
func TestHistoryEventsNamesAsGiven(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	if code, _, body := h.historyGet(t, instanceQuery+"&schema="+url.QueryEscape(" Shop ")+"&table=Order%20Items&event_type=%20update%20", "tok", nil); code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	q := h.dt.history.seen()[0].query
	if q.Get("schema") != " Shop " || q.Get("table") != "Order Items" || q.Get("event_type") != "UPDATE" {
		t.Errorf("query sent: %v", q)
	}
}

// The user's own OpenEverest access decides, before DBTrail is asked.
func TestHistoryEventsAccess(t *testing.T) {
	for _, c := range []struct {
		name  string
		token string
		set   func(h *harness)
		code  int
		want  string
	}{
		{"no token", "", nil, http.StatusUnauthorized, "missing auth token"},
		{"a token OpenEverest refuses", "stolen", nil, http.StatusUnauthorized, "did not accept your session"},
		{"instance forbidden", "tok", func(h *harness) { h.ev.instStatus = http.StatusForbidden }, http.StatusForbidden, "does not let you read the instance"},
		{"instance unknown", "tok", func(h *harness) { h.ev.instStatus = http.StatusNotFound }, http.StatusNotFound, "found no instance"},
		{"connection forbidden", "tok", func(h *harness) { h.ev.connStatus = http.StatusForbidden }, http.StatusForbidden, "you may not read this database's connection details"},
		{"connection unknown", "tok", func(h *harness) { h.ev.connStatus = http.StatusNotFound }, http.StatusNotFound, "found no connection details"},
		{"no address", "tok", func(h *harness) { h.ev.conn = map[string]string{"port": "3306"} }, http.StatusNotFound, "publishes no address"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			twoServers(h)
			if c.set != nil {
				c.set(h)
			}
			code, _, body := h.historyGet(t, instanceQuery, c.token, map[string]string{"X-Bintrail-Server": "id1"})
			if code != c.code || !strings.Contains(errorOf(t, body), c.want) {
				t.Fatalf("code %d: %s", code, body)
			}
			h.noHistoryAsked(t)
			body = h.undoBody(t, c.token, `{"events":[{"anchor":"2026-12-19T10:00:00Z|1","schema":"shop","table":"orders"}]}`, c.code)
			if !strings.Contains(errorOf(t, body), c.want) {
				t.Fatalf("undo: %s", body)
			}
			h.noHistoryAsked(t)
		})
	}
}

func (h *harness) undoBody(t *testing.T, token, body string, wantCode int) string {
	t.Helper()
	code, _, out := h.undo(t, instanceQuery, token, body, nil)
	if code != wantCode {
		t.Fatalf("undo code %d, want %d: %s", code, wantCode, out)
	}
	return out
}

// A database DBTrail does not record, or cannot be told apart, gets no
// other database's history: a refusal, and DBTrail is not asked.
func TestHistoryEventsNoSingleMatch(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(h *harness)
		code int
		want string
	}{
		{"no server records it", func(h *harness) {
			h.dt.servers = []dbtrailServer{{ID: "id2", Name: "billing", HasSource: true, SourceHost: "billing-haproxy.ns.svc"}}
		}, http.StatusNotFound, "no DBTrail server records this database"},
		{"no servers at all", func(h *harness) { h.dt.servers = nil }, http.StatusNotFound, "no DBTrail server records this database"},
		{"two servers record it", func(h *harness) {
			h.dt.servers = append(h.dt.servers, dbtrailServer{ID: "id3", Name: "shop-again", HasSource: true, SourceHost: "db-haproxy.ns.svc.cluster.local"})
		}, http.StatusConflict, "more than one DBTrail server may record this database (shop, shop-again)"},
		{"a guess", func(h *harness) {
			h.srv.namespace = ""
			h.dt.servers = []dbtrailServer{{ID: "id1", Name: "shop", HasSource: true, SourceHost: "db-haproxy"}}
		}, http.StatusConflict, "names no namespace"},
		{"a server without an id", func(h *harness) {
			h.dt.servers = []dbtrailServer{{ID: "", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc"}}
		}, http.StatusBadGateway, "without an id"},
		{"another family", func(h *harness) { h.srv.family = familyPostgres }, http.StatusNotFound, "a different kind of database"},
		{"another cluster", func(h *harness) { h.srv.k8sCluster = "east" }, http.StatusNotFound, "runs in the OpenEverest cluster main and DBTrail in east"},
		{"a provider DBTrail does not record", func(h *harness) { h.ev.provider = "mongodb" }, http.StatusNotFound, "does not record this kind of database"},
		{"no provider", func(h *harness) { h.ev.provider = "" }, http.StatusNotFound, "does not record this kind of database"},
		{"the server list fails", func(h *harness) { h.dt.token = "rotated" }, http.StatusBadGateway, "refused the plugin's monitoring token"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			h.dt.history.events["id2"] = []map[string]any{{"schema_name": "billing_secret"}}
			h.dt.history.events["id3"] = []map[string]any{{"schema_name": "billing_secret"}}
			c.set(h)
			code, _, body := h.historyGet(t, instanceQuery, "tok", map[string]string{"X-Bintrail-Server": "id2"})
			if code != c.code || !strings.Contains(errorOf(t, body), c.want) {
				t.Fatalf("code %d: %s", code, body)
			}
			if strings.Contains(body, "billing_secret") || strings.Contains(body, "default_server") {
				t.Fatalf("another database's rows: %s", body)
			}
			h.noHistoryAsked(t)
			// The undo route refuses the same way, even with the id of
			// another server in its body.
			for _, server := range []string{"id1", "id2", ""} {
				code, _, body = h.undo(t, instanceQuery, "tok", undoJSONFrom(server, undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders", PKValues: "1"}),
					map[string]string{"X-Bintrail-Server": "id2"})
				if code != c.code || !strings.Contains(errorOf(t, body), c.want) {
					t.Fatalf("undo with %q: code %d: %s", server, code, body)
				}
			}
			h.noHistoryAsked(t)
		})
	}
}

func TestHistoryNotSetUp(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.history = nil
	code, _, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusServiceUnavailable || !strings.Contains(errorOf(t, body), "not set up") {
		t.Fatalf("code %d: %s", code, body)
	}
	body = h.undoBody(t, "tok", `{"events":[{"anchor":"2026-12-19T10:00:00Z|1","schema":"shop","table":"orders"}]}`, http.StatusServiceUnavailable)
	if !strings.Contains(errorOf(t, body), "not set up") {
		t.Fatalf("undo: %s", body)
	}
	h.noHistoryAsked(t)
	_, st, _ := h.status(t, instanceQuery, "tok")
	if st.History.Configured || st.History.Problem != "" {
		t.Errorf("status: %+v", st.History)
	}
	h.srv.historyProblem = "the history token in the plugin's Secret (dbtrail.historyTokenSecret) is empty"
	_, st, _ = h.status(t, instanceQuery, "tok")
	if st.History.Configured || st.History.Problem != h.srv.historyProblem {
		t.Errorf("status with a problem: %+v", st.History)
	}
	h.srv.history, h.srv.historyProblem = newHistoryClient("http://127.0.0.1:1", "x"), ""
	_, st, _ = h.status(t, instanceQuery, "tok")
	if !st.History.Configured {
		t.Errorf("status with a token: %+v", st.History)
	}
}

// DBTrail's refusals and failures are named as DBTrail's, never as the
// user's session, and never carry the token.
func TestHistoryDBTrailFailures(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(h *harness, base string)
		code int
		want []string
	}{
		{"history token refused", func(h *harness, _ string) { h.dt.historyToken = "another" }, http.StatusBadGateway,
			[]string{"refused the plugin's history token (HTTP 401)", "0.172.0 and earlier", "{.data.history-token}"}},
		{"DBTrail has no history token", func(h *harness, _ string) { h.dt.historyToken = "" }, http.StatusBadGateway,
			[]string{"refused the plugin's history token (HTTP 401)"}},
		{"forbidden", func(h *harness, _ string) {
			h.dt.history.status, h.dt.history.msg = http.StatusForbidden, "forbidden: the history token only calls ..."
		}, http.StatusBadGateway,
			[]string{"refused GET /api/events with the plugin's history token (HTTP 403): forbidden: the history token only calls"}},
		{"bad request", func(h *harness, _ string) {
			h.dt.history.status, h.dt.history.msg = http.StatusBadRequest, "choose at least a schema"
		}, http.StatusBadRequest,
			[]string{"DBTrail did not accept the request: choose at least a schema"}},
		{"the server is gone", func(h *harness, _ string) { delete(h.dt.history.events, "id1") }, http.StatusBadGateway,
			[]string{"answered 404 to GET /api/events: unknown server"}},
		{"DBTrail fails", func(h *harness, _ string) {
			h.dt.history.status, h.dt.history.msg = http.StatusInternalServerError, "index down"
		}, http.StatusBadGateway,
			[]string{"answered 500 to GET /api/events: index down"}},
		{"not its API", func(h *harness, _ string) { h.dt.history.eventsRaw = `{"servers":[]}` }, http.StatusBadGateway,
			[]string{"is not its API to GET /api/events"}},
		{"not JSON", func(h *harness, _ string) { h.dt.history.eventsRaw = `<html>login</html>` }, http.StatusBadGateway,
			[]string{"is not its API to GET /api/events"}},
		{"DBTrail down", func(h *harness, _ string) {
			h.srv.history.base = "http://127.0.0.1:1"
		}, http.StatusBadGateway, []string{"does not answer at http://127.0.0.1:1"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			logs := captureLog(t)
			h := newHarness(t, "percona-xtradb-cluster")
			c.set(h, "")
			code, _, body := h.historyGet(t, instanceQuery, "tok", nil)
			if code != c.code {
				t.Fatalf("code %d: %s", code, body)
			}
			msg := errorOf(t, body)
			for _, w := range c.want {
				if !strings.Contains(msg, w) {
					t.Errorf("%q not in %q", w, msg)
				}
			}
			for _, secret := range []string{"hist-tok-5678", "mon-tok-1234", "secret-pw"} {
				if strings.Contains(body, secret) || strings.Contains(logs.String(), secret) {
					t.Errorf("%s in the answer or the log", secret)
				}
			}
		})
	}
}

// A redirect is answered, not followed: the history token goes to
// dbtrail.url only.
func TestHistoryRedirectNotFollowed(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("followed a redirect with %q", r.Header.Get("Authorization"))
	}))
	defer other.Close()
	h := newHarness(t, "percona-xtradb-cluster")
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/api/events", http.StatusFound)
	}))
	defer redirect.Close()
	h.srv.history.base = redirect.URL
	code, _, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusBadGateway || !strings.Contains(errorOf(t, body), "with a redirect (HTTP 302)") {
		t.Fatalf("code %d: %s", code, body)
	}
}

func TestHistoryAnswerTooLarge(t *testing.T) {
	old := historyMaxAnswer
	historyMaxAnswer = 1 << 20
	t.Cleanup(func() { historyMaxAnswer = old })
	h := newHarness(t, "percona-xtradb-cluster")
	big := strings.Repeat("x", 2<<20)
	h.dt.history.events["id1"] = []map[string]any{{"event_id": 1, "anchor": "2026-12-19T10:00:00Z|1", "row_after": map[string]any{"blob": big}}}
	code, _, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusBadGateway || !strings.Contains(errorOf(t, body), "larger than the 1 MiB the plugin passes on") {
		t.Fatalf("code %d: %.300s", code, body)
	}
	// Under the limit, a large value goes through whole.
	historyMaxAnswer = 4 << 20
	code, resp, _ := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusOK || len(resp.Events[0].RowAfter) != 1 || resp.Events[0].RowAfter[0].Value != `"`+big+`"` {
		t.Fatalf("code %d", code)
	}
}

// Row values are passed on as DBTrail wrote them: a large integer keeps its
// last digit.
func TestHistoryEventsKeepNumbers(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.history.eventsRaw = `{"events":[{"event_id":18446744073709551615,"anchor":"2026-12-19T10:00:00Z|18446744073709551615",` +
		`"schema_name":"shop","table_name":"t","event_type":"UPDATE","row_before":{"id":1152921504606846977,"price":0.1},` +
		`"row_after":{"id":1152921504606846977,"price":12345678901234567890.5}}],"has_more":true,"next_before":"2026-12-19T10:00:00Z|5"}`
	code, resp, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	// Each value is a string the browser does not parse as a number.
	ev := resp.Events[0]
	if fmt.Sprint(ev.RowBefore) != "[{id 1152921504606846977} {price 0.1}]" ||
		fmt.Sprint(ev.RowAfter) != "[{id 1152921504606846977} {price 12345678901234567890.5}]" ||
		ev.Anchor != "2026-12-19T10:00:00Z|18446744073709551615" {
		t.Errorf("event: %+v", ev)
	}
	if !strings.Contains(body, `{"name":"id","value":"1152921504606846977"}`) || strings.Contains(body, "event_id") {
		t.Errorf("answer: %s", body)
	}
	if !resp.HasMore || resp.NextBefore != "2026-12-19T10:00:00Z|5" {
		t.Errorf("paging: %+v", resp)
	}
}

func TestHistoryEventsPostgres(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.dt.servers = []dbtrailServer{{ID: "pg1", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: "shop"}}
	h.dt.history.events["pg1"] = []map[string]any{{
		"event_id": 3, "anchor": "2026-12-19T10:00:00Z|3", "schema_name": "public", "table_name": "orders", "event_type": "UPDATE",
		"row_before": map[string]any{"id": 1}, "row_after": map[string]any{"id": 1, "status": "paid"},
		"before_image": "key_only", "unchanged_columns": []string{"note"},
	}}
	code, resp, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	if calls := h.dt.history.seen(); calls[0].server != "pg1" {
		t.Fatalf("asked for %q", calls[0].server)
	}
	if resp.Family != familyPostgres || resp.Events[0].BeforeImage != "key_only" || resp.Events[0].UnchangedColumns[0] != "note" {
		t.Fatalf("answer: %s", body)
	}
	// The database's other servers are no match for the history view
	// either: a server of another database on the same host is refused.
	h.dt.servers[0].SourceDatabase = "billing"
	code, _, body = h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusNotFound || strings.Contains(strings.ToLower(body), "mysql") {
		t.Fatalf("code %d: %s", code, body)
	}
}

// undoJSON is the tab's undo body for a list read from the harness's
// server, id1.
func undoJSON(events ...undoEvent) string { return undoJSONFrom("id1", events...) }

func undoJSONFrom(server string, events ...undoEvent) string {
	b, _ := json.Marshal(map[string]any{"server_id": server, "events": events})
	return string(b)
}

// The undo script: changes to different rows newest first, each change once, always for the matched
// server, whatever the client sends; and it is only text.
func TestHistoryUndo(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	twoServers(h)
	body := `{"server_id":"id1","server":"id2","X-Bintrail-Server":"id2","events":[` +
		`{"anchor":"2026-12-19T10:00:00.5Z|7","schema":"shop","table":"orders","pk_values":"7","server":"id2"},` +
		`{"anchor":"2026-12-19T11:00:00Z|3","schema":"shop","table":"items","pk_values":"7"},` +
		`{"anchor":"2026-12-19T10:00:00.5Z|8","schema":"shop","table":"orders","pk_values":"8"},` +
		`{"anchor":"2026-12-19T11:00:00Z|3","schema":"shop","table":"items","pk_values":"7"}]}`
	code, resp, out := h.undo(t, instanceQuery+"&server=id2", "tok", body, map[string]string{"X-Bintrail-Server": "id2"})
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, out)
	}
	calls := h.dt.history.seen()
	var order []string
	for _, c := range calls {
		if c.method != http.MethodPost || c.path != "/api/recover" || c.server != "id1" || len(c.query) != 0 {
			t.Errorf("call: %+v", c)
		}
		if len(c.body) != 3 || c.body["schema"] != "shop" {
			t.Errorf("body sent: %v", c.body)
		}
		order = append(order, c.body["event"].(string))
	}
	want := []string{"2026-12-19T11:00:00Z|3", "2026-12-19T10:00:00.5Z|8", "2026-12-19T10:00:00.5Z|7"}
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Errorf("order: %v, want %v", order, want)
	}
	if resp.Changes != 3 || resp.StatementCount != 3 || len(resp.Warnings) != 3 ||
		resp.Warnings[0] != "shop.items at 2026-12-19T11:00:00Z|3: check it" {
		t.Errorf("answer: %+v", resp)
	}
	if !strings.HasPrefix(resp.SQL, "-- SQL that undoes 3 selected change(s) of shop, generated by DBTrail. Nothing was run.\n") ||
		strings.Count(resp.SQL, "on server id1") != 3 || strings.Contains(resp.SQL, "id2") {
		t.Errorf("sql:\n%s", resp.SQL)
	}
	if strings.Index(resp.SQL, "|3") > strings.Index(resp.SQL, "|8") || strings.Index(resp.SQL, "|8") > strings.Index(resp.SQL, "|7") {
		t.Errorf("not newest first:\n%s", resp.SQL)
	}
	t.Logf("undo script:\n%s", resp.SQL)
}

func TestHistoryUndoBadRequests(t *testing.T) {
	ok := undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders"}
	many := make([]undoEvent, historyMaxUndo+1)
	for i := range many {
		many[i] = undoEvent{Anchor: fmt.Sprintf("2026-12-19T10:00:00Z|%d", i+1), Schema: "shop", Table: "orders", PKValues: fmt.Sprint(i + 1)}
	}
	for _, c := range []struct{ name, body, want string }{
		{"empty body", ``, "not a list of changes"},
		{"not JSON", `select`, "not a list of changes"},
		{"no changes", `{"events":[]}`, "select at least one change"},
		{"too many", undoJSON(many...), "at most 20 changes"},
		{"bad anchor", undoJSON(undoEvent{Anchor: "1", Schema: "shop", Table: "orders"}), "not named the way DBTrail names it"},
		{"anchor without id", undoJSON(undoEvent{Anchor: "2026-12-19T10:00:00Z|", Schema: "shop", Table: "orders"}), "not named the way"},
		{"no schema", undoJSON(undoEvent{Anchor: ok.Anchor, Table: "orders"}), "no schema or table"},
		{"no table", undoJSON(undoEvent{Anchor: ok.Anchor, Schema: "shop"}), "no schema or table"},
		{"line break in a table", undoJSON(undoEvent{Anchor: ok.Anchor, Schema: "shop", Table: "orders\n; DROP"}), "table has a line break"},
		{"too large", `{"events":[{"anchor":"` + strings.Repeat("x", historyMaxRequest) + `"}]}`, "not a list of changes"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			out := h.undoBody(t, "tok", c.body, http.StatusBadRequest)
			if !strings.Contains(errorOf(t, out), c.want) {
				t.Fatalf("%s", out)
			}
			h.noHistoryAsked(t)
		})
	}
	// Exactly the limit is fine.
	h := newHarness(t, "percona-xtradb-cluster")
	h.undoBody(t, "tok", undoJSON(many[:historyMaxUndo]...), http.StatusOK)
}

// One change failing fails the whole undo: no script that undoes only some.
func TestHistoryUndoAllOrNothing(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.history.recoverFail = "2026-12-19T10:00:00Z|1"
	out := h.undoBody(t, "tok", undoJSON(
		undoEvent{Anchor: "2026-12-19T11:00:00Z|2", Schema: "shop", Table: "orders", PKValues: "2"},
		undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders", PKValues: "1"},
	), http.StatusBadGateway)
	if !strings.Contains(errorOf(t, out), "answered 500 to POST /api/recover: the index is down") || strings.Contains(out, "BEGIN") {
		t.Fatalf("%s", out)
	}
}

// The plugin sends the history token on its two routes only, and never
// without a server.
func TestHistoryClientRoutes(t *testing.T) {
	var asked []string
	var mu sync.Mutex
	ds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked = append(asked, r.Method+" "+r.URL.Path)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"events":[]}`))
	}))
	defer ds.Close()
	c := newHistoryClient(ds.URL, "hist")
	var out map[string]any
	for _, r := range []struct{ method, path string }{
		{http.MethodGet, "/api/sql"},
		{http.MethodPost, "/api/sql"},
		{http.MethodPost, "/api/recover-cascade"},
		{http.MethodPost, "/api/events"},
		{http.MethodGet, "/api/recover"},
		{http.MethodGet, "/api/servers"},
		{http.MethodGet, "/api/events/"},
		{http.MethodGet, "/api/events/../sql"},
	} {
		if err := c.do(context.Background(), r.method, r.path, "id1", nil, nil, &out); err == nil {
			t.Errorf("%s %s was sent", r.method, r.path)
		}
	}
	if err := c.do(context.Background(), http.MethodGet, "/api/events", "", nil, nil, &out); err == nil || !strings.Contains(err.Error(), "has no id") {
		t.Errorf("no server: %v", err)
	}
	if len(asked) != 0 {
		t.Fatalf("DBTrail was asked: %v", asked)
	}
	if err := c.do(context.Background(), http.MethodGet, "/api/events", "id1", nil, nil, &out); err != nil {
		t.Fatalf("events: %v", err)
	}
}

func TestHistoryTokenValue(t *testing.T) {
	for _, c := range []struct {
		value   string
		present bool
		token   string
		problem string
	}{
		{"", false, "", ""},
		{"", true, "", "is empty"},
		{" \n", true, "", "is empty"},
		{" hist-tok\n", true, "hist-tok", ""},
		{"hist tok", true, "", "has a space"},
		{"hist\ttok", true, "", "has a space"},
		{"hist\u00e9", true, "", "printable ASCII"},
		{"mon-tok\n", true, "", "same as the monitoring token"},
	} {
		token, problem := historyToken(c.value, c.present, "mon-tok")
		if token != c.token || (c.problem == "") != (problem == "") || !strings.Contains(problem, c.problem) {
			t.Errorf("historyToken(%q, %v) = %q, %q", c.value, c.present, token, problem)
		}
		if token == "" && strings.Contains(problem, strings.TrimSpace(c.value)) && strings.TrimSpace(c.value) != "" {
			t.Errorf("the problem repeats the value: %s", problem)
		}
	}
}

func TestConfigHistoryToken(t *testing.T) {
	t.Setenv("DBTRAIL_URL", "http://dbtrail.dbtrail.svc:8090")
	t.Setenv("DBTRAIL_TOKEN", "mon")
	t.Setenv("DBTRAIL_FAMILY", "mysql")
	s, err := config()
	if err != nil || s.history != nil || s.historyProblem != "" {
		t.Fatalf("no history token: %v %+v", err, s)
	}
	t.Setenv("DBTRAIL_HISTORY_TOKEN", "hist\n")
	s, err = config()
	if err != nil || s.history == nil || s.history.token != "hist" || s.history.base != "http://dbtrail.dbtrail.svc:8090" ||
		s.history.namespace != "dbtrail" || s.history.release != "dbtrail" {
		t.Fatalf("history token: %v %+v", err, s.history)
	}
	t.Setenv("DBTRAIL_HISTORY_TOKEN", "mon")
	s, err = config()
	if err != nil || s.history != nil || !strings.Contains(s.historyProblem, "same as the monitoring token") {
		t.Fatalf("the monitoring token: %v %q", err, s.historyProblem)
	}
	t.Setenv("DBTRAIL_HISTORY_TOKEN", "")
	s, err = config()
	if err != nil || s.history != nil || !strings.Contains(s.historyProblem, "is empty") {
		t.Fatalf("empty: %v %q", err, s.historyProblem)
	}
	t.Setenv("DBTRAIL_URL", "")
	t.Setenv("DBTRAIL_HISTORY_TOKEN", "hist")
	s, err = config()
	if err != nil || s.history != nil || !strings.Contains(s.historyProblem, "DBTRAIL_URL is not") {
		t.Fatalf("no URL: %v %q", err, s.historyProblem)
	}
}

func TestSQLComment(t *testing.T) {
	if got := sqlComment("a\nb\rc\u2028d"); got != "a b c\u2028d" {
		t.Errorf("%q", got)
	}
}

// Many tabs at once: no shared state between answers.
func TestHistoryConcurrent(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	twoServers(h)
	var wg sync.WaitGroup
	errs := make(chan string, 40)
	for i := range 20 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			code, resp, body := h.historyGet(t, instanceQuery, "tok", nil)
			if code != http.StatusOK || len(resp.Events) != 1 {
				errs <- fmt.Sprintf("events %d: %s", code, body)
			}
		}()
		go func() {
			defer wg.Done()
			code, _, body := h.undo(t, instanceQuery, "tok", undoJSON(undoEvent{Anchor: fmt.Sprintf("2026-12-19T10:00:00Z|%d", i+1), Schema: "shop", Table: "orders"}), nil)
			if code != http.StatusOK {
				errs <- fmt.Sprintf("undo %d: %s", code, body)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	for _, c := range h.dt.history.seen() {
		if c.server != "id1" {
			t.Errorf("asked for %q", c.server)
		}
	}
}

func TestRowColumns(t *testing.T) {
	for _, c := range []struct {
		raw  string
		want string
		ok   bool
	}{
		{``, "[]", true},
		{`null`, "[]", true},
		{` null `, "[]", true},
		{`{}`, "[]", true},
		{`{"b":"x","a":null,"c":{"k":[1,2]},"d":"line\nbreak"}`, `[{a null} {b "x"} {c {"k":[1,2]}} {d "line\nbreak"}]`, true},
		{`[1,2]`, "[]", false},
		{`"text"`, "[]", false},
	} {
		got, ok := rowColumns(json.RawMessage(c.raw))
		if ok != c.ok || (ok && fmt.Sprint(got) != c.want && !(len(got) == 0 && c.want == "[]")) {
			t.Errorf("rowColumns(%s) = %v, %v", c.raw, got, ok)
		}
	}
	// A row image that is not an object is not DBTrail's answer.
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.history.eventsRaw = `{"events":[{"anchor":"2026-12-19T10:00:00Z|1","row_after":[1,2]}]}`
	code, _, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusBadGateway || !strings.Contains(errorOf(t, body), "not its API") {
		t.Fatalf("code %d: %s", code, body)
	}
}

// A change DBTrail no longer finds fails the whole undo; a cascade is said.
func TestHistoryUndoNotFoundAndCascade(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.history.recoverEmpty = "2026-12-19T10:00:00Z|1"
	out := h.undoBody(t, "tok", undoJSON(
		undoEvent{Anchor: "2026-12-19T11:00:00Z|2", Schema: "shop", Table: "orders", PKValues: "2"},
		undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders", PKValues: "1"},
	), http.StatusConflict)
	if msg := errorOf(t, out); !strings.Contains(msg, "DBTrail did not find the selected change on shop.orders at 2026-12-19T10:00:00Z|1") || strings.Contains(out, "BEGIN") {
		t.Fatalf("%s", out)
	}
	h.dt.history.recoverEmpty = ""
	h.dt.history.recoverCascade = "2026-12-19T10:00:00Z|1"
	code, resp, body := h.undo(t, instanceQuery, "tok", undoJSON(undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders"}), nil)
	if code != http.StatusOK || len(resp.Notes) != 1 ||
		!strings.Contains(resp.Notes[0], "shop.orders at 2026-12-19T10:00:00Z|1: the database also changed related rows by itself") ||
		!strings.Contains(resp.Notes[0], "2 related row(s), 1 foreign key value(s) set to NULL and 0 rewritten") {
		t.Fatalf("code %d: %s", code, body)
	}
	t.Logf("cascade note: %s", resp.Notes[0])
}

// The backend's refusals are screen text: printed whole, to be read.
func TestHistoryScreenTexts(t *testing.T) {
	show := func(name string, set func(h *harness), undo bool) {
		h := newHarness(t, "percona-xtradb-cluster")
		set(h)
		var code int
		var body string
		if undo {
			code, _, body = h.undo(t, instanceQuery, "tok", undoJSON(undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders"}), nil)
		} else {
			code, _, body = h.historyGet(t, instanceQuery, "tok", nil)
		}
		t.Logf("%s (HTTP %d): %s", name, code, errorOf(t, body))
	}
	show("no match", func(h *harness) { h.dt.servers = nil }, false)
	show("ambiguous", func(h *harness) {
		h.dt.servers = append(h.dt.servers, dbtrailServer{ID: "id3", Name: "shop-again", HasSource: true, SourceHost: "db-haproxy.ns.svc"})
	}, false)
	show("a guess", func(h *harness) {
		h.srv.namespace = ""
		h.dt.servers = []dbtrailServer{{ID: "id1", Name: "shop", HasSource: true, SourceHost: "db-haproxy"}}
	}, false)
	show("connection forbidden", func(h *harness) { h.ev.connStatus = http.StatusForbidden }, false)
	show("other cluster", func(h *harness) { h.srv.k8sCluster = "east" }, false)
	show("DBTrail 401", func(h *harness) { h.dt.historyToken = "another" }, false)
	show("DBTrail 403", func(h *harness) {
		h.dt.history.status, h.dt.history.msg = http.StatusForbidden, "forbidden: the history token only calls ..."
	}, false)
	show("not set up", func(h *harness) { h.srv.history = nil }, false)
	show("undo not found", func(h *harness) { h.dt.history.recoverEmpty = "2026-12-19T10:00:00Z|1" }, true)
}

// Two selected changes to one row are refused: the plugin cannot tell the
// order the database applied them in. Other rows go through.
func TestHistoryUndoOneChangePerRow(t *testing.T) {
	ev := func(anchor, schema, table, pk string) undoEvent {
		return undoEvent{Anchor: anchor, Schema: schema, Table: table, PKValues: pk}
	}
	for _, c := range []struct {
		name   string
		events []undoEvent
		code   int
		want   string
	}{
		{"one row twice", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7"),
			ev("2026-12-19T10:00:00Z|2", "shop", "orders", "7"),
		}, http.StatusBadRequest, errSameRow},
		{"one row twice, among others", []undoEvent{
			ev("2026-12-19T09:00:00Z|5", "shop", "items", "7"),
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7|a"),
			ev("2026-12-19T11:00:00Z|9", "shop", "orders", "7|a"),
		}, http.StatusBadRequest, errSameRow},
		{"no row key, same table", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "log", ""),
			ev("2026-12-19T10:00:01Z|2", "shop", "log", ""),
		}, http.StatusBadRequest, "A selected change to shop.log carries no row key"},
		{"no row key, then a keyed change of that table", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "log", ""),
			ev("2026-12-19T10:00:01Z|2", "shop", "log", "5"),
		}, http.StatusBadRequest, "A selected change to shop.log carries no row key"},
		{"a keyed change, then one without a key", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "log", "5"),
			ev("2026-12-19T10:00:01Z|2", "shop", "log", ""),
		}, http.StatusBadRequest, "A selected change to shop.log carries no row key"},
		{"the same change twice", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7"),
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7"),
		}, http.StatusOK, ""},
		{"same key, other table", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7"),
			ev("2026-12-19T10:00:00Z|2", "shop", "items", "7"),
		}, http.StatusOK, ""},
		{"same key, other schema", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7"),
			ev("2026-12-19T10:00:00Z|2", "shop2", "orders", "7"),
		}, http.StatusOK, ""},
		{"keys of two columns", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "orders", "7|a"),
			ev("2026-12-19T10:00:00Z|2", "shop", "orders", "7|b"),
		}, http.StatusOK, ""},
		{"no row key, one change each", []undoEvent{
			ev("2026-12-19T10:00:00Z|1", "shop", "log", ""),
			ev("2026-12-19T10:00:00Z|2", "shop", "log2", ""),
		}, http.StatusOK, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			code, resp, body := h.undo(t, instanceQuery, "tok", undoJSON(c.events...), nil)
			if code != c.code {
				t.Fatalf("code %d: %s", code, body)
			}
			if c.code != http.StatusOK {
				if msg := errorOf(t, body); !strings.Contains(msg, c.want) {
					t.Fatalf("%s", msg)
				}
				h.noHistoryAsked(t)
				t.Logf("refusal: %s", errorOf(t, body))
				return
			}
			if want := len(slices.CompactFunc(slices.Clone(c.events), func(a, b undoEvent) bool { return a.Anchor == b.Anchor })); resp.Changes != want {
				t.Errorf("changes %d, want %d", resp.Changes, want)
			}
		})
	}
}

// An undo for a list read from another DBTrail server than the one that
// records the database now is refused; the plugin asks nothing of either.
func TestHistoryUndoServerChanged(t *testing.T) {
	one := undoEvent{Anchor: "2026-12-19T10:00:00Z|1", Schema: "shop", Table: "orders", PKValues: "1"}
	for _, c := range []struct {
		name   string
		server string
		set    func(h *harness)
	}{
		{"another server's id", "id2", nil},
		{"no id", "", nil},
		{"an id with a space", "id1 ", nil},
		{"the server was replaced", "id1", func(h *harness) {
			h.dt.servers = []dbtrailServer{{ID: "id9", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc"}}
			h.dt.history.events["id9"] = []map[string]any{}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			twoServers(h)
			if c.set != nil {
				c.set(h)
			}
			code, _, body := h.undo(t, instanceQuery, "tok", undoJSONFrom(c.server, one), nil)
			if code != http.StatusConflict || errorOf(t, body) != "the DBTrail server for this database changed; reload the list" {
				t.Fatalf("code %d: %s", code, body)
			}
			h.noHistoryAsked(t)
		})
	}
	// The id the list carries is the one the undo goes to.
	h := newHarness(t, "percona-xtradb-cluster")
	twoServers(h)
	_, page, _ := h.historyGet(t, instanceQuery, "tok", nil)
	code, _, body := h.undo(t, instanceQuery, "tok", undoJSONFrom(page.ServerID, one), nil)
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
}

// A change DBTrail finds and writes no statement for fails the whole undo,
// with DBTrail's reason.
func TestHistoryUndoNoStatement(t *testing.T) {
	const skipped = "2026-12-19T10:00:00Z|1"
	for _, c := range []struct {
		name, raw string
		want      string
	}{
		{"system-versioned", `{"sql":"BEGIN;\n\n-- [1] reverse UPDATE on shop.orders pk=1 at 2026-12-19 10:00:00\n` +
			`-- skipped, system-versioned table: a history version, not the current row\nCOMMIT;\n","statement_count":0,"row_count":1}`,
			"DBTrail cannot undo the selected change on shop.orders at 2026-12-19T10:00:00Z|1: skipped, system-versioned table: a history version, not the current row. No undo SQL"},
		{"reason in the warnings", `{"sql":"BEGIN;\nCOMMIT;\n","statement_count":0,"row_count":1,"warnings":["nothing to reverse."]}`,
			"10:00:00Z|1: nothing to reverse. No undo SQL"},
		{"no reason", `{"sql":"","statement_count":0,"row_count":1}`,
			"DBTrail wrote no statement for it and gave no reason. No undo SQL"},
		{"no statement count", `{"sql":"BEGIN;\nCOMMIT;\n","row_count":1}`, "DBTrail wrote no statement for it"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			h.dt.history.recoverRaw = map[string]string{skipped: c.raw}
			out := h.undoBody(t, "tok", undoJSON(
				undoEvent{Anchor: "2026-12-19T11:00:00Z|2", Schema: "shop", Table: "orders", PKValues: "2"},
				undoEvent{Anchor: skipped, Schema: "shop", Table: "orders", PKValues: "1"},
			), http.StatusConflict)
			msg := errorOf(t, out)
			if !strings.Contains(msg, c.want) || strings.Contains(out, "BEGIN") {
				t.Fatalf("%s", msg)
			}
			t.Logf("refusal: %s", msg)
		})
	}
}

// A 200 from DBTrail without the script or its row count is not its answer.
func TestHistoryUndoNotAPI(t *testing.T) {
	const ev = "2026-12-19T10:00:00Z|1"
	for _, raw := range []string{
		`{}`,
		`{"statement_count":1,"row_count":1}`,
		`{"sql":"BEGIN;\nCOMMIT;\n","statement_count":1}`,
		`{"sql":null,"row_count":1}`,
		`{"servers":[]}`,
	} {
		h := newHarness(t, "percona-xtradb-cluster")
		h.dt.history.recoverRaw = map[string]string{ev: raw}
		out := h.undoBody(t, "tok", undoJSON(undoEvent{Anchor: ev, Schema: "shop", Table: "orders", PKValues: "1"}), http.StatusBadGateway)
		if !strings.Contains(errorOf(t, out), "is not its API to POST /api/recover") {
			t.Errorf("%s: %s", raw, out)
		}
	}
}

// More changes with no cursor to ask for them is not DBTrail's answer: the
// list would end there with no sign of the rest.
func TestHistoryEventsMoreWithoutCursor(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.history.eventsRaw = `{"events":[],"has_more":true}`
	code, _, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusBadGateway || !strings.Contains(errorOf(t, body), "is not its API to GET /api/events") {
		t.Fatalf("code %d: %s", code, body)
	}
	h.dt.history.eventsRaw = `{"events":[],"has_more":true,"next_before":"2026-12-19T10:00:00Z|1"}`
	code, resp, body := h.historyGet(t, instanceQuery, "tok", nil)
	if code != http.StatusOK || !resp.HasMore || resp.NextBefore != "2026-12-19T10:00:00Z|1" {
		t.Fatalf("code %d: %s", code, body)
	}
	h.dt.history.eventsRaw = `{"events":[],"has_more":false}`
	if code, resp, body = h.historyGet(t, instanceQuery, "tok", nil); code != http.StatusOK || resp.HasMore {
		t.Fatalf("code %d: %s", code, body)
	}
}

// DBTrail answering after the plugin's deadline is a 504 that says so.
func TestHistoryTimeout(t *testing.T) {
	// The handler holds the answer until the test ends: a POST whose body
	// it does not read never sees the client leave.
	release := make(chan struct{})
	ds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer ds.Close()
	defer close(release)
	c := newHistoryClient(ds.URL, "hist")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var out map[string]any
	err := c.do(ctx, http.MethodPost, "/api/recover", "id1", nil, map[string]string{"event": "x"}, &out)
	var se *statusError
	if !errors.As(err, &se) || se.status != http.StatusGatewayTimeout || !strings.Contains(se.message, "waiting for DBTrail's web interface") {
		t.Fatalf("%v", err)
	}
}
