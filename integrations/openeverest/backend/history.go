package main

// The history view: one database's recent changes, and the SQL that undoes
// the ones the user selects, read from DBTrail with its history token.
//
// The history token reads the row history of every server DBTrail records,
// and DBTrail answers for whichever server the X-Bintrail-Server header
// names (its default server when there is none). So the plugin, not the
// browser, decides that header: it reads the instance and its connection
// details with the user's OpenEverest token, matches them to exactly one
// saved server the way the status card does (matchInstance), and sends that
// server's id on every request. Nothing the browser sends is passed on as
// is: the filters are read from a fixed list and checked, and the request
// to DBTrail is built from scratch.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	// historyDefaultLimit and historyMaxLimit bound one page of changes.
	historyDefaultLimit = 50
	historyMaxLimit     = 200
	// historyMaxUndo is the most changes one undo script covers.
	historyMaxUndo = 20
	// historyMaxRequest bounds the body of an undo request from the tab.
	historyMaxRequest = 64 << 10
	// historyMaxName bounds a schema or table name in a filter.
	historyMaxName = 256
)

// historyMaxAnswer is the largest answer from DBTrail the plugin passes on:
// rows with large values make large pages. A var for tests.
var historyMaxAnswer = 32 << 20

// historyView is the history view's setting, in the status answer.
type historyView struct {
	// Configured: the plugin has a history token.
	Configured bool `json:"configured"`
	// Problem says why a history token that was given is not used.
	Problem string `json:"problem,omitempty"`
}

func (s *server) historyState() historyView {
	return historyView{Configured: s.history != nil, Problem: s.historyProblem}
}

// historyNotSetUp is the answer of the history routes without a token.
const historyNotSetUp = "the history view is not set up: the plugin has no DBTrail history token (dbtrail.historyTokenSecret)"

// historyToken checks the history token the plugin was given. present is
// whether DBTRAIL_HISTORY_TOKEN is set at all. It returns the token, or ""
// and, when one was given and cannot be used, why. A history token that
// cannot be used turns the history view off; the status card keeps working.
func historyToken(value string, present bool, monitoring string) (token, problem string) {
	if !present {
		return "", ""
	}
	t := strings.TrimSpace(value)
	if t == "" {
		return "", "the history token in the plugin's Secret (dbtrail.historyTokenSecret) is empty"
	}
	for _, r := range t {
		if r <= ' ' || r >= utf8.RuneSelf || r == 0x7f {
			return "", "the history token has a space, a line break or a character other than printable ASCII inside it; " +
				"DBTrail's history token is one word of letters and digits"
		}
	}
	if t == monitoring {
		return "", "the history token is the same as the monitoring token: DBTrail would take it as the monitoring token, " +
			"which may not read history. Copy the key history-token of DBTrail's Secret, not monitoring-token"
	}
	return t, ""
}

// historyRoutes is everything the plugin sends with the history token. The
// token itself may call a few more (DBTrail's list in
// internal/console/history_token.go); the plugin needs these two only.
var historyRoutes = []struct{ method, path string }{
	{http.MethodGet, "/api/events"},
	{http.MethodPost, "/api/recover"},
}

func historyRouteAllowed(method, path string) bool {
	for _, r := range historyRoutes {
		if r.method == method && r.path == path {
			return true
		}
	}
	return false
}

// historyClient calls DBTrail's web interface with the history token, on
// historyRoutes only, and always for one server. Its fields are set once by
// config and only read afterwards, so it needs no lock.
type historyClient struct {
	base  string
	token string
	// namespace and release name DBTrail's installation, for the command
	// that reads its history token in the 401 message ("" when unknown).
	namespace, release string
	http               *http.Client
}

func newHistoryClient(base, token string) *historyClient {
	return &historyClient{
		base:  strings.TrimRight(base, "/"),
		token: token,
		// No timeout of its own: each call carries the answer's deadline,
		// since a read that reaches DBTrail's archives takes longer than
		// the monitoring token's 5 seconds.
		http: &http.Client{
			// A redirect is answered, not followed: the token goes only to
			// dbtrail.url.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func badGateway(format string, a ...any) error {
	return &statusError{status: http.StatusBadGateway, message: fmt.Sprintf(format, a...)}
}

// tokenRefused is the 401 message. A wrong token and a DBTrail without the
// history token answer the same 401, so it names both.
func (c *historyClient) tokenRefused() error {
	ns, rel := c.namespace, c.release
	if ns == "" {
		ns = "<namespace>"
	}
	if rel == "" {
		rel = "<release>"
	}
	return badGateway("DBTrail's web interface refused the plugin's history token (HTTP 401). Either the token in the plugin's Secret "+
		"(dbtrail.historyTokenSecret) is not DBTrail's history token, or this DBTrail has none: 0.172.0 and earlier do not, so upgrade DBTrail and its chart. "+
		"Read DBTrail's history token with: kubectl -n %s get secret %s -o jsonpath='{.data.history-token}' | base64 -d "+
		"(the Secret is named after DBTrail's release unless its chart sets existingSecret). "+
		"If it prints nothing, DBTrail's Secret has no history-token; if it prints a value, DBTrail's log says why its history token is off. "+
		"Put the value in the plugin's Secret and restart the plugin.",
		shellWord(ns), shellWord(rel))
}

// do sends one request for the server serverID and decodes a 200 into out.
// It refuses a route outside historyRoutes and an empty serverID: without
// the header DBTrail answers for its default server, which may be another
// database's. Every error is a *statusError worded for the tab.
func (c *historyClient) do(ctx context.Context, method, path, serverID string, query url.Values, body, out any) error {
	if !historyRouteAllowed(method, path) {
		log.Printf("history: refused to send %s %s to DBTrail", method, path)
		return &statusError{status: http.StatusInternalServerError, message: "the plugin does not send " + method + " " + path + " to DBTrail"}
	}
	if serverID == "" {
		return badGateway("the DBTrail server that records this database has no id, so the plugin did not ask DBTrail for its history " +
			"(without one, DBTrail answers for its default server)")
	}
	target := c.base + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return &statusError{status: http.StatusInternalServerError, message: "the plugin could not write its request to DBTrail"}
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, rd)
	if err != nil {
		return &statusError{status: http.StatusInternalServerError, message: "the plugin could not make its request to DBTrail"}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Bintrail-Server", serverID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	what := method + " " + path
	resp, err := c.http.Do(req)
	if err != nil {
		// The error is the transport's: it names the URL, never a header,
		// so the token does not reach the log.
		log.Printf("dbtrail %s: %v", what, err)
		switch {
		case ctx.Err() != nil:
			return &statusError{status: http.StatusGatewayTimeout, message: errPluginTimeout.Error() + ", waiting for DBTrail's web interface"}
		case certFailure(err):
			return badGateway("DBTrail's web interface at %s presents a certificate the plugin does not trust, so the plugin did not send it the token", c.base)
		}
		return badGateway("DBTrail's web interface does not answer at %s", c.base)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		data, err := io.ReadAll(io.LimitReader(resp.Body, int64(historyMaxAnswer)+1))
		if err != nil {
			log.Printf("dbtrail %s: reading the answer: %v", what, err)
			if ctx.Err() != nil {
				return &statusError{status: http.StatusGatewayTimeout, message: errPluginTimeout.Error() + ", reading DBTrail's answer"}
			}
			return badGateway("DBTrail's answer to %s was cut off", what)
		}
		if len(data) > historyMaxAnswer {
			return badGateway("DBTrail's answer is larger than the %d MiB the plugin passes on: ask for fewer changes, or narrow the time range or the table", historyMaxAnswer>>20)
		}
		if err := json.Unmarshal(data, out); err != nil {
			log.Printf("dbtrail %s: the answer does not decode: %v", what, err)
			return c.notAPI(what)
		}
		return nil
	case resp.StatusCode == http.StatusUnauthorized:
		return c.tokenRefused()
	case resp.StatusCode == http.StatusForbidden:
		text := fmt.Sprintf("DBTrail's web interface refused %s with the plugin's history token (HTTP 403)", what)
		if msg := consoleMessage(resp.Body); msg != "" {
			text += ": " + msg
		}
		return badGateway("%s", text)
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return badGateway("DBTrail's web interface at %s answered %s with a redirect (HTTP %d). The plugin does not follow redirects, "+
			"so its token goes only to dbtrail.url: set dbtrail.url to DBTrail's web interface itself", c.base, what, resp.StatusCode)
	case resp.StatusCode == http.StatusBadRequest:
		text := "DBTrail did not accept the request"
		if msg := consoleMessage(resp.Body); msg != "" {
			text += ": " + msg
		}
		return &statusError{status: http.StatusBadRequest, message: text}
	}
	text := fmt.Sprintf("DBTrail's web interface answered %d to %s", resp.StatusCode, what)
	if msg := consoleMessage(resp.Body); msg != "" {
		text += ": " + msg
	}
	return badGateway("%s", text)
}

func (c *historyClient) notAPI(what string) error {
	return badGateway("DBTrail's web interface at %s answered something that is not its API to %s: check that dbtrail.url names DBTrail's web interface", c.base, what)
}

// historyServer is the one DBTrail server that records the instance a
// history request names, found with the user's OpenEverest access.
type historyServer struct {
	id, name, family string
}

// resolveHistoryServer reads the instance and its connection details with
// the user's own token, exactly as the status card does, and returns the
// single saved server that records it. It refuses, without asking DBTrail
// for any history, when the user may not read them, when no server or more
// than one may record the database, and when the match is only a guess.
func (s *server) resolveHistoryServer(ctx context.Context, r *http.Request) (historyServer, error) {
	var hs historyServer
	token, err := userToken(r)
	if err != nil {
		return hs, err
	}
	ref, err := parseInstanceRef(r)
	if err != nil {
		return hs, err
	}
	in, err := s.everest.getInstance(ctx, token, ref)
	if err != nil {
		log.Printf("history: instance %s/%s/%s: %v", ref.k8sCluster, ref.namespace, ref.name, err)
		return hs, err
	}
	provider := strings.TrimSpace(in.Spec.ProviderRef.Name)
	family := providerFamily(provider)
	notFound := func(m string) error { return &statusError{status: http.StatusNotFound, message: m} }
	switch {
	case family == "":
		return hs, notFound("DBTrail does not record this kind of database, so it has no history of it")
	case s.dbtrail == nil:
		return hs, &statusError{status: http.StatusServiceUnavailable, message: "no DBTrail is set for this plugin (dbtrail.url)"}
	case s.family != "" && s.family != family:
		return hs, notFound("this DBTrail installation records a different kind of database, so it has no history of this one")
	case ref.k8sCluster != s.k8sCluster:
		return hs, notFound(fmt.Sprintf("this database runs in the OpenEverest cluster %s and DBTrail in %s, so DBTrail has no history of it", ref.k8sCluster, s.k8sCluster))
	}
	conn, err := s.everest.getConnection(ctx, token, ref)
	switch {
	case isStatus(err, http.StatusForbidden):
		return hs, &statusError{status: http.StatusForbidden, message: "you may not read this database's connection details in OpenEverest, " +
			"so its history is not shown: the history view needs them to tell which DBTrail server records it"}
	case err != nil:
		log.Printf("history: connection details of %s/%s/%s: %v", ref.k8sCluster, ref.namespace, ref.name, err)
		return hs, err
	case conn.Host == "":
		return hs, notFound("the database publishes no address, so it cannot be matched to a DBTrail server")
	}
	servers, err := s.dbtrail.servers(ctx)
	if err != nil {
		log.Printf("history: dbtrail servers: %v", err)
		return hs, badGateway("%s", err.Error())
	}
	primary, _ := pgPrimaryHost(provider, in, ref)
	m := s.matchInstance(servers, ref, family, conn, primary)
	switch {
	case len(m.found) == 0:
		return hs, notFound("no DBTrail server records this database, so DBTrail has no history of it. The Status tab says how to add it")
	case len(m.found) > 1:
		names := make([]string, 0, len(m.found))
		for _, f := range m.found {
			names = append(names, f.Name)
		}
		return hs, &statusError{status: http.StatusConflict, message: fmt.Sprintf("more than one DBTrail server may record this database (%s), "+
			"so the history view shows none of them: it cannot tell which one is this database", strings.Join(names, ", "))}
	case m.unsure:
		return hs, &statusError{status: http.StatusConflict, message: fmt.Sprintf("the DBTrail server %s may record this database, but it was saved with a host name "+
			"that names no namespace and the plugin does not know DBTrail's (dbtrail.namespace), so the history view does not show it", m.found[0].Name)}
	case m.found[0].ID == "":
		return hs, badGateway("DBTrail listed the server that records this database without an id, so the plugin did not ask DBTrail for its history")
	}
	return historyServer{id: m.found[0].ID, name: m.found[0].Name, family: family}, nil
}

// historyName checks a schema or table name from a filter. It is passed on
// as given, spaces included: DBTrail compares it.
func historyName(field, v string) error {
	bad := func(m string) error { return &statusError{status: http.StatusBadRequest, message: field + " " + m} }
	switch {
	case len(v) > historyMaxName:
		return bad(fmt.Sprintf("is longer than %d bytes", historyMaxName))
	case !utf8.ValidString(v):
		return bad("is not valid UTF-8")
	case strings.IndexFunc(v, unicode.IsControl) >= 0:
		return bad("has a line break or another control character in it")
	}
	return nil
}

// historyTime reads a filter time, which the tab sends in RFC 3339 with its
// zone, and writes it in UTC the way DBTrail reads a time without one.
func historyTime(field, v string) (string, *time.Time, error) {
	if v == "" {
		return "", nil, nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return "", nil, &statusError{status: http.StatusBadRequest, message: field + " must be a time like 2026-12-19T10:00:00Z"}
	}
	t = t.UTC()
	return t.Format("2006-01-02 15:04:05"), &t, nil
}

// historyAnchor reads an event's anchor, `<RFC3339Nano>|<event id>`, DBTrail's
// name for one event.
func historyAnchor(v string) (time.Time, uint64, bool) {
	ts, id, ok := strings.Cut(v, "|")
	if !ok {
		return time.Time{}, 0, false
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return time.Time{}, 0, false
	}
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return time.Time{}, 0, false
	}
	return t, n, true
}

// historyEventsQuery is the query sent to DBTrail's GET /api/events, built
// from the filters the tab may set and nothing else: another parameter (a
// server, a scope, a cap per row) is not passed on.
func historyEventsQuery(in url.Values) (url.Values, error) {
	bad := func(m string) error { return &statusError{status: http.StatusBadRequest, message: m} }
	out := url.Values{}
	for _, f := range []string{"schema", "table"} {
		v := in.Get(f)
		if err := historyName(f, v); err != nil {
			return nil, err
		}
		if v != "" {
			out.Set(f, v)
		}
	}
	switch t := strings.ToUpper(strings.TrimSpace(in.Get("event_type"))); t {
	case "":
	case "INSERT", "UPDATE", "DELETE":
		out.Set("event_type", t)
	default:
		return nil, bad("event_type must be INSERT, UPDATE or DELETE")
	}
	since, sinceT, err := historyTime("since", in.Get("since"))
	if err != nil {
		return nil, err
	}
	until, untilT, err := historyTime("until", in.Get("until"))
	if err != nil {
		return nil, err
	}
	if sinceT != nil && untilT != nil && sinceT.After(*untilT) {
		return nil, bad("since is after until")
	}
	if since != "" {
		out.Set("since", since)
	}
	if until != "" {
		out.Set("until", until)
	}
	if b := in.Get("before"); b != "" {
		if _, _, ok := historyAnchor(b); !ok {
			return nil, bad("before is not a page cursor DBTrail gave")
		}
		out.Set("before", b)
	}
	limit := historyDefaultLimit
	if v := in.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > historyMaxLimit {
			return nil, bad(fmt.Sprintf("limit must be a whole number from 1 to %d", historyMaxLimit))
		}
		limit = n
	}
	out.Set("limit", strconv.Itoa(limit))
	// Newest first, so the page cursor is next_before.
	out.Set("order", "DESC")
	return out, nil
}

// dbtrailEvent is one change as DBTrail's GET /api/events writes it, with
// the row images kept as written.
type dbtrailEvent struct {
	EventTimestamp   string          `json:"event_timestamp"`
	Anchor           string          `json:"anchor"`
	SchemaName       string          `json:"schema_name"`
	TableName        string          `json:"table_name"`
	EventType        string          `json:"event_type"`
	PKValues         string          `json:"pk_values"`
	ChangedColumns   []string        `json:"changed_columns"`
	RowBefore        json.RawMessage `json:"row_before"`
	RowAfter         json.RawMessage `json:"row_after"`
	BeforeImage      string          `json:"before_image"`
	UnchangedColumns []string        `json:"unchanged_columns"`
}

// historyColumn is one column of a row image. Value is the column's JSON
// exactly as DBTrail wrote it: a browser reading a number larger than 2^53
// as a number would round it, and the tab would show another value.
type historyColumn struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// historyEvent is one change as the tab shows it. The event's id is in its
// anchor, a string, for the same reason as historyColumn.
type historyEvent struct {
	EventTimestamp string          `json:"event_timestamp"`
	Anchor         string          `json:"anchor"`
	SchemaName     string          `json:"schema_name"`
	TableName      string          `json:"table_name"`
	EventType      string          `json:"event_type"`
	PKValues       string          `json:"pk_values"`
	ChangedColumns []string        `json:"changed_columns"`
	RowBefore      []historyColumn `json:"row_before"`
	RowAfter       []historyColumn `json:"row_after"`
	// On PostgreSQL only: "key_only" when the earlier row holds only its
	// key, and the columns of the later row PostgreSQL did not resend.
	BeforeImage      string   `json:"before_image,omitempty"`
	UnchangedColumns []string `json:"unchanged_columns,omitempty"`
}

// rowColumns splits a row image into its columns, sorted by name. A missing
// or null image is nil (an INSERT has no earlier row, a DELETE no later one).
func rowColumns(raw json.RawMessage) ([]historyColumn, bool) {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return nil, true
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false
	}
	out := make([]historyColumn, 0, len(m))
	for k, v := range m {
		out = append(out, historyColumn{Name: k, Value: string(v)})
	}
	slices.SortFunc(out, func(a, b historyColumn) int { return strings.Compare(a.Name, b.Name) })
	return out, true
}

func toHistoryEvent(e dbtrailEvent) (historyEvent, bool) {
	before, ok1 := rowColumns(e.RowBefore)
	after, ok2 := rowColumns(e.RowAfter)
	return historyEvent{
		EventTimestamp: e.EventTimestamp, Anchor: e.Anchor, SchemaName: e.SchemaName, TableName: e.TableName,
		EventType: e.EventType, PKValues: e.PKValues, ChangedColumns: e.ChangedColumns,
		RowBefore: before, RowAfter: after, BeforeImage: e.BeforeImage, UnchangedColumns: e.UnchangedColumns,
	}, ok1 && ok2
}

// historyEventsResponse is the tab's page of changes.
type historyEventsResponse struct {
	Server string `json:"server"`
	// ServerID is the DBTrail server the list was read from. The tab sends
	// it back with an undo, which is refused if the plugin now matches
	// another server: the selected changes would be another database's.
	ServerID   string         `json:"server_id"`
	Family     string         `json:"family"`
	Events     []historyEvent `json:"events"`
	HasMore    bool           `json:"has_more"`
	NextBefore string         `json:"next_before,omitempty"`
	Warnings   []string       `json:"warnings,omitempty"`
	Notes      []string       `json:"notes,omitempty"`
}

// GET /api/history/events?k8sCluster=&namespace=&instance=&schema=&table=&event_type=&since=&until=&before=&limit=
//
// One page of the instance's changes, newest first.
func (s *server) handleHistoryEvents(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	if s.history == nil {
		writeError(w, &statusError{status: http.StatusServiceUnavailable, message: historyNotSetUp})
		return
	}
	q, err := historyEventsQuery(r.URL.Query())
	if err != nil {
		writeError(w, err)
		return
	}
	hs, err := s.resolveHistoryServer(ctx, r)
	if err != nil {
		writeError(w, err)
		return
	}
	var page struct {
		Events     *[]dbtrailEvent `json:"events"`
		HasMore    bool            `json:"has_more"`
		NextBefore string          `json:"next_before"`
		Warnings   []string        `json:"warnings"`
		Notes      []string        `json:"notes"`
	}
	if err := s.history.do(ctx, http.MethodGet, "/api/events", hs.id, q, nil, &page); err != nil {
		writeError(w, err)
		return
	}
	if page.Events == nil {
		// Not DBTrail's events list, and must not read as no changes.
		writeError(w, s.history.notAPI("GET /api/events"))
		return
	}
	if page.HasMore && page.NextBefore == "" {
		// More changes and no way to ask for them: the list would end
		// there with no sign of the rest.
		log.Printf("dbtrail GET /api/events: has_more without next_before")
		writeError(w, s.history.notAPI("GET /api/events"))
		return
	}
	events := make([]historyEvent, 0, len(*page.Events))
	for _, e := range *page.Events {
		ev, ok := toHistoryEvent(e)
		if !ok {
			log.Printf("dbtrail GET /api/events: a row image of %s is not a JSON object", e.Anchor)
			writeError(w, s.history.notAPI("GET /api/events"))
			return
		}
		events = append(events, ev)
	}
	writeJSON(w, http.StatusOK, historyEventsResponse{
		Server: hs.name, ServerID: hs.id, Family: hs.family, Events: events,
		HasMore: page.HasMore, NextBefore: page.NextBefore, Warnings: page.Warnings, Notes: page.Notes,
	})
}

// undoRequest is the tab's POST /api/history/undo body: the DBTrail server
// the list was read from, and the changes the user selected, each named by
// DBTrail's anchor with its schema, table and row key.
type undoRequest struct {
	ServerID string      `json:"server_id"`
	Events   []undoEvent `json:"events"`
}

type undoEvent struct {
	Anchor string `json:"anchor"`
	Schema string `json:"schema"`
	Table  string `json:"table"`
	// PKValues is the row's key as DBTrail lists it. It only tells two
	// selected changes to one row apart; it is not sent to DBTrail.
	PKValues string `json:"pk_values"`
}

// undoResponse is the undo script. Nothing in it was run.
type undoResponse struct {
	SQL            string   `json:"sql"`
	Changes        int      `json:"changes"`
	StatementCount int      `json:"statement_count"`
	Warnings       []string `json:"warnings,omitempty"`
	Notes          []string `json:"notes,omitempty"`
}

// errSameRow is the refusal of two selected changes to one row. Each change
// is undone by its own DBTrail call, and the plugin cannot tell their order:
// two changes to one row can share a timestamp, which is when a statement
// started, not the order the database applied them in. DBTrail orders the
// changes of one script by the binary log, so one Restore there undoes them
// in the right order.
const errSameRow = "Select one change per row. To undo several changes to one row in the right order, use Restore in the DBTrail console."

// parseUndo reads and checks the tab's undo request, and returns the server
// the tab read its list from and the changes, each once, one per row, newest
// first.
func parseUndo(w http.ResponseWriter, r *http.Request) ([]undoEvent, string, error) {
	bad := func(m string) error { return &statusError{status: http.StatusBadRequest, message: m} }
	var req undoRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, historyMaxRequest)).Decode(&req); err != nil {
		return nil, "", bad("the undo request is not a list of changes")
	}
	type keyed struct {
		e  undoEvent
		t  time.Time
		id uint64
	}
	var list []keyed
	// rows holds each selected row; tables, per table, whether a selected
	// change there has no row key (true) or only keyed ones (false).
	seen, rows, tables := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, e := range req.Events {
		t, id, ok := historyAnchor(e.Anchor)
		if !ok {
			return nil, "", bad("a selected change is not named the way DBTrail names it")
		}
		if e.Schema == "" || e.Table == "" {
			return nil, "", bad("a selected change has no schema or table")
		}
		if err := historyName("schema", e.Schema); err != nil {
			return nil, "", err
		}
		if err := historyName("table", e.Table); err != nil {
			return nil, "", err
		}
		if seen[e.Anchor] {
			// Selected twice, undone once.
			continue
		}
		seen[e.Anchor] = true
		table := e.Schema + "\x00" + e.Table
		row := table + "\x00" + e.PKValues
		keyless, tableSeen := tables[table]
		if tableSeen && (keyless || e.PKValues == "") {
			// A change without a row key (a table without a primary key)
			// may be to any row of its table, keyed or not.
			return nil, "", bad(fmt.Sprintf("A selected change to %s.%s carries no row key, so the plugin cannot tell which row it is to. "+
				"Select it without other changes to that table, or use Restore in the DBTrail console.", e.Schema, e.Table))
		}
		tables[table] = keyless || e.PKValues == ""
		if rows[row] {
			return nil, "", bad(errSameRow)
		}
		rows[row] = true
		list = append(list, keyed{e, t, id})
	}
	switch {
	case len(list) == 0:
		return nil, "", bad("select at least one change to undo")
	case len(list) > historyMaxUndo:
		return nil, "", bad(fmt.Sprintf("select at most %d changes to undo at once", historyMaxUndo))
	}
	// Each change is to another row (above), so their order matters only
	// through foreign keys and unique keys: newest first, by the time
	// DBTrail recorded.
	slices.SortFunc(list, func(a, b keyed) int {
		if c := b.t.Compare(a.t); c != 0 {
			return c
		}
		return cmp.Compare(b.id, a.id)
	})
	out := make([]undoEvent, len(list))
	for i, k := range list {
		out[i] = k.e
	}
	return out, req.ServerID, nil
}

// POST /api/history/undo?k8sCluster=&namespace=&instance=
//
// The SQL that undoes the selected changes, one DBTrail script per change,
// newest first. It is generated, never run: DBTrail's POST /api/recover only
// writes SQL, and the plugin has no way to run it.
func (s *server) handleHistoryUndo(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	if s.history == nil {
		writeError(w, &statusError{status: http.StatusServiceUnavailable, message: historyNotSetUp})
		return
	}
	events, listServer, err := parseUndo(w, r)
	if err != nil {
		writeError(w, err)
		return
	}
	hs, err := s.resolveHistoryServer(ctx, r)
	if err != nil {
		writeError(w, err)
		return
	}
	if listServer != hs.id {
		// The list was read from another DBTrail server than the one that
		// records this database now (a server added, removed or edited
		// since): its changes are not this database's. The undo is still
		// asked of hs.id only, never of the id the tab sent.
		writeError(w, &statusError{status: http.StatusConflict, message: "the DBTrail server for this database changed; reload the list"})
		return
	}
	var (
		resp undoResponse
		sql  strings.Builder
	)
	fmt.Fprintf(&sql, "-- SQL that undoes %d selected change(s) of %s, generated by DBTrail. Nothing was run.\n", len(events), sqlComment(hs.name))
	sql.WriteString("-- Newest change first; each change is its own transaction. Review it before you run it.\n")
	for _, e := range events {
		var out struct {
			SQL            *string  `json:"sql"`
			StatementCount int      `json:"statement_count"`
			RowCount       *int     `json:"row_count"`
			Warnings       []string `json:"warnings"`
			Notes          []string `json:"notes"`
			// Set when the change cascaded through foreign keys and the
			// script also repairs what the cascade changed.
			CascadeDetected bool `json:"cascade_detected"`
			VictimCount     int  `json:"victim_count"`
			SetNullCount    int  `json:"set_null_count"`
			KeyRestoreCount int  `json:"key_restore_count"`
		}
		body := map[string]string{"schema": e.Schema, "table": e.Table, "event": e.Anchor}
		if err := s.history.do(ctx, http.MethodPost, "/api/recover", hs.id, nil, body, &out); err != nil {
			// No partial script: one that undoes only some of the selected
			// changes must not look like the whole undo.
			writeError(w, err)
			return
		}
		if out.SQL == nil || out.RowCount == nil {
			writeError(w, s.history.notAPI("POST /api/recover"))
			return
		}
		label := e.Schema + "." + e.Table + " at " + e.Anchor
		if *out.RowCount == 0 {
			// DBTrail no longer finds the change: its script undoes nothing,
			// and a script for the rest must not read as the whole undo.
			writeError(w, &statusError{status: http.StatusConflict, message: fmt.Sprintf("DBTrail did not find the selected change on %s "+
				"(it may have left the index since the list was read), so no undo SQL was generated for the selection. "+
				"Show the list again and select the changes again", label)})
			return
		}
		if out.StatementCount == 0 {
			// DBTrail found the change and wrote no statement for it (a
			// MariaDB system-versioned table, for one): its script undoes
			// nothing, and a script for the rest must not read as the
			// whole undo.
			writeError(w, &statusError{status: http.StatusConflict, message: fmt.Sprintf("DBTrail cannot undo the selected change on %s: %s. "+
				"No undo SQL was generated for the selection; select the other changes without it", label, noStatementReason(*out.SQL, out.Warnings))})
			return
		}
		if out.CascadeDetected {
			resp.Notes = append(resp.Notes, fmt.Sprintf("%s: the database also changed related rows by itself, through foreign key rules (ON DELETE or ON UPDATE). "+
				"The script also puts back %d related row(s), %d foreign key value(s) set to NULL and %d rewritten foreign key value(s).",
				label, out.VictimCount, out.SetNullCount, out.KeyRestoreCount))
		}
		fmt.Fprintf(&sql, "\n-- Change on %s\n%s", sqlComment(label), *out.SQL)
		if !strings.HasSuffix(*out.SQL, "\n") {
			sql.WriteString("\n")
		}
		resp.StatementCount += out.StatementCount
		for _, m := range out.Warnings {
			resp.Warnings = append(resp.Warnings, label+": "+m)
		}
		for _, m := range out.Notes {
			resp.Notes = append(resp.Notes, label+": "+m)
		}
	}
	resp.SQL, resp.Changes = sql.String(), len(events)
	writeJSON(w, http.StatusOK, resp)
}

// noStatementReason is DBTrail's reason for writing no statement for a
// change: the script's "-- skipped" or "-- ERROR" lines, else its warnings.
func noStatementReason(sql string, warnings []string) string {
	var reasons []string
	for line := range strings.Lines(sql) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "-- skipped") || strings.HasPrefix(line, "-- ERROR") {
			reasons = append(reasons, strings.TrimSpace(strings.TrimPrefix(line, "--")))
		}
	}
	if len(reasons) == 0 {
		reasons = warnings
	}
	if len(reasons) == 0 {
		return "DBTrail wrote no statement for it and gave no reason"
	}
	return strings.TrimRight(strings.Join(reasons, "; "), ". ")
}

// sqlComment keeps a name on its comment line: a line break in it would end
// the comment and make the rest of the name SQL.
func sqlComment(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
}

// errHistoryOff is config's note when DBTRAIL_HISTORY_TOKEN is set without a
// DBTrail to use it with.
var errHistoryOff = errors.New("DBTRAIL_HISTORY_TOKEN is set and DBTRAIL_URL is not: the history view needs DBTrail's web interface")
