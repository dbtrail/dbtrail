package console

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// POST /api/sql (#1952, slice 2): run one read-only SQL statement on the
// selected server's Parquet copy, in a separate child process with caps
// (internal/sqlsandbox), over the same views the console generates for
// /api/views.sql. The route, its permission, its audit emission and its CSV
// form live here; the panel that calls it is a later slice.
//
// Three gates, in order, before anything runs:
//
//   - The route needs ext.PermSQLExecute (authz.go).
//   - A data-restricted session is refused even with the permission: the
//     profile withholds tables and redacts columns on the console's own
//     reads, and free SQL reads the raw files, which nothing here can filter
//     (condition 3 of #1952). Same rule as the views.sql download, audited
//     as profile.denied like it.
//   - The copy must be LOCAL: the worker admits only local directories and
//     never opens the network, so a copy that lives only on S3 is refused
//     with a message that says so.
//
// The views the worker installs are generated WITHOUT the live leg
// (buildViewsInput never sets LiveIndex unless asked): that leg ATTACHes the
// MySQL index, which the locked session refuses.
//
// Open-core note: the raw archive files carry connection_id, query_text and
// query_hash, which eventDTO omits on purpose. v1 exposes the views over the
// archive as-is: the archive tier is the operator's own files, the omission
// is about the free query_explorer surface, and the permission this route
// needs is its own. Projecting those columns away in the generated views
// would be a change to the views generator, not to this route.

// sqlRunner is what the handler needs from sqlsandbox.Runner; an interface
// so the handler's tests can run without a child process. The slot is taken
// FIRST (#2026): the views are built after it, so a statement refused as
// busy has read nothing from the index and nothing from the copy.
type sqlRunner interface {
	Reserve(ctx context.Context, user string) (sqlSlot, error)
}

// sqlSlot is one reserved worker slot: Run serves one job and releases it,
// Release gives an unused one back (a no-op after Run).
type sqlSlot interface {
	Run(ctx context.Context, job sqlsandbox.Job) (sqlsandbox.Result, error)
	Release()
}

// sandboxRunner adapts *sqlsandbox.Runner to sqlRunner (its Reserve returns
// the concrete *sqlsandbox.Slot).
type sandboxRunner struct{ r *sqlsandbox.Runner }

// SpoolRoom is sqlsandbox.Runner.SpoolRoom (SQLOnCopy.ResultFileRoom).
func (a sandboxRunner) SpoolRoom(max int64) bool { return a.r.SpoolRoom(max) }

func (a sandboxRunner) Reserve(ctx context.Context, user string) (sqlSlot, error) {
	slot, err := a.r.Reserve(ctx, user)
	if err != nil {
		return nil, err
	}
	return slot, nil
}

// sqlRequest is the POST body.
type sqlRequest struct {
	// SQL is the statement: exactly one SELECT-shaped statement.
	SQL string `json:"sql"`
	// MaxRows lowers the row cap for this query; 0 means the server's cap.
	// It cannot raise it.
	MaxRows int `json:"max_rows"`
}

// sqlResponse is the JSON form of the result.
type sqlResponse struct {
	Columns   []sqlsandbox.Column `json:"columns"`
	Rows      [][]any             `json:"rows"`
	Truncated bool                `json:"truncated"`
	// TruncatedCells counts cells cut at sqlsandbox.MaxCellBytes.
	TruncatedCells int   `json:"truncated_cells"`
	ElapsedMS      int64 `json:"elapsed_ms"`
	// CopyUpdatedAt is the newest snapshot the state views were pinned to
	// ("runs on the copy updated N min ago"); null when the copy has no
	// snapshot and only the change log is queryable.
	CopyUpdatedAt *time.Time `json:"copy_updated_at"`
	// PhasesMS is where the time went (#2026): slot_wait, view_build (the
	// daemon's discovery and script generation), views_for and tails (the
	// statement's callback inside the worker's run, #2504), the sandbox's
	// phases, and wall (the parent's whole statement, #2504). Milliseconds
	// with microsecond precision, so a sub-millisecond phase reads as the
	// small number it is, not as "not measured".
	PhasesMS map[string]float64 `json:"phases_ms"`
	// OlderCopy says why the answer comes from an earlier copy than the
	// newest (#2210); omitted when it does not. CopyUpdatedAt is then that
	// earlier copy's time.
	OlderCopy string `json:"older_copy,omitempty"`
	// OtherServers are the servers, other than the selected one, whose copy
	// the statement read (#3927), each with the snapshot it was read from:
	// the servers are copied separately, so the answer is not one instant.
	// Omitted when it read the selected server alone.
	OtherServers []sqlGuestRead `json:"other_servers,omitempty"`
}

// sqlParentPhases is the parent's side of a statement's phases: the clocks
// runSQLAt holds itself, beside the sandbox's (sqlsandbox.Phases, which the
// worker reports and whose Total is the worker's run, not the statement's).
type sqlParentPhases struct {
	// SlotWait is the wait for one of the runner's slots (#2112).
	SlotWait time.Duration
	// ViewBuild is the daemon's discovery of the copy and its checks, from
	// the slot to the job: it stops BEFORE the worker runs (#2026).
	ViewBuild time.Duration
	// ViewsFor is the whole ViewsFor callback (#2504): the tails step, the
	// chain check, the strict-star and time-zone checks and the views
	// script, run inside the worker's run (so inside Total and spawn) once
	// the worker has parsed the statement. Zero only when the worker never
	// asked, which is a failed run, and failed runs are not observed.
	ViewsFor time.Duration
	// Tails is the time inside statementTails (#2504): the read of the
	// tails the follower published, or a whole update of them when the
	// follower has none over the snapshot the statement reads. Part of
	// ViewsFor. TailsRan says the step ran at all: a statement that read no
	// tails (the SQL card, MCP, the fast mode without BINTRAIL_SQL_TAILS=on, a copy with no
	// index) has no tails phase, not a zero one, so the key is left out of
	// sqlPhases and the histogram's quantiles are not pulled to zero by
	// every console statement.
	Tails    time.Duration
	TailsRan bool
	// Wall is the statement as the parent saw it (#2504): from its
	// acceptance, before the slot was asked for, to the result being handed
	// back to the port or the HTTP handler. Wall - Total - SlotWait -
	// ViewBuild is what no phase accounts for. A statement answered from an
	// earlier copy (#2210) ran twice; Wall covers both runs and the search
	// in between, and the other clocks are the two runs' summed (add).
	Wall time.Duration
}

// add folds an earlier run's clocks into p (#2210): a statement answered
// from an earlier copy paid the first run's slot wait, discovery, callback
// and tails step too, and the first run, refused, observed nothing itself.
func (p *sqlParentPhases) add(first sqlParentPhases) {
	p.SlotWait += first.SlotWait
	p.ViewBuild += first.ViewBuild
	p.ViewsFor += first.ViewsFor
	p.Tails += first.Tails
	p.TailsRan = p.TailsRan || first.TailsRan
}

// sqlPhases names a statement's phases once, for the response, the log
// and the histogram, so the three cannot disagree on a key. Total stays the
// sandbox's (the worker's run); wall is the parent's. tails is present only
// when the step ran: "not measured" and "took nothing" must not read alike.
func sqlPhases(parent sqlParentPhases, p sqlsandbox.Phases) map[string]time.Duration {
	out := map[string]time.Duration{
		"slot_wait": parent.SlotWait, "view_build": parent.ViewBuild, "views_for": parent.ViewsFor,
		"spawn": p.Spawn, "open": p.Open, "lockdown": p.Lockdown,
		"views": p.Views, "query": p.Query, "decode": p.Decode, "total": p.Total, "wall": parent.Wall,
	}
	if parent.TailsRan {
		out["tails"] = parent.Tails
	}
	return out
}

// sqlPhasesMS renders the phases for the response and the log.
func sqlPhasesMS(parent sqlParentPhases, p sqlsandbox.Phases) map[string]float64 {
	out := map[string]float64{}
	for k, d := range sqlPhases(parent, p) {
		out[k] = float64(d.Microseconds()) / 1000
	}
	return out
}

// sqlRequestMaxBytes bounds the POST body: a statement is text a person
// typed, not a file.
const sqlRequestMaxBytes = 1 << 20

// resolveSQLLimits fills every zero field of cfg from the package defaults,
// so the handler can read a cap without knowing which side set it.
func resolveSQLLimits(cfg sqlsandbox.Limits) sqlsandbox.Limits {
	d := sqlsandbox.DefaultLimits()
	if cfg.Threads == 0 {
		cfg.Threads = d.Threads
	}
	if cfg.MemoryLimit == "" {
		cfg.MemoryLimit = d.MemoryLimit
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = d.Timeout
	}
	if cfg.MaxRows == 0 {
		cfg.MaxRows = d.MaxRows
	}
	if cfg.MaxResultBytes == 0 {
		cfg.MaxResultBytes = d.MaxResultBytes
	}
	return cfg
}

// wantsCSV reports whether the client asked for the CSV form, by query
// parameter or by Accept header.
func wantsCSV(r *http.Request) bool {
	if f := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))); f != "" {
		return f == "csv"
	}
	return strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/csv")
}

// sqlGate is the part of the route's gating both forms share (the statement
// POST and the metadata GET): the data-profile refusal, audited, and the
// archive switch. It writes the refusal and returns false.
func (s *Server) sqlGate(w http.ResponseWriter, r *http.Request, b *bundle) bool {
	if s.profileActiveFor(r) {
		recordProfileGateDeny(r, "sql")
		writeJSONError(w, http.StatusForbidden,
			"SQL on the copy is unavailable while a data profile is active: the profile withholds "+
				"tables and redacts columns on the console's own reads, and free SQL reads the raw "+
				"Parquet files, which it cannot filter")
		return false
	}
	if b.noArchive {
		writeJSONError(w, http.StatusConflict,
			"archive access is disabled for this server, so its copy cannot be read")
		return false
	}
	return true
}

// sqlAvailable is the `sql` capability: whether POST /api/sql can work for
// this session on this server. The session holds sql:execute, no data
// profile is active, archive access is on, and there is something LOCAL to
// query: a complete snapshot in a local snapshot directory, or failing that
// a change log that lives on local disk only.
//
// It runs on every page load, so it is cheap on purpose: a directory probe
// that stops at the first table file (no footer read, no S3 listing), and
// the archive lookup that reads archive_state without walking the archive
// tree. That makes it CONSERVATIVE in two corners, where the card stays
// hidden although the route would answer a statement over events:
//
//   - the snapshot root is s3:// and the change log is local (the route has
//     to list S3 before it can say anything, which a capability must not);
//   - there is no local snapshot, and the change log is registered in S3
//     as well as still present on local disk (telling "still present"
//     takes the tree walk this probe avoids).
//
// It is never optimistic: where it says true, GET /api/sql answers 200
// (TestCapabilities_sqlAgreesWithTheRoute).
func (s *Server) sqlAvailable(r *http.Request, b *bundle) bool {
	if !s.sqlAllowed(r, b) {
		return false
	}
	src := b.sqlCopySource()
	if strings.HasPrefix(src, "s3://") {
		return false
	}
	if src != "" && reconstruct.HasLocalSnapshot(src) {
		return true
	}
	// The portable lookup: no tree walk, no warning per call. A source it
	// names in S3 is not (known to be) local.
	sources, err := consoleArchiveSources(r.Context(), b.db, true)
	if err != nil || len(sources) == 0 {
		return false
	}
	return sqlArchivesLocal(sources)
}

// sqlAllowed is the half of sqlAvailable that is about the session and the
// server's settings, not about where the copy is: this process runs SQL,
// archive access is on, no data profile is active, and the session holds
// sql:execute. Where it is false, no copy arriving later changes the answer.
func (s *Server) sqlAllowed(r *http.Request, b *bundle) bool {
	return b != nil && !b.noArchive && s.sqlRunner != nil && !s.profileActiveFor(r) &&
		policyFrom(r.Context()).Allows(ext.PermSQLExecute)
}

// sqlArchivesLocal reports whether the change log can be read by the
// sandbox: there is at least one archive source and none of them is in S3.
func sqlArchivesLocal(sources []string) bool {
	if len(sources) == 0 {
		return false
	}
	for _, src := range sources {
		if strings.HasPrefix(src, "s3://") {
			return false
		}
	}
	return true
}

// sqlMentionsEvents reports whether the statement names the events view.
// The events view is the expensive half of the views to install: defining
// it opens Parquet footers across the archive (one per archived file where
// the column sets cannot be grouped), which on a real archive can cost
// more than the whole time budget, and it is why the first SQL page was
// removed. So the worker installs it only for a statement that names it.
// A word match, deliberately loose, because a false negative would be
// "events does not exist" for a statement that really reads it. A false
// positive (the word as an alias, inside a string, a column of that name)
// installs the view for nothing: on a local change log that reintroduces
// the footer cost and can spend the whole time budget; on a change log that
// lives in S3 it changes nothing, because the view is not installed there
// at all (sqlViewsFor).
//
// One exception to the loose match (#2013): since the table views are named
// after the source, a source table or schema called events is a name a person
// types every day (shop.events, events.orders), and installing the change log
// for each of those statements is the footer cost for nothing. So a match is
// skipped when it is clearly another name's part: followed by a dot (a schema
// called events), or preceded by one whose schema is not main (a table called
// events). main.events, memory.events and memory.main.events are still the
// view.
var sqlEventsWord = regexp.MustCompile(`(?i)\bevents\b`)

// sqlQualifierBefore matches a dotted name ending right before a match, and
// captures the part just before the last dot: `shop.`, `"shop" . `.
var sqlQualifierBefore = regexp.MustCompile(`(?i)("(?:[^"]|"")*"|[\w$]+)\s*\.\s*"?$`)

// sqlLexed blanks string literals and comments in ONE left-to-right pass, so
// whichever starts first wins: a quote inside a comment ("-- what's") does
// not open a string, and "--" inside an identifier ("a--b") or a string does
// not open a comment. Double-quoted identifiers are matched only so they are
// skipped whole, and are kept as they are: the check below reads "events" and
// "main"."events" through them. Comments go, so one ending in a dot cannot
// pass for a qualifier ("-- the log.\n events").
var sqlLexed = regexp.MustCompile(`'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n]*|(?s:/\*.*?\*/)`)

func sqlBlankLiteralsAndComments(statement string) string {
	return sqlLexed.ReplaceAllStringFunc(statement, func(tok string) string {
		switch {
		case strings.HasPrefix(tok, `"`):
			return tok
		case strings.HasPrefix(tok, "'"):
			return "''"
		default:
			return " "
		}
	})
}

func sqlMentionsEvents(statement string) bool {
	statement = sqlBlankLiteralsAndComments(statement)
	for _, m := range sqlEventsWord.FindAllStringIndex(statement, -1) {
		after := strings.TrimLeft(statement[m[1]:], `"`)
		if strings.HasPrefix(strings.TrimLeft(after, " \t\r\n"), ".") {
			continue // events.<table>: a schema called events
		}
		if q := sqlQualifierBefore.FindStringSubmatch(statement[:m[0]]); q != nil {
			// main.events, and memory.events: the SQL card's DuckDB opens
			// with no file, so its database is called memory.
			if part := strings.Trim(q[1], `"`); !strings.EqualFold(part, "main") && !strings.EqualFold(part, "memory") {
				continue // <schema>.events: a table called events
			}
		}
		return true
	}
	return false
}

// viewsLeftOutMessage answers a copy that has tables and defines no view
// because every one of them is in a schema DuckDB keeps for itself (#2013).
// Without it that copy was refused for a reason that is false: "only on
// S3", or "no snapshot was found". Empty when that is not what happened.
func viewsLeftOutMessage(in views.Input) string {
	if len(in.Baselines) == 0 || in.RendersAnyView() {
		return ""
	}
	notes := in.NamingNotes()
	if len(notes) == 0 {
		return ""
	}
	return "every table of the snapshot is in a schema DuckDB keeps for itself, so there is no view to query: " +
		strings.Join(notes, "; ")
}

// sqlInfoResponse is GET /api/sql: what the panel needs before the first
// query, read from the same resolver as /api/views.sql with no DuckDB and
// no worker. Views are the names a statement can use.
type sqlInfoResponse struct {
	Views []string `json:"views"`
	// Notes name the tables listed under another name or not at all, and
	// why (#2013): a table in a schema DuckDB keeps for itself has no view,
	// and without this the list would just be one table short. The same for
	// events when the change log is in S3 (#2028).
	Notes []string `json:"notes,omitempty"`
	// Unmerged is the tables with changes waiting to be merged, against
	// Limits.MaxUnmergedMB (#2210); omitted when none has any.
	Unmerged      []sqlUnmergedDTO `json:"unmerged,omitempty"`
	CopyUpdatedAt *time.Time       `json:"copy_updated_at"`
	Limits        sqlLimitsDTO     `json:"limits"`
}

// sqlLimitsDTO are the caps a query runs under, so the panel states the
// real ones instead of hardcoding them.
type sqlLimitsDTO struct {
	TimeoutSeconds int `json:"timeout_seconds"`
	MaxRows        int `json:"max_rows"`
	MaxCellBytes   int `json:"max_cell_bytes"`
	// Memory is the worker's memory as a person reads it ("2 GB"), and
	// MaxUnmergedMB the changes not yet merged into a statement's tables it
	// takes before refusing (#2210, sqlChainLimit).
	Memory        string `json:"memory"`
	MaxUnmergedMB int64  `json:"max_unmerged_mb"`
}

// handleSQLInfo is GET /api/sql. Same permission and the same gates as the
// POST; it lists the views the copy defines (events, when a LOCAL change
// log exists, and one state view per table of the newest snapshot), the
// snapshot they are pinned to, and the limits. Metadata only: names, a
// time, three numbers. Not audited as a data read.
func (s *Server) handleSQLInfo(w http.ResponseWriter, r *http.Request) {
	b := s.resolveOr(w, r)
	if b == nil {
		return
	}
	if !s.sqlGate(w, r, b) {
		return
	}
	in, err := s.buildViewsInput(r.Context(), b, viewsRequest{PinSnapshot: true, OmitEvents: true, LocalCopy: true, ApplyHidden: true})
	var hiddenErr *hiddenRulesError
	switch {
	case errors.Is(err, errNoViewSources):
		writeJSONError(w, http.StatusConflict, sqlNoCopyMessage)
		return
	case errors.As(err, &hiddenErr):
		writeJSONError(w, http.StatusConflict, hiddenErr.Error())
		return
	case err != nil:
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	if in.NeedsS3() {
		writeJSONError(w, http.StatusConflict, s.sqlNotLocalMessage(b))
		return
	}
	// The events view is offered only over a local change log: a statement
	// reading it where the change log is in S3 cannot be answered here.
	eventsLocal := sqlArchivesLocal(in.ArchiveSources)
	names := []string{}
	for _, n := range in.DefinedViews() {
		if n == "events" && !eventsLocal {
			continue
		}
		names = append(names, n)
	}
	if len(names) == 0 {
		if in.HiddenEveryTable {
			writeJSONError(w, http.StatusConflict, sqlAllHiddenMessage)
			return
		}
		if why := viewsLeftOutMessage(in); why != "" {
			writeJSONError(w, http.StatusConflict, why)
			return
		}
		writeJSONError(w, http.StatusConflict, s.sqlNotLocalMessage(b))
		return
	}
	notes := in.NamingNotes()
	switch {
	case len(in.ArchiveSources) > 0 && !eventsLocal:
		// There is a change log and it is not offered: say where it is.
		notes = append(notes, sqlEventsInS3Note)
	case in.ArchiveDiscoveryFailed:
		// Whether there is one could not be read: not "no change log".
		notes = append(notes, sqlEventsLookupFailedNote)
	}
	if note := sqlSinceInfoNote(in); note != "" {
		notes = append(notes, note)
	}
	memory, _ := s.sqlMemoryNow()
	// The list says what a statement would weigh, so its tables are marked
	// as a statement's are (buildViewsInput marks them for ForStatement
	// only): one read through its resolved pair is not listed. Nothing
	// below generates a view from this input.
	views.MarkResolvedTableDeltas(in.Baselines)
	resp := sqlInfoResponse{Views: names, Notes: notes, Unmerged: sqlUnmergedByView(in, sqlChainLimit(memory), sqlFileSize), Limits: sqlLimitsDTO{
		TimeoutSeconds: int(s.sqlLimits.Timeout / time.Second),
		MaxRows:        s.sqlLimits.MaxRows,
		MaxCellBytes:   sqlsandbox.MaxCellBytes,
		Memory:         sqlMemoryWords(memory),
		MaxUnmergedMB:  sqlChainLimit(memory) >> 20,
	}}
	if !in.BaselineSnapshot.IsZero() {
		at := in.BaselineSnapshot.UTC()
		resp.CopyUpdatedAt = &at
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSQL(w http.ResponseWriter, r *http.Request) {
	b := s.resolveOr(w, r)
	if b == nil {
		return
	}
	if !s.sqlGate(w, r, b) {
		return
	}
	if f := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))); f != "" && f != "csv" && f != "json" {
		writeJSONError(w, http.StatusBadRequest, "format="+f+" is not a form this route produces; use csv, or leave it out for JSON")
		return
	}
	var req sqlRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, sqlRequestMaxBytes)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "the request body must be JSON with a \"sql\" field: "+err.Error())
		return
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeJSONError(w, http.StatusBadRequest, "the \"sql\" field is empty")
		return
	}
	if req.MaxRows < 0 || req.MaxRows > s.sqlLimits.MaxRows {
		writeJSONError(w, http.StatusBadRequest,
			fmt.Sprintf("max_rows must be between 1 and %d (this server's cap), or left out", s.sqlLimits.MaxRows))
		return
	}

	// The other servers the statement may name with three parts (#3927).
	guests := s.sqlGuestCandidates(r.Context(), func(g *bundle) bool { return s.sqlAllowed(r, g) }, b, req.SQL)
	out, err := s.runSQL(withSQLGuests(r.Context(), guests), b, consoleActor(r), req.SQL, "", req.MaxRows, s.sqlCopySession(b))
	if err != nil {
		err = s.sqlUnknownServer(err, b)
		var refusal *sqlRefusal
		if errors.As(err, &refusal) {
			writeJSONError(w, refusal.Status, refusal.Message)
			return
		}
		s.writeSQLError(w, r, err)
		return
	}
	res, copyUpdatedAt := out.Result, out.CopyUpdatedAt
	var otherServers []sqlGuestRead
	if guests != nil {
		otherServers = guests.read
	}

	csv := wantsCSV(r)
	if csv {
		// A file carries no note above it: the copy's time and, for an
		// earlier copy (#2210), why, travel as headers the page reads.
		if copyUpdatedAt != nil {
			w.Header().Set("X-DBTrail-Copy-At", copyUpdatedAt.UTC().Format(time.RFC3339))
		}
		if out.OlderCopyNote != "" {
			w.Header().Set("X-DBTrail-Older-Copy", out.OlderCopyNote)
		}
		if len(otherServers) > 0 {
			w.Header().Set("X-DBTrail-Other-Servers", sqlGuestsHeader(otherServers))
		}
		writeSQLCSV(w, res)
	} else {
		writeJSON(w, http.StatusOK, sqlResponse{
			Columns: res.Columns, Rows: res.Rows, Truncated: res.Truncated,
			TruncatedCells: res.TruncatedCells, ElapsedMS: res.Elapsed.Milliseconds(),
			CopyUpdatedAt: copyUpdatedAt, PhasesMS: sqlPhasesMS(out.Phases, res.Phases),
			OlderCopy: out.OlderCopyNote, OtherServers: otherServers,
		})
	}
	// After the response, like the events surface: the rows were read and
	// served. The statement is the reader's own text, not row data, and is
	// what an auditor needs to know what was asked. A CSV stream a client
	// disconnected from mid-way still audits the full row count: the rows
	// were read from the copy and handed to the socket, which is the fact an
	// auditor wants, and the transport's fate is not the console's to know.
	detail := map[string]string{
		"sql":        req.SQL,
		"rows":       strconv.Itoa(len(res.Rows)),
		"truncated":  strconv.FormatBool(res.Truncated),
		"elapsed_ms": strconv.FormatInt(res.Elapsed.Milliseconds(), 10),
	}
	if csv {
		detail["format"] = "csv"
	}
	if len(otherServers) > 0 {
		// Every server whose copy the statement read, not only the selected
		// one the record is filed under (#3927).
		ids := make([]string, len(otherServers))
		for i, o := range otherServers {
			ids[i] = o.ID
		}
		detail["other_servers"] = strings.Join(ids, ",")
	}
	if out.OlderCopyNote != "" && copyUpdatedAt != nil {
		// Which point in time the rows came from, when it is not the newest
		// copy (#2210).
		detail["older_copy_at"] = copyUpdatedAt.UTC().Format(time.RFC3339)
	}
	recordConsoleAccess(r, "sql.run", "", "", detail)
}

// sqlRefusal is a gate the statement did not pass before anything ran: the
// HTTP route answers with Status and Message, the MySQL-protocol port with
// Message alone.
type sqlRefusal struct {
	Status  int
	Message string
}

func (e *sqlRefusal) Error() string { return e.Message }

// sqlMaxChainBytes is how much of a chain's upserts files (on disk, over
// every table the statement reads) a statement here may have to merge before
// it is answered from an earlier copy instead (#2210). At 2 GB by default
// (--sql-memory, sqlChainLimit scales this line to it).
//
// It was 48 MiB, the last size at which both a total and a lookup over
// sysbench-tpcc order_line passed when the views picked the newest image of
// each row with a window and the worker had no disk. Since #2210 the views
// pick it with a join and the worker spills past its memory, and over two
// tpcc snapshots with 70 to 90 MB of changes waiting per table every
// statement measured finished at 2 GB; the line is eight times the old one,
// a guard against a chain no refresh has merged for a long time, not a
// measured edge. A statement under it that still runs out of memory and disk
// fails with sqlWithMemoryHint. A var so tests can reach it.
var sqlMaxChainBytes int64 = 384 << 20

// sqlFoldChainBytes is the size, at 2 GB, the daemon's refresh keeps a
// table's changes under: it ends a chain at half of it (#2210, scaled like
// the line above), so a statement reads a short chain and the newest copy
// answers. It is the old 48 MiB line, kept for that: raising the refusal
// line does not make tables wait longer to be merged. A table read through
// its resolved pair is not held to it (#2261), nor one whose chain is a
// single pair, which a statement reads the same way (#3681): such a chain is
// ended by its share of the table, and at half of sqlMaxChainBytes at the
// latest.
var sqlFoldChainBytes int64 = 48 << 20

// sqlChainLimit is sqlMaxChainBytes scaled to the worker's memory (#2210,
// watch --sql-memory): the line was measured at the default 2 GB, and what a
// merge holds grows with the images it holds, so twice the memory merges
// about twice the changes. A memory that does not parse keeps the measured
// line (the daemon refuses such a value at startup; this is a belt).
func sqlChainLimit(memory string) int64 { return sqlScaled(sqlMaxChainBytes, memory) }

// sqlScaled is a line measured at the default memory, scaled to memory.
func sqlScaled(line int64, memory string) int64 {
	m, err := cliutil.ParseByteSize(memory)
	d, derr := cliutil.ParseByteSize(sqlsandbox.DefaultLimits().MemoryLimit)
	if memory == "" || err != nil || m <= 0 || derr != nil || d <= 0 {
		return line
	}
	return int64(float64(line) * float64(m) / float64(d))
}

// sqlMemoryWords is the worker's memory as a person reads it: "2 GB",
// "1.5 GB", "512 MB", "1030 MB". The raw value when it does not parse.
func sqlMemoryWords(memory string) string {
	if memory == "" {
		memory = sqlsandbox.DefaultLimits().MemoryLimit
	}
	n, err := cliutil.ParseByteSize(memory)
	if err != nil || n <= 0 {
		return memory
	}
	if n%(1<<30) == 0 {
		return fmt.Sprintf("%d GB", n>>30)
	}
	// One decimal only when it is exact: 1030 MB is not "1.0 GB".
	if n >= 1<<30 && (n%(1<<30))*10%(1<<30) == 0 {
		return strconv.FormatFloat(float64(n)/(1<<30), 'f', 1, 64) + " GB"
	}
	return fmt.Sprintf("%d MB", n>>20)
}

func sqlFileSize(path string) (int64, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// sqlNamedTables is the tables a statement names, whatever else it reads:
// unlike sqlWantedViews it does not give up on a name that matches no view
// (a table function beside the table, a system table in a join, a WITH that
// reads another WITH), because the render then defines every view and the
// statement still reads the ones it named. nil when it names none.
func sqlNamedTables(in views.Input, refs sqlsandbox.Refs) []views.BaselineTable {
	want := views.ViewSet{}
	for _, r := range refs.Tables {
		schema, name := sqlFoldName(r.Schema), sqlFoldName(r.Name)
		for _, n := range in.ViewNames() {
			if sqlFoldName(n.View) == name && (schema == "" || sqlFoldName(n.Schema) == schema) {
				want[n.Key] = true
			}
		}
	}
	if len(want) == 0 {
		return nil
	}
	in.OnlyViews = want
	return in.SelectedBaselines()
}

// sqlTailTables is the tables a fresh-mode statement is given tails for, and
// whether they are known. wanted is sqlWantedViews' answer and named
// sqlNamedTables'.
//
// With the views narrowed (wanted not nil) they are the tables it names, as
// ever. With every view installed they are still known when the only names
// that matched no view are bare ones (#3043): a bare name is compared with
// every view of every schema, so one that matched none is no table of the
// copy, whatever else it is (a WITH that another WITH reads, which the parse
// reports as a relation; a system table), and it has no tail to read. The
// tables the statement does name get theirs, and only those: no tail is
// built for the rest of the copy.
//
// Not known, and no tail read, as before: a statement that can read what it
// does not name (Refs.Unsure: a table function, a catalog listing), one
// that names no table of the copy, a qualified name that matched no view,
// and a bare name that is not a plain word (sqlPlainName). The last two can
// still be a table of the copy: memory.orders is the catalog and a table of
// the schema in use, a quoted path ('/copy/shop/orders.parquet' in a FROM)
// is the table's own file, which the parse reports as a relation of that
// name, and a name with a letter outside ASCII may be a view's in another
// case. A statement given tails for its other tables would read that
// one from the snapshot while its answer says every table was read with its
// changes. A name with a catalog and no schema is held to the same rule and
// never matches here, though sqlWantedViews installs the view of that name
// in every schema for it: fewer tails, never a table without one.
func sqlTailTables(in views.Input, refs sqlsandbox.Refs, wanted views.ViewSet, named []views.BaselineTable) ([]views.BaselineTable, bool) {
	if wanted != nil {
		return named, true
	}
	if refs.Unsure || len(named) == 0 {
		return nil, false
	}
	names := in.ViewNames()
	for _, r := range refs.Tables {
		if r.Catalog == "" && r.Schema == "" {
			if !sqlPlainName(r.Name) {
				return nil, false
			}
			continue
		}
		schema, name := sqlFoldName(r.Schema), sqlFoldName(r.Name)
		matched := false
		if catalog := sqlFoldName(r.Catalog); catalog == "" || catalog == "memory" {
			for _, n := range names {
				if sqlFoldName(n.View) == name && sqlFoldName(n.Schema) == schema {
					matched = true
					break
				}
			}
		}
		if !matched {
			return nil, false
		}
	}
	return named, true
}

// sqlPlainName reports whether a relation's name is made of ASCII letters,
// digits, underscores and dollar signs only. Two kinds of name are not:
//
//   - one the engine reads a file for (a path, a URL, a pattern of files),
//     which always has a character that is none of these;
//   - one with a letter outside ASCII. sqlTailTables leaves a name aside
//     because it matched no view, and names are matched here by folding A-Z
//     alone (sqlFoldName). Should the engine take CAFÉ for the view café, or
//     an accent written as two code points for the one written as one, the
//     table would be read without its tail under an answer that says every
//     table was read with its changes. A statement with such a name is read
//     as before #3043, from the snapshot, whatever the engine does with it.
//
// For a name that is plain, folding A-Z is all there is to its case, so it
// names a view exactly when it matched one. A view whose own name has a
// letter outside ASCII that some rule folds into ASCII (the Kelvin sign for
// k, the long s) is the one way left for a plain name to reach a table the
// match missed; TestIntegrationFreshNamesTheEngineResolves_3043 holds the
// engine to not doing that.
func sqlPlainName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c == '_', c == '$', '0' <= c && c <= '9', 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z':
		default:
			return false
		}
	}
	return true
}

// sqlChainRefusalFor is the refusal for a statement whose tables hold more
// unmerged changes than a query here can merge, "" when it may run.
func sqlChainRefusalFor(in views.Input, refs sqlsandbox.Refs, memory string) string {
	limit := sqlChainLimit(memory)
	heavy := sqlChainTooHeavy(sqlNamedTables(in, refs), limit, sqlFileSize)
	if heavy.Table == "" {
		return ""
	}
	return sqlChainTooHeavyMessage(heavy, limit, memory)
}

// sqlHeavyChain is what sqlChainTooHeavy found: the table that holds the
// most, how much it holds, how much every table of the statement holds
// together, and how many of them hold anything.
type sqlHeavyChain struct {
	Table       string
	Own, Total  int64
	WithChanges int
}

// sqlChainTooHeavy adds up the upserts files of the tables a statement reads
// and, past limit, reports them. The posdel files are row numbers, a few
// bytes each, and are not counted.
//
// A file that is gone counts as nothing: the chain was merged or the table
// rewritten since the listing, and the statement then reads less than was
// feared. One that cannot be read is logged, once per table, and also counts
// as nothing: the statement is about to open it and will say so better than
// a guess here.
func sqlChainTooHeavy(tables []views.BaselineTable, limit int64, size func(string) (int64, error)) sqlHeavyChain {
	var out sqlHeavyChain
	for _, t := range tables {
		sum, unread := sqlTableUnmergedBytes(t, size)
		if unread != nil {
			slog.Warn("console: sql: could not size a table's changes; the statement runs unchecked for it",
				"table", t.Schema+"."+t.Table, "error", unread)
		}
		if sum == 0 {
			continue
		}
		out.Total += sum
		out.WithChanges++
		if sum > out.Own {
			out.Own, out.Table = sum, t.Schema+"."+t.Table
		}
	}
	if out.Total <= limit {
		return sqlHeavyChain{}
	}
	return out
}

// sqlTableUnmergedBytes is the size of a table's upserts files: the changes
// a statement naming it has to merge. 0 for a table with no chain or one in
// S3 (a statement here never reads that). A file that is gone counts as
// nothing; the first that cannot be read is returned beside the sum.
func sqlTableUnmergedBytes(t views.BaselineTable, size func(string) (int64, error)) (sum int64, unread error) {
	if !t.Delta || strings.Contains(t.Path, "://") {
		return 0, nil
	}
	// A table marked with its resolved pair (#2231) is read through that
	// pair: no join over the chain, which is what this weight stands for.
	// Measured (#2239) on a table of 20 M rows with 283 MB and with 661 MB
	// of changes waiting, DuckDB 1.4.5, 2 threads, a 2 GB limit, each
	// statement in its own process: through the pair a sum, a lookup and a
	// GROUP BY peaked at 78, 80 and 156 MB of process memory at both sizes,
	// where through the chain they took 578, 303 and 584 MB at the first and
	// 1333, 587 and 1213 MB at the second. So such a table weighs nothing
	// here, whatever its chain holds.
	if t.DeltaResolved != nil {
		return 0, nil
	}
	for _, f := range t.DeltaUpsertsFiles() {
		n, err := size(f)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) && unread == nil {
				unread = err
			}
			continue
		}
		sum += n
	}
	return sum, unread
}

// sqlUnmergedDTO is one table's changes waiting to be merged, for the SQL
// panel's table list (#2210). The level is decided here, on bytes, so the
// page never compares two rounded numbers: "over" when a statement naming
// this table alone is refused, "near" from three quarters of the line. MB
// is rounded up past the line (as the refusal prints it) and down under it,
// so it never reads as past the line the page states (limit>>20) unless it
// is. Unknown when a file of the table could not be sized: the number is
// then a floor, not the size.
type sqlUnmergedDTO struct {
	View    string `json:"view"`
	MB      int64  `json:"mb"`
	Level   string `json:"level,omitempty"`
	Unknown bool   `json:"unknown,omitempty"`
}

// sqlUnmergedByView lists the views whose tables hold changes not merged
// yet, the most first (ties by name), against limit. A file that cannot be
// sized marks its table Unknown instead of being logged: the refusal logs it
// when a statement names the table, and a page that reloads the list would
// repeat the warning on every load.
func sqlUnmergedByView(in views.Input, limit int64, size func(string) (int64, error)) []sqlUnmergedDTO {
	type row struct {
		dto   sqlUnmergedDTO
		bytes int64
	}
	var rows []row
	for _, v := range in.StateViews() {
		n, unread := sqlTableUnmergedBytes(v.Table, size)
		if n <= 0 && unread == nil {
			continue
		}
		d := sqlUnmergedDTO{View: v.Label, Unknown: unread != nil}
		switch {
		case n > limit:
			d.Level, d.MB = "over", (n+(1<<20)-1)>>20
		default:
			d.MB = max(n>>20, 1)
			if n*4 >= limit*3 {
				d.Level = "near"
			}
		}
		rows = append(rows, row{d, n})
	}
	slices.SortFunc(rows, func(a, b row) int {
		if c := cmp.Compare(b.bytes, a.bytes); c != 0 {
			return c
		}
		return strings.Compare(a.dto.View, b.dto.View)
	})
	out := make([]sqlUnmergedDTO, len(rows))
	for i, r := range rows {
		out[i] = r.dto
	}
	return out
}

// sqlChainTooHeavyMessage is the refusal, for the web page and for a MySQL
// client alike (which cuts a message at 512 bytes). Megabytes waiting are
// rounded up so a chain just past the limit never prints the limit's own
// number.
func sqlChainTooHeavyMessage(h sqlHeavyChain, limit int64, memory string) string {
	mb := func(n int64) int64 { return (n + (1 << 20) - 1) >> 20 }
	what := fmt.Sprintf("%s has %d MB of changes not merged into it yet", h.Table, mb(h.Own))
	read := "Read it"
	if h.WithChanges > 1 {
		what = fmt.Sprintf("the tables this statement reads have %d MB of changes not merged into them yet (%s has %d MB)", mb(h.Total), h.Table, mb(h.Own))
		read = "Read them"
	}
	msg := fmt.Sprintf("%s, and SQL on the copy merges at most %d MB: it runs with %s of memory on the capture host, for quick looks. "+
		"%s with your own DuckDB instead (in the web interface: Snapshots, Download, Use it where it lives).", what, limit>>20, sqlMemoryWords(memory), read)
	// A MySQL client shows 512 bytes; the last sentence goes first.
	if tail := " DBTrail merges them on its own, within a day while updates run."; len(msg)+len(tail) <= 512 {
		msg += tail
	}
	return msg
}

// sqlWithMemoryHint adds the way out to a statement that ran and hit the
// worker's memory cap. The runner's error is copied, not changed.
func sqlWithMemoryHint(err error, memory string) error {
	var qerr *sqlsandbox.QueryError
	if !errors.As(err, &qerr) || !strings.Contains(qerr.Message, "Out of Memory Error") {
		return err
	}
	// A copy, so what the sandbox says of the error beside its text (its
	// retry in the order written) reaches the PostgreSQL port.
	hinted := *qerr
	hinted.Message = qerr.Message + " SQL on the copy runs with " + sqlMemoryWords(memory) + " of memory on the host that captures changes, " +
		"for quick looks. For heavier reads use your own DuckDB (the web interface has the file for it: Snapshots, Download, Use it where it lives)."
	return &hinted
}

// sqlOutcome is a statement that ran.
type sqlOutcome struct {
	Result sqlsandbox.Result
	// CopyUpdatedAt is the newest snapshot the state views were pinned to;
	// nil when the copy has no snapshot and only the change log is queryable.
	CopyUpdatedAt *time.Time
	// Phases is the parent's side of the statement's time (the slot wait,
	// the daemon's discovery, the ViewsFor callback and its tails step, and
	// the whole statement's wall). The sandbox's phases are in Result.Phases.
	Phases sqlParentPhases
	// OlderCopyNote says why the statement was answered from an earlier
	// copy than the newest (#2210), "" when it was not.
	OlderCopyNote string
	// UncapturedNote is copyMissesUncaptured\'s warning, also in
	// OlderCopyNote: kept apart for a run that writes another note there.
	UncapturedNote string
	// ReadFrom is the files whose footers bound how far the data the
	// statement read was indexed, by snapshot directory (copyReadFrom), from
	// the views that ran; ReadFromOK is false when that cannot be told.
	ReadFrom   map[string][]string
	ReadFromOK bool
	// TailThrough is the oldest instant the tails the statement read are
	// indexed through (#2369), zero when it read none; AllTailed says every
	// table it read had one, so the published copy's cut does not bound it.
	TailThrough time.Time
	AllTailed   bool
	// TailThroughID is the least id of the index's event the tails it read
	// hold every event through (#2556), 0 when unknown or none.
	TailThroughID uint64
	// UnchangedThrough, for a PostgreSQL statement that read its tables from
	// their snapshots alone because no change of the database has been
	// captured: the moment capture was caught up at which those snapshots
	// were proven to hold the source (pgNothingMissing, #3566). Zero when
	// that was not proven, or not asked. The PostgreSQL port takes it for
	// how far the answer reaches (#3915).
	UnchangedThrough time.Time
	// ReadCopyTables says the statement read at least one table of the copy
	// (its views, not only the change log or nothing at all).
	ReadCopyTables bool
	// PrintNote is the warning the MySQL port without routing sends with
	// the answer: a column the copy prints without the decimals or the zero
	// padding MySQL gives it (sqlFixedPrintNote, #2829); "" when none.
	PrintNote string
}

// runSQL is POST /api/sql without the HTTP: the gates that need the copy
// (local, defines a view, holds no console configuration), the views, the
// job and the run. user keys the one-query-at-a-time gate; schema, when
// set, is where unqualified names resolve (the port's USE); maxRows 0 is
// the server's cap; sess is the client connection's own settings (the
// port's SET time_zone and sql_select_limit, zero for the browser). The
// data-profile and archive gates are the caller's: they need the request,
// or the target, which this does not see. The errors are a *sqlRefusal or
// the runner's own typed errors, so each caller maps them to its wire.
func (s *Server) runSQL(ctx context.Context, b *bundle, user, statement, schema string, maxRows int, sess sqlsandbox.Session) (sqlOutcome, error) {
	return s.runSQLVouched(ctx, b, user, statement, schema, maxRows, sess, nil)
}

// reserveSQLSlot takes a slot from the runner, waiting for one as the runner
// does, and reports the wait (#2112): how long it was and how it ended, plus
// the count of statements waiting meanwhile. The SQL card and the port both
// get their slot here, so the numbers are the daemon's, not one surface's.
// The error is the runner's own, untouched.
func reserveSQLSlot(ctx context.Context, runner sqlRunner, user string) (sqlSlot, time.Duration, error) {
	observe.SQLSlotWaiting(1)
	start := time.Now()
	slot, err := runner.Reserve(ctx, user)
	waited := time.Since(start)
	observe.SQLSlotWaiting(-1)
	var timedOut *sqlsandbox.BusyError
	outcome := observe.SQLSlotWaitGotSlot
	switch {
	case err == nil:
	case errors.As(err, &timedOut):
		outcome = observe.SQLSlotWaitTimeout
	case errors.Is(err, sqlsandbox.ErrBusy):
		outcome = observe.SQLSlotWaitQueueFull
	default:
		// The runner returns nothing else but the caller's own ctx error.
		outcome = observe.SQLSlotWaitCancelled
	}
	observe.ObserveSQLSlotWait(outcome, waited)
	return slot, waited, err
}

// sqlUnchanged answers, for the tables a statement's views read, why they
// cannot be vouched for as unchanged since their snapshot ("" when they
// can): Server.copyUnchanged bound to a server.
type sqlUnchanged func(ctx context.Context, tables []views.BaselineTable) string

// runSQLVouched is runSQL for a caller that can answer Session.
// UnchangedWithin (#2085): unchanged is asked once the statement's tables
// are known, and anything but "" refuses the statement with a
// *sqlChangedRefusal. A session that asks with no unchanged to answer it is
// refused too: an answer nobody vouched for is not the one that was asked
// for.
func (s *Server) runSQLVouched(ctx context.Context, b *bundle, user, statement, schema string, maxRows int, sess sqlsandbox.Session, unchanged sqlUnchanged) (sqlOutcome, error) {
	// The wall clock (#2504) starts here, not in the run: a statement
	// answered from an earlier copy (#2210) runs twice, and its wall is
	// both runs and the search for that copy in between.
	wallStart := time.Now()
	var heavy *sqlHeavyRun
	var used string
	// A statement sent to an earlier copy (below) runs again in the slot it
	// has: a statement that got one is not refused because the line filled
	// since.
	hold := &sqlSlotHold{}
	defer hold.release()
	ctx = context.WithValue(ctx, sqlSlotHoldKey{}, hold)
	hold.keep = func(err error) bool {
		var prev *sqlPreviousCopy
		return errors.As(err, &prev)
	}
	out, err := s.runSQLAt(ctx, b, user, statement, schema, maxRows, sess, unchanged, time.Time{}, wallStart, nil, &heavy, &used)
	var kept *sqlKeptGone
	if errors.As(err, &kept) {
		slog.Debug("console: sql: the kept rows a statement was reading were replaced while it ran; running it once more", "user", user)
		used = ""
		out, err = s.runSQLAt(ctx, b, user, statement, schema, maxRows, sess, unchanged, time.Time{}, wallStart, nil, &heavy, &used)
	}
	var prev *sqlPreviousCopy
	if errors.As(err, &prev) {
		// The newest snapshot's tails are not ready: the one before it
		// answers, with the tails it has (tail_previous_copy.go). When it
		// cannot, the newest is asked again, and waited for.
		var h *sqlHeavyRun
		used = ""
		hold.keep = func(err error) bool { return previousCopyCannotAnswer(ctx, err, used, prev.copy) }
		out, err = s.runSQLAt(withPreviousCopy(ctx, prev.copy), b, user, statement, schema, maxRows, sess, unchanged, prev.copy.at, wallStart, &prev.phases, &h, &used)
		if err == nil || !previousCopyCannotAnswer(ctx, err, used, prev.copy) {
			return out, err
		}
		slog.Debug("console: sql: the snapshot before the newest could not answer; the newest one is waited for",
			"user", user, "copy", prev.copy.at.UTC().Format(time.RFC3339), "error", err)
		ctx, hold.keep, used = withPreviousCopy(ctx, nil), nil, ""
		out, err = s.runSQLAt(ctx, b, user, statement, schema, maxRows, sess, unchanged, time.Time{}, wallStart, &prev.phases, &heavy, &used)
	}
	if err != nil && heavy == nil && ctx.Err() == nil && sqlCopyGone(used) {
		// The snapshot this statement was reading left the folder while it
		// ran (#2678): the count has no time floor, so with a count of 1 the
		// snapshot a statement started on goes when the next one is
		// published. The statement asked for the newest copy, and there is
		// a newer one now: it runs once more, on that one. Once only, so a
		// folder that loses snapshots for another reason still answers with
		// the error.
		slog.Info("console: sql: the snapshot the statement was reading was removed by the cleanup while it ran; running it once more on the newest one",
			"user", user, "snapshot", used)
		// Not sent to an earlier copy: nothing after this run would take it.
		out, err = s.runSQLAt(withPreviousCopy(ctx, nil), b, user, statement, schema, maxRows, sess, unchanged, time.Time{}, wallStart, nil, &heavy, nil)
	}
	if heavy == nil || !sqlMayAnswerOlder(statement, sess) {
		return out, err
	}
	// dbtrail answers from a point in time, not from now (#2210): a newest
	// copy whose tables hold more unmerged changes than this statement can
	// merge is not a reason to answer nothing when an earlier copy, one
	// consistent moment of the same tables, can be read. The refusal stands
	// when no earlier copy fits, or when the earlier run cannot start.
	at, ok := s.sqlOlderCopy(ctx, b, heavy)
	if !ok {
		return out, err
	}
	var again *sqlHeavyRun
	older, oerr := s.runSQLAt(ctx, b, user, statement, schema, maxRows, sess, unchanged, at, wallStart, &heavy.phases, &again, nil)
	if oerr != nil {
		// Whatever stopped the run on the earlier copy (busy, its own time
		// cap, a column that copy does not have yet, the copy removed in
		// between), the reader is told what they asked about: the newest
		// copy's refusal. Why the earlier copy did not answer is the
		// operator's, in the log.
		slog.Warn("console: sql: an earlier copy was found but could not answer; the statement is refused as before",
			"user", user, "copy", at.UTC().Format(time.RFC3339), "error", oerr)
		return out, err
	}
	older.OlderCopyNote = sqlOlderCopyNote(heavy, at)
	if older.UncapturedNote != "" {
		older.OlderCopyNote += " " + older.UncapturedNote
	}
	// Debug, not Info: while a table stays over the line every statement
	// naming it comes here, and a dashboard polling the port would flood the
	// log. The answer itself says it, and the audit record carries the copy.
	slog.Debug("console: sql answered from an earlier copy: the newest one holds more unmerged changes than a statement merges",
		"user", user, "copy", at.UTC().Format(time.RFC3339), "newest", heavy.newest.UTC().Format(time.RFC3339),
		"table", heavy.chain.Table, "unmerged_mb", (heavy.chain.Total+(1<<20)-1)>>20, "limit_mb", heavy.limit>>20)
	return older, nil
}

// sqlPinLimit is how long a statement keeps its snapshot from the cleanup:
// the statement's own time limit (sqlsandbox, 60 seconds by default), the
// seconds the sandbox adds to stop it (7), and as much again for a result
// still being read. A statement cannot run longer than the first two.
const sqlPinLimit = 2*time.Minute + 14*time.Second

// sqlCopyGone reports whether the snapshot folder a statement was pinned to
// is no longer there. "" (the run never got as far as a snapshot) is not gone.
func sqlCopyGone(dir string) bool {
	if dir == "" {
		return false
	}
	_, err := os.Stat(dir)
	return errors.Is(err, os.ErrNotExist)
}

// sqlHeavyRun is what a statement refused for unmerged changes leaves for
// the search of an earlier copy: the tables it named (as the newest copy
// lists them), what they held, the line, and the newest copy's time.
type sqlHeavyRun struct {
	tables []views.BaselineTable
	chain  sqlHeavyChain
	limit  int64
	newest time.Time
	// phases is what the refused run paid (#2504): the run on the earlier
	// copy adds them to its own before observing, so the statement's
	// phases are the statement's, not the second run's alone.
	phases sqlParentPhases
}

// sqlMayAnswerOlder says whether a statement may be answered from an
// earlier copy. Not under read routing: there the client asked for MySQL's
// answer within a set age, and the refusal is what sends the statement to
// MySQL. Not a statement that reads events: the change log is not pinned to
// a snapshot, and an earlier copy's tables beside today's events would be
// two moments in one answer.
func sqlMayAnswerOlder(statement string, sess sqlsandbox.Session) bool {
	return !sess.StrictStar && sess.UnchangedWithin <= 0 && !sqlMentionsEvents(statement)
}

// sqlOlderCopy finds the newest copy older than h.newest in which every
// table h names is present and holds no more unmerged changes, together,
// than h.limit. Every snapshot it can list is a complete one (a run that
// failed is never listed), so the tables of one copy are one moment.
func (s *Server) sqlOlderCopy(ctx context.Context, b *bundle, h *sqlHeavyRun) (time.Time, bool) {
	src := b.sqlCopySource()
	if src == "" || len(h.tables) == 0 {
		return time.Time{}, false
	}
	lctx, cancel := context.WithTimeout(ctx, baselineListTimeout)
	defer cancel()
	files, _, err := reconstruct.ListBaselinesReport(lctx, src)
	if err != nil {
		slog.Warn("console: sql: could not list earlier copies to answer from", "error", err)
		return time.Time{}, false
	}
	want := map[[2]string]bool{}
	for _, t := range h.tables {
		want[[2]string{t.Schema, t.Table}] = true
	}
	bySnapshot := map[time.Time][]views.BaselineTable{}
	var order []time.Time
	for _, f := range files {
		if !f.SnapshotTime.Before(h.newest) || !want[[2]string{f.Schema, f.Table}] {
			continue
		}
		if _, seen := bySnapshot[f.SnapshotTime]; !seen {
			order = append(order, f.SnapshotTime)
		}
		bySnapshot[f.SnapshotTime] = append(bySnapshot[f.SnapshotTime], views.BaselineTable{Schema: f.Schema, Table: f.Table, Path: f.Path})
	}
	slices.SortFunc(order, func(a, b time.Time) int { return b.Compare(a) })
	for _, at := range order {
		// One deadline for the listing and the walk, checked per copy: on a
		// slow disk, or with a client gone, the walk stops and the refusal
		// stands.
		if lctx.Err() != nil {
			slog.Warn("console: sql: stopped looking for an earlier copy to answer from", "error", lctx.Err())
			return time.Time{}, false
		}
		tables := bySnapshot[at]
		if len(tables) != len(want) {
			continue // a table the statement names is not in that copy
		}
		if err := views.MarkTableDeltas(lctx, tables); err != nil {
			slog.Warn("console: sql: could not read an earlier copy's changes; looking at older ones", "copy", at.UTC().Format(time.RFC3339), "error", err)
			continue
		}
		// Weighed as the statement will read it: a table of that copy with
		// its resolved pair is read through the pair (buildViewsInput marks
		// it the same way). Without this the copy before the newest, whose
		// pairs are kept for exactly this, was weighed by its whole chain
		// and passed over for a much older one (#2261).
		views.MarkResolvedTableDeltas(tables)
		if sqlChainTooHeavy(tables, h.limit, sqlFileSize).Table == "" {
			return at, true
		}
	}
	return time.Time{}, false
}

// sqlOlderCopyNote is what the reader is told when an earlier copy
// answered: which copy, and why not the newest. Short enough for a MySQL
// client's warning.
func sqlOlderCopyNote(h *sqlHeavyRun, at time.Time) string {
	const layout = "2006-01-02 15:04 UTC"
	mb := func(n int64) int64 { return (n + (1 << 20) - 1) >> 20 }
	what := fmt.Sprintf("%s has %d MB", h.chain.Table, mb(h.chain.Own))
	if h.chain.WithChanges > 1 {
		what = fmt.Sprintf("the tables this statement reads have %d MB", mb(h.chain.Total))
	}
	return fmt.Sprintf("Answered from the copy of %s: in the newest copy (%s), %s of changes not merged in yet, more than SQL here reads at once (%d MB). DBTrail merges them on its own.",
		at.UTC().Format(layout), h.newest.UTC().Format(layout), what, h.limit>>20)
}

// runSQLAt is runSQLVouched over the copy of time at (zero: the newest).
// *heavy is set when the statement was refused for unmerged changes.
//
// wallStart is when the statement was accepted, before any run; first, when
// not nil, is the clocks of an earlier run of the same statement that was
// refused for unmerged changes (#2210), added to this run's before observing.
func (s *Server) runSQLAt(ctx context.Context, b *bundle, user, statement, schema string, maxRows int, sess sqlsandbox.Session, unchanged sqlUnchanged, at time.Time, wallStart time.Time, first *sqlParentPhases, heavy **sqlHeavyRun, used *string) (_ sqlOutcome, runErr error) {
	// What is known without any I/O is refused before the slot: a copy that
	// lives only on S3 is never served here, and listing it would hold one
	// of the daemon's two slots while it waits on the network. A local
	// mirror of it that holds a snapshot is a local copy (#2302).
	if strings.HasPrefix(b.sqlCopySource(), "s3://") {
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict, s.sqlNotLocalMessage(b)}
	}
	// The slot first (#2026): a statement that will be refused as busy must
	// not pay for the view build below, which reads the index and walks the
	// copy. An unused slot is given back on every early return, and said so
	// at debug with how long it was held: the slot is one of a few (two by
	// default), so a build that holds it for long is everybody else's "busy".
	// The parent's phases (#2504). Wall started in the caller, before the
	// slot is asked for, so that what no other phase accounts for is wall -
	// total - slot_wait - view_build, readable on every log line.
	var parent sqlParentPhases
	hold, _ := ctx.Value(sqlSlotHoldKey{}).(*sqlSlotHold)
	slot, slotWait, err := hold.take(), time.Duration(0), error(nil)
	if slot == nil {
		slot, slotWait, err = reserveSQLSlot(ctx, s.sqlRunner, user)
	}
	if err != nil {
		return sqlOutcome{}, err
	}
	// slotKept is the run's own word, once it ran (Job.KeepSlot): a slot it
	// gave back is not held.
	slotKept := false
	parent.SlotWait = slotWait
	// Read once (#2210): a change saved while this statement runs applies to
	// the next one, and this one's refusal or hint names what it ran with.
	memory, _ := s.sqlMemoryNow()
	ran := false
	viewsStart := time.Now()
	defer func() {
		if slotKept || !ran && hold.wants(runErr) {
			hold.slot = slot
			return
		}
		slot.Release()
		if !ran {
			slog.Debug("console: sql slot released without a run", "user", user, "held", time.Since(viewsStart))
		}
	}()
	// The build has a deadline so a slow disk or listing cannot hold the
	// slot for long; the sandbox has its own, longer one for the statement.
	buildCtx, cancelBuild := context.WithTimeout(ctx, baselineListTimeout)
	in, eventsInS3, err := s.sqlViewsFor(buildCtx, b, statement, at)
	cancelBuild()
	var hiddenErr *hiddenRulesError
	switch {
	case errors.Is(err, errNoViewSources):
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict, sqlNoCopyMessage}
	case errors.As(err, &hiddenErr):
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict, hiddenErr.Error()}
	case err != nil:
		return sqlOutcome{}, &sqlRefusal{http.StatusBadGateway, err.Error()}
	}
	if used != nil && !in.BaselineSnapshot.IsZero() && in.BaselineSource != "" {
		// For the caller's one retry when this snapshot is removed under
		// the statement (runSQLVouched).
		*used = filepath.Join(in.BaselineSource, reconstruct.SnapshotDirName(in.BaselineSnapshot))
	}
	if !in.BaselineSnapshot.IsZero() && in.BaselineSource != "" {
		// The cleanup keeps the one snapshot this statement reads until it
		// ends (#2678), the newest or an earlier copy alike, and no longer
		// than a statement can last.
		defer baseline.PinSnapshot(in.BaselineSource, reconstruct.SnapshotDirName(in.BaselineSnapshot), "a SQL statement", sqlPinLimit)()
	}
	if why := viewsLeftOutMessage(in); why != "" {
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict, why}
	}
	// The rows deleted since a moment (#3935, sql_since.go).
	var since *sqlSince
	if sqlMentionsSince(statement) {
		if since, err = sqlSincePrepare(ctx, &in); err != nil {
			return sqlOutcome{}, &sqlRefusal{http.StatusBadGateway, err.Error()}
		}
	}
	if in.HiddenEveryTable && !in.RendersAnyView() {
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict, sqlAllHiddenMessage}
	}
	if in.NeedsS3() || (!in.RendersAnyView() && eventsInS3) {
		// The tables themselves are in S3, or the change log in S3 is all
		// there is: nothing here is local.
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict, s.sqlNotLocalMessage(b)}
	}
	if !in.RendersAnyView() {
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict,
			"the copy defines no view to query: no snapshot was found to build state views from, and no archived partition"}
	}
	if s.sqlViewsObserver != nil {
		s.sqlViewsObserver(in)
	}
	copyDirs := sqlCopyDirs(in)
	// The other servers the statement may name (#3927, sql_guests.go): the
	// worker may read their snapshot directories too.
	guests := sqlGuestsFrom(ctx)
	if guests != nil {
		copyDirs = append(copyDirs, guests.copyDirs()...)
		defer guests.pin()()
	}
	if dir, file, covered := dirCoversConfig(copyDirs, s.protectedConfigFiles()); covered {
		return sqlOutcome{}, &sqlRefusal{http.StatusConflict,
			fmt.Sprintf("the copy directory %s contains the console's own configuration (%s), so SQL cannot run over it; "+
				"point this server's snapshot directory at a directory that holds only snapshots", dir, filepath.Base(file))}
	}
	// The port's statements read the tables' tails (#2369), over the
	// newest copy only: an earlier one's cut is not the one they follow.
	// Or over the copy before it, with the tails published over that one
	// (prevCopy).
	prevCopy, _ := previousCopyOf(ctx)
	var tails *tailKeeper
	// A copy with no index connection has nothing to read them from.
	if id, ok := tailsFor(ctx); ok && (at.IsZero() || prevCopy != nil) && b.db != nil && s.tailsOnFor(id) {
		tails = s.tailKeeperFor(id, b)
	}
	if tails != nil {
		if dir, err := tails.ensureDir(); err != nil {
			tails.note(fmt.Errorf("the tails' directory: %w", err))
			tails = nil
		} else {
			copyDirs = append(copyDirs, dir)
		}
	}
	var tailThrough time.Time
	var tailThroughID uint64
	// unchangedThrough: sqlOutcome.UnchangedThrough.
	var unchangedThrough time.Time
	var allTailed bool
	// printNote is the warning the MySQL port without routing sends with
	// the answer (sqlFixedPrintNote, #2829); "" when none.
	var printNote string
	// waived is the first refusal an expensive routed statement was let past
	// (sqlsandbox.Session.HeavyOnCopy), "" when none.
	var waived string
	// freshNote says a fresh-mode answer came from the snapshot alone, and
	// why (statementTailsFresh); "" when it did not.
	var freshNote string
	// uncapturedNote names a table the copy may hold old rows of
	// (copyMissesUncaptured); it is the answer's note when there is one.
	var uncapturedNote string
	// dateScales are how MySQL declares the answer's date and time columns
	// (sqlDateScales, #2849), set once the views are decided.
	var dateScales []sqlsandbox.DateScale
	var copyUpdatedAt *time.Time
	if !in.BaselineSnapshot.IsZero() {
		at := in.BaselineSnapshot.UTC()
		copyUpdatedAt = &at
	}
	parent.ViewBuild = time.Since(viewsStart)

	// The worker parses the statement first and asks for the views it names
	// (#2029): installing every table's view was half of a short statement's
	// time on a copy of a hundred tables. CopyDirs stay the whole copy's: they
	// bound what the worker may read, the script only what it defines.
	var viewsSQL string
	// textPlan is what the text checks at the end of the script were planned
	// from (sqlTextMemo, #3643), nil when it holds none.
	var textPlan *sqlTextPlan
	// viewsRefusal is ViewsFor's own refusal (the session's time zone, or its
	// StrictStar): its error reaches the runner as a worker failure, so the
	// reason is kept here and returned instead.
	var viewsRefusal error
	// readTables is the copy's tables the statement could read, set once its
	// views are decided (#2369): every table when every view is installed,
	// since then the parse did not say which ones it reads.
	var readTables []views.BaselineTable
	job := sqlsandbox.Job{
		// One query at a time per identity: the login identity, or the
		// shared automation token as one identity.
		User:     user,
		CopyDirs: copyDirs,
		// A server with hidden rules (#2529): the copy's files hold what
		// the views leave out, so nothing may read them but the views.
		NoFileReaders: in.Hidden != nil || guests.hidden(),
		// DuckDB's spatial extension, for a statement in the copy's own
		// dialect that calls one of its ST_ functions (sql_spatial.go).
		Spatial: s.sqlSpatial(sess),
		ViewsFor: func(refs sqlsandbox.Refs) (string, error) {
			// The whole callback, refusals included, is the views_for
			// phase (#2504): it runs inside the worker's run, after
			// view_build stopped, where the tails step used to hide.
			viewsForStart := time.Now()
			defer func() { parent.ViewsFor += time.Since(viewsForStart) }()
			if s.sqlViewsForHook != nil {
				s.sqlViewsForHook()
			}
			// The tables of other servers the statement names (#3927) are
			// taken out of the parse here: everything below reads the
			// selected server's tables, as for a statement that names no
			// other server.
			var guestPlan sqlGuestPlan
			if guests != nil {
				guests.read = nil
				var uses []sqlGuestUse
				if refs, uses = sqlSplitGuestRefs(refs, guests); len(uses) > 0 {
					plan, refusal := sqlPlanGuests(uses, sqlMaxGuests, sqlChainLimit(memory), memory, sess)
					if refusal != nil {
						viewsRefusal = refusal
						return "", viewsRefusal
					}
					guestPlan = plan
				}
			}
			if why := since.refusal(in, refs); why != nil {
				viewsRefusal = why
				return "", viewsRefusal
			}
			sinceNote := since.note(in, refs, sess, tails != nil)
			if len(refs.Since) > 0 {
				tails = nil // sql_since.go says why
			}
			narrowed := in
			narrowed.OnlyViews = sqlWantedViews(in, refs)
			textPlan = nil
			var textGuards []sqlTextGuard
			waived = ""
			// relaxed says whether a refusal over how the copy computes or
			// prints a value is let past (sqlsandbox.Session.HeavyOnCopy),
			// noting the first; otherwise it is the statement's refusal.
			relaxed := func(msg string) bool {
				if !sess.HeavyOnCopy {
					viewsRefusal = &sqlStarRefusal{msg}
					return false
				}
				if waived == "" {
					waived = msg
				}
				return true
			}
			if sess.UnchangedWithin > 0 {
				// Before anything else: a statement that is not vouched for
				// is MySQL's, whatever its stars or its zone.
				if why := sqlNotVouched(ctx, narrowed, refs, unchanged); why != "" {
					viewsRefusal = &sqlChangedRefusal{why}
					return "", viewsRefusal
				}
			}
			// Refused before the views are installed (#1735): a chain this
			// long does not fit the worker's memory, and the statement
			// would fail there after reading for a while.
			limit := sqlChainLimit(memory)
			named := sqlNamedTables(in, refs)
			if readTables = named; narrowed.OnlyViews == nil {
				readTables = in.Baselines
			}
			// A hidden column is a column MySQL has and the view does not, so
			// a name the reader writes for it can bind to ANOTHER table's
			// column of that name (a join, a correlated subquery) and answer
			// other rows with no error, and a NATURAL JOIN pairs on fewer
			// columns (#2529). Refused before anything heavier runs. Where no
			// rebinding is possible the statement goes on, and DuckDB answers
			// as for a name that does not exist. The names are not secret
			// (the server's settings list them); the values are.
			if why := sqlHiddenNameRefusal(refs, append(slices.Clip(readTables), guestPlan.tables...)); why != "" {
				viewsRefusal = &sqlRefusal{http.StatusUnprocessableEntity, why}
				return "", viewsRefusal
			}
			// A table an update published as its last full read left it
			// (copy_uncaptured.go): MySQL answers under routing, and
			// elsewhere the copy does, saying so.
			maybeOld := readTables
			if known, ok := sqlTailTables(in, refs, narrowed.OnlyViews, named); ok {
				maybeOld = known // not the whole copy for a WITH that reads another
			}
			if why := s.copyMissesUncaptured(maybeOld); why != "" {
				if sess.StrictStar {
					viewsRefusal = &sqlChangedRefusal{why}
					return "", viewsRefusal
				}
				uncapturedNote = "This answer may hold old rows: " + why + "."
			}
			// The char(n) columns the PostgreSQL port took as read without
			// their padding are so in the snapshot this statement reads
			// (pg_trimmed.go). Before anything heavier: the source answers.
			if names := pgTrimmed(ctx); len(names) > 0 {
				if why := pgTrimmedMoved(names, readTables); why != "" {
					viewsRefusal = &sqlChangedRefusal{why}
					return "", viewsRefusal
				}
			}
			// Not over a statement whose tables the parse could not tell: it
			// would build a tail for every table of the copy. Which tables
			// get a tail is not which views are installed (#3043): see
			// sqlTailTables.
			tailTables, tailsKnown := sqlTailTables(in, refs, narrowed.OnlyViews, named)
			var missing, olderNote string
			switch {
			case prevCopy != nil:
				tailsStart := time.Now()
				var laid bool
				if tails != nil && tailsKnown {
					narrowed.Baselines, tailThrough, tailThroughID, laid = prevCopy.lay(tails, narrowed.Baselines, tailTables)
				}
				if !laid {
					viewsRefusal = &sqlChangedRefusal{"the snapshot before the newest is not the one its recent changes were published over"}
					return "", viewsRefusal
				}
				parent.Tails += time.Since(tailsStart)
				parent.TailsRan = true
				allTailed = tailsSayTheInstant(statement, true)
			case tails != nil && tailsKnown:
				if pc := s.statementPreviousCopy(ctx, tails, statement, in, tailTables); pc != nil {
					viewsRefusal = &sqlPreviousCopy{copy: pc}
					return "", viewsRefusal
				}
				tailsStart := time.Now()
				tails.waitUpdateOver(ctx, tailTables, s.sqlLimits.Timeout/2, s.freshWaitWillAct(ctx, b, tails, tailTables))
				waited := func(bool) {}
				if id, ok := tailsFor(ctx); ok {
					// Fresh mode's wait for the source (#2645), off unless
					// BINTRAIL_SQL_FRESH_WAIT is set. Its time counts as
					// the tails' step.
					waited = s.waitForSource(ctx, id, b, tails, tailTables)
				}
				narrowed.Baselines, tailThrough, tailThroughID, allTailed, missing = s.statementTailsFresh(ctx, tails, narrowed.Baselines, tailTables, freshTailsWait)
				waited(allTailed && missing == "")
				if missing == "" && allTailed && tailThroughID != 0 && tailThroughID < seenFloor(ctx) {
					// An earlier answer of the copy on this connection read
					// the index further than these tails do. Under routing
					// MySQL answers; on a connection that does not route these
					// tails do (still newer than the snapshot), saying so. A
					// PostgreSQL statement the port marked is refused as a
					// routed one (pgNoOlderTails, #3116).
					if sess.StrictStar || pgNoOlderTails(ctx) {
						missing = "the copy's newest version is older than an earlier answer of the copy on this connection"
					} else {
						olderNote = "Answered from captured changes older than an earlier answer of the copy on this connection: the copy's newest version is behind it."
					}
				}
				parent.Tails += time.Since(tailsStart)
				parent.TailsRan = true
				allTailed = tailsSayTheInstant(statement, allTailed)
			}
			if missing == "" && tails != nil && pgPortStatement(ctx) {
				// The PostgreSQL port's statement read without tails for
				// no reason a client is told (#3116): one now. With no
				// change captured yet, the reason says so (#3421).
				var holds func(context.Context) (bool, error)
				if src, ok := tails.src.(*pgTailSource); ok {
					holds = func(c context.Context) (bool, error) { return warningIndexHolds.holds(c, src.b.db) }
				}
				missing = pgTailsUnsaidReason(ctx, holds, tailsKnown, tailTables, readTables, allTailed, statement)
				// Nothing captured, and capture known to have indexed every
				// commit from each snapshot up to a moment it was caught up:
				// nothing is missing, nothing to say or refuse (#3566, #3547's
				// PostgreSQL side). Not known: the warning stays.
				if missing == pgNothingCapturedReason {
					if through, ok := s.pgNothingMissing(ctx, b, tails, tailTables); ok {
						missing, unchangedThrough = "", through
					}
				}
			}
			// The MySQL port's statement read without tails for the same
			// reasons (#3215): never refused for it, under routing or not,
			// but answered from the snapshot with the reason as its warning.
			var unsaid string
			if missing == "" && tails != nil {
				unsaid = mysqlTailsUnsaid(ctx, sess, tailsKnown, tailTables, readTables, allTailed, statement)
				// Not when the only tables without a tail are snapshots
				// that record no binlog position.
				if unsaid != "" && s.onlyUnanchoredKeepTails(ctx, tails, narrowed.Baselines, tailTables) {
					unsaid = ""
				}
				// With no change captured at all, its own reason.
				holds := func(c context.Context) (bool, error) { return warningIndexHolds.holds(c, b.db) }
				unsaid = mysqlTailsUnsaidReason(ctx, holds, unsaid)
				// Nothing captured, and capture known to be caught up with
				// nothing changed since the snapshot: nothing is missing,
				// nothing to say (#3547). Not known: the warning stays.
				if unsaid == mysqlNothingCapturedReason && s.mysqlNothingMissing(ctx, b, tails, tailTables) {
					unsaid = ""
				}
			}
			if missing != "" {
				if ctx.Err() != nil {
					// The client left, or the statement's time ran out,
					// while it waited: that, not a refusal MySQL would be
					// asked to answer for nobody.
					viewsRefusal = ctx.Err()
					return "", viewsRefusal
				}
				// Fresh mode never answers from the snapshot alone without
				// saying so. Under routing MySQL answers; on a connection
				// that does not route, the snapshot answers with the reason
				// as a warning.
				if sess.StrictStar || pgNeedTails(ctx) {
					viewsRefusal = &sqlChangedRefusal{"fresh mode: " + missing}
					return "", viewsRefusal
				}
				freshNote = freshSnapshotNote(missing, in.BaselineSnapshot)
			} else if unsaid != "" {
				freshNote = freshSnapshotNote(unsaid, in.BaselineSnapshot)
			} else if olderNote != "" {
				freshNote = olderNote
			}
			if uncapturedNote != "" {
				freshNote = uncapturedNote
			}
			if sinceNote != "" {
				freshNote = strings.TrimSpace(freshNote + " " + sinceNote)
			}
			// The server's lag limit (#2777), once the tables and their tails
			// are known and before anything heavier: a statement that reads
			// none of the copy's tables (the change log, a probe) is not held
			// to it.
			if lim, ok := behindLimitFrom(ctx); ok && len(readTables) > 0 {
				behind, why := s.statementBehindFor(ctx, b, lim.id, in, readTables, tailThrough, tailThroughID, allTailed)
				if why != "" || behind > lim.limit {
					viewsRefusal = &sqlBehindRefusal{behind: behind, limit: lim.limit, unknown: why}
					if ctx.Err() != nil {
						// The statement ended while its lag was read (the
						// client left, its time ran out): that, and not a
						// lag the reads it cut short could not tell, so the
						// port does not hand it to MySQL.
						viewsRefusal = ctx.Err()
					}
					return "", viewsRefusal
				}
			}
			if h := sqlChainTooHeavy(named, limit, sqlFileSize); h.Table != "" {
				viewsRefusal = &sqlRefusal{http.StatusUnprocessableEntity, sqlChainTooHeavyMessage(h, limit, memory)}
				*heavy = &sqlHeavyRun{tables: named, chain: h, limit: limit, newest: in.BaselineSnapshot}
				return "", viewsRefusal
			}
			if sess.StrictStar && refs.Natural {
				// A NATURAL JOIN pairs on every column its tables share by
				// name: it depends on their column SETS as a star does, with
				// no star in the statement. The copy holds no generated
				// column and holds the invisible ones, so over such a table
				// it would pair on other columns and return other ROWS. Every
				// table the statement reads has to have MySQL's set, not only
				// the joined ones: the parse does not say which is which.
				if table, why := sqlStarUnlikeMySQL(narrowed); table != "" {
					viewsRefusal = &sqlStarRefusal{fmt.Sprintf(
						"a NATURAL JOIN pairs on the columns its tables share, and %s does not have the columns MySQL has (%s), "+
							"so the copy does not answer it; write the join with ON or USING to read it here", table, why)}
					return "", viewsRefusal
				}
			}
			if sess.StrictStar {
				// A star returns what a view's column list says. Where that
				// is not what MySQL returns, a caller that asked for MySQL's
				// answer gets a refusal and sends the statement there (#2111).
				if msg := sqlStrictRefusalFor(in, narrowed, refs, statement, sess.Types); msg != "" {
					// An expensive statement is let past what is only how the
					// copy computes, never past what changes which table,
					// columns or names it reads (sqlStrictHeavyRefusalFor).
					if !sess.HeavyOnCopy {
						viewsRefusal = &sqlStarRefusal{msg}
						return "", viewsRefusal
					}
					if hard := sqlStrictHeavyRefusalFor(in, narrowed, refs, statement, sess.Types); hard != "" {
						viewsRefusal = &sqlStarRefusal{hard}
						return "", viewsRefusal
					}
					relaxed(msg)
				}
				if msg := sqlUnixTimeRefusalFor(narrowed, statement, sess.Types, sess.TimeZone); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				if msg := sqlNowRefusalFor(narrowed, statement, sess.Types, sess.TimeZone); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				if msg := sqlDateFunctionRefusalFor(narrowed, statement, sess.Types); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				if msg := sqlDateSubRefusalFor(narrowed, statement, sess.Types, sess.TimeZone); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				if msg := sqlTimestampDiffRefusalFor(narrowed, statement, sess.Types, sess.TimeZone); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				if msg := sqlAvgRefusalFor(narrowed, statement, sess.Types); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				// The text the statement compares (#2533): refused here
				// when no value could make the copy's answer MySQL's,
				// guarded at the end of the script when the values decide.
				msg, guards := sqlTextCheck(narrowed, refs)
				if msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
				// The guards run for an expensive statement too: they cost a
				// scan, and an answer they let through is MySQL's, which
				// heavy_on_copy must not count as one that may differ. Written
				// at the end of the script, over the views as generated.
				textGuards = guards
			}
			// What the MySQL port sends is read as MySQL's text (#2829).
			// Under routing a statement the copy cannot print as MySQL is
			// MySQL's (after the routed refusals, so a FLOAT column keeps its
			// own reason there); without routing the copy answers and says so.
			printNote = ""
			switch {
			case sess.StrictStar:
				if msg := sqlFixedPrintRefusalFor(narrowed, statement); msg != "" && !relaxed(msg) {
					return "", viewsRefusal
				}
			case sess.MySQLText:
				printNote = sqlFixedPrintNote(narrowed)
			}
			if sess.TimeZone != "" {
				// A session zone other than UTC: every DATETIME the statement
				// can read must be the wall clock MySQL holds, or it would be
				// shifted by the zone (views.BaselineTable.Datetimes). The
				// copy of a PostgreSQL source has no DATETIME: it reads each
				// column as the type the table declares, a timestamp
				// without time zone as a wall clock already (#2769).
				if !sess.PostgresRules {
					tables, unknown := sqlWallClockDatetimes(narrowed)
					if unknown != "" {
						viewsRefusal = &sqlRefusal{http.StatusConflict, fmt.Sprintf(
							"the session time zone (SET time_zone) cannot be applied to %s: that table's column types are not available "+
								"(its snapshot does not record them, or they could not be read just now: DBTrail's log says), "+
								"so a DATETIME cannot be told from a TIMESTAMP; SET time_zone = 'UTC' to read it", unknown)}
						return "", viewsRefusal
					}
					narrowed.Baselines = tables
				}
				narrowed.NonUTCSession = true
			}
			// For each table the statement reads, find where the dead rows
			// of the one pair it is read through lie (#2478): none, or all
			// in one stretch of at most half the base. The base outside
			// them is then read without the dead-row join. Here and not
			// where the input is built, which also serves checks that
			// render no view.
			markReadTableDeadRows(narrowed.Baselines, readTables)
			dateScales = sqlDateScales(narrowed, refs, sess.StrictStar, sess.MySQLClock)
			if sess.TrimPadded {
				narrowed.Baselines = views.WithPaddingTrimmed(narrowed.Baselines)
			}
			script := views.Generate(narrowed) + sqlUsedSchema(in, narrowed.OnlyViews, schema) + guestPlan.script
			// The text checks, but for what the memo already knows of
			// these files (#3643).
			var textDecline string
			textPlan, textDecline = s.sqlTextMemo.plan(narrowed, script, textGuards, sess.PostgresRules)
			viewsSQL = script + textDecline
			if pgStartOnly(ctx) && parent.TailsRan && len(readTables) > 0 {
				// The PostgreSQL port asked only for the statement's
				// recent changes to be started (#3923): they are, nothing
				// refused it, and it is not run. Last, so every refusal
				// above is the one a run would have got. Not where the
				// tails' step did not run (fast mode, a statement whose
				// tables the parse could not tell): nothing was started,
				// and the statement runs, as before.
				viewsRefusal = errSQLStartedOnly
				return "", viewsRefusal
			}
			if guests != nil {
				guests.read = guestPlan.read
			}
			return viewsSQL, nil
		},
		SQL:     statement,
		Schema:  schema,
		Session: sess,
		Limits: sqlsandbox.Limits{MaxRows: maxRows, MemoryLimit: memory,
			MaxResultBytes: s.sqlResultMemoryBytes(sess), SpoolMaxBytes: sqlResultFileBytes(sess)},
	}
	if hold != nil {
		job.KeepSlot = func(err error) bool {
			if viewsRefusal != nil {
				err = viewsRefusal
			}
			slotKept = hold.wants(err)
			return slotKept
		}
	}
	ran = true
	res, err := slot.Run(ctx, job)
	if viewsRefusal == nil {
		// What the text checks found, for the next statement over the
		// same files (#3643). A statement that read files its checks did
		// not ends declined, and what it returned is dropped.
		//
		// The slot is not asked about that decline (Job.KeepSlot): a run
		// that ends with no error has given its slot back already, so a
		// statement that runs again on the newest copy (runSQLVouched)
		// waits for one in line.
		res, err = sqlTextDeclinedRun(res, err, s.sqlTextMemo.record(textPlan, err))
	}
	if err != nil {
		if viewsRefusal != nil {
			if *heavy != nil {
				// After Run, so the callback's own clocks are complete.
				(*heavy).phases = parent
			}
			var prev *sqlPreviousCopy
			if errors.As(viewsRefusal, &prev) {
				prev.phases = parent
			}
			return sqlOutcome{}, viewsRefusal
		}
		var qerr *sqlsandbox.QueryError
		if errors.As(err, &qerr) && sqlEventsMissing.MatchString(qerr.Message) {
			// The statement really read events, which was not installed:
			// say why, not DuckDB's "does not exist".
			switch {
			case eventsInS3:
				return sqlOutcome{}, &sqlRefusal{http.StatusUnprocessableEntity, sqlEventsInS3Message}
			case in.ArchiveDiscoveryFailed:
				// Where the change log lives could not be read at all
				// (#2078): nothing here knows whether events exists.
				return sqlOutcome{}, &sqlRefusal{http.StatusBadGateway, sqlEventsLookupFailedMessage}
			}
		}
		if in.Hidden != nil && qerr != nil && sqlHiddenNameMissing.MatchString(qerr.Message) {
			// A copy, so what the sandbox says beside the text is kept.
			hinted := *qerr
			hinted.Message = qerr.Message + sqlHiddenHint
			return sqlOutcome{}, &hinted
		}
		if sqlKeptFilesGone(in.Baselines) {
			return sqlOutcome{}, &sqlKeptGone{err}
		}
		return sqlOutcome{}, sqlWithMemoryHint(err, memory)
	}
	// The measurement #2026 asks for, per statement, at debug so a run under
	// load can be read back from the log.
	// The result is in hand: the wall stops here, before the log line and
	// the histogram, which are the instrument's own cost, not the
	// statement's.
	if first != nil {
		parent.add(*first)
	}
	parent.Wall = time.Since(wallStart)
	// The text checks (#3643): left out as remembered, raised without a
	// read, read.
	textSkipped, textForced, textRun := textPlan.counts()
	slog.Debug("console: sql statement phases", "user", user, "events", sqlMentionsEvents(statement),
		"views_sql_bytes", len(viewsSQL), "phases_ms", sqlPhasesMS(parent, res.Phases),
		"text_checks_skipped", textSkipped, "text_checks_forced", textForced, "text_checks_run", textRun)
	for phase, d := range sqlPhases(parent, res.Phases) {
		observe.ObserveSQLStatementPhase(phase, d)
	}
	readFrom, readFromOK := copyReadFrom(in, readTables)
	if !allTailed || tailThrough.IsZero() {
		s.notePGSnapshotThrough(ctx, b, readTables)
	}
	res.DateScales = dateScales
	res.Waived = waived
	return sqlOutcome{Result: res, CopyUpdatedAt: copyUpdatedAt, Phases: parent,
		ReadFrom: readFrom, ReadFromOK: readFromOK, TailThrough: tailThrough, TailThroughID: tailThroughID, AllTailed: allTailed, UnchangedThrough: unchangedThrough,
		ReadCopyTables: len(readTables) > 0, PrintNote: printNote, OlderCopyNote: freshNote, UncapturedNote: uncapturedNote}, nil
}

// sqlPinSnapshot keeps the snapshot a statement's views read from the
// cleanup until the returned function is called, and no longer than a
// statement can last; nil when the input names no snapshot.
func sqlPinSnapshot(in views.Input) func() {
	if in.BaselineSnapshot.IsZero() || in.BaselineSource == "" {
		return nil
	}
	return baseline.PinSnapshot(in.BaselineSource, reconstruct.SnapshotDirName(in.BaselineSnapshot), "a SQL statement", sqlPinLimit)
}

// sqlWantedViews decides which of the copy's views a statement needs, from
// the relations the worker's parse of it names (#2029). nil means every view,
// and it is the answer whenever the set is not certain: a statement that can
// depend on what it does not name (Refs.Unsure), and a name that matches no
// view and no WITH of the statement, which is a system table, another
// catalog, or a typo: DuckDB's "Did you mean" is computed from the catalog,
// so a typo answered out of a narrowed one would suggest the wrong thing.
// An extra view costs about half a millisecond; a missing one turns a
// working statement into "does not exist". The worker has already left out
// the references a WITH in scope binds (sqlsandbox.Refs).
//
// Names compare the way DuckDB compares them (ASCII case only). A name
// without a schema matches that view in every schema, not only the one the
// search path would pick: following DuckDB's resolution here could only
// leave out the view it picks.
func sqlWantedViews(in views.Input, refs sqlsandbox.Refs) views.ViewSet {
	if refs.Unsure {
		return nil
	}
	names := in.ViewNames()
	want := views.ViewSet{}
	for _, r := range refs.Tables {
		catalog, schema, name := sqlFoldName(r.Catalog), sqlFoldName(r.Schema), sqlFoldName(r.Name)
		if catalog != "" && catalog != "memory" {
			return nil // the worker's DuckDB has one catalog, memory
		}
		matched := false
		for _, n := range names {
			if sqlFoldName(n.View) == name && (schema == "" || sqlFoldName(n.Schema) == schema) {
				want[n.Key] = true
				matched = true
			}
		}
		if !matched {
			return nil
		}
	}
	return want
}

// sqlUsedSchema keeps the port's USE working on a narrowed script: the worker
// applies a schema only if the views created it, so `USE shop` followed by a
// statement that names no view of shop (SELECT current_schema()) would
// otherwise fall back to main and say the schema does not exist. Returns the
// statement creating that schema, spelled as the copy spells it, when the
// copy has it; IF NOT EXISTS makes it a no-op when a wanted view already
// created it. A schema the copy does not have stays missing, and gets the
// worker's hint.
func sqlUsedSchema(in views.Input, wanted views.ViewSet, schema string) string {
	if schema == "" || wanted == nil {
		return ""
	}
	for _, n := range in.ViewNames() {
		if sqlFoldName(n.Schema) == sqlFoldName(schema) {
			return "\nCREATE SCHEMA IF NOT EXISTS " + sqlQuoteIdent(n.Schema) + ";\n"
		}
	}
	return ""
}

// sqlWallClockDatetimes returns in's tables with every one this render will
// define marked to read its DATETIME columns as wall clocks, for a statement
// run under a session time zone other than UTC. unknown names the first such
// table whose column types the copy does not record (a snapshot older than
// the embedded CREATE TABLE, a PostgreSQL source): its DATETIME columns
// cannot be found, so the caller refuses instead of printing them shifted.
// The slice is a copy: in is shared with the caller's other uses.
func sqlWallClockDatetimes(in views.Input) (tables []views.BaselineTable, unknown string) {
	selected := map[string]bool{}
	for _, t := range in.SelectedBaselines() {
		selected[t.Path] = true
	}
	tables = slices.Clone(in.Baselines)
	for i := range tables {
		if !selected[tables[i].Path] {
			continue
		}
		if !tables[i].SchemaKnown {
			return nil, tables[i].Schema + "." + tables[i].Table
		}
		tables[i].WallClockDatetimes = true
	}
	return tables, ""
}

// sqlStarRefusal is the copy declining a statement under
// sqlsandbox.Session.StrictStar: what it would return for a star, or for a
// name (#2123), is not what MySQL returns. Its own type, apart from sqlRefusal, because it is about the
// statement's shape and not about the copy: the port answers it as a
// statement it does not take, without a warning per statement, and read
// routing sends the statement to MySQL.
type sqlStarRefusal struct{ Message string }

// sqlChangedRefusal is runSQLVouched's refusal for a session that asked for
// an answer only over tables unchanged since their snapshot
// (sqlsandbox.Session.UnchangedWithin, #2085): Message says what changed, or
// why nobody can say. The port turns it into a
// sqlsandbox.MayHaveChangedError.
type sqlChangedRefusal struct{ Message string }

func (e *sqlChangedRefusal) Error() string { return e.Message }

// errSQLStartedOnly ends a statement marked WithPGStartOnly where it would
// have run: SQLOnCopy.Run gives it as sqlsandbox.ErrStartedOnly.
var errSQLStartedOnly = errors.New("sql: the statement's recent changes were started and the statement was not run")

// sqlNotVouched says why a statement's answer on the copy cannot be vouched
// for as the source's, or "": narrowed is the views input the statement will
// run over and refs what the worker's parse of it names. The tables asked
// about are the ones narrowed renders, so the question and the answer read
// the same files. A statement whose tables are not certain is never vouched
// for: one that may read what it does not name (every view is installed
// then), and one that reads the change history, which grows with every
// event.
func sqlNotVouched(ctx context.Context, narrowed views.Input, refs sqlsandbox.Refs, unchanged sqlUnchanged) string {
	switch {
	case unchanged == nil:
		return "nothing here can tell whether the statement's tables changed since their snapshot"
	case refs.Unsure || narrowed.OnlyViews == nil:
		return "the statement may read tables it does not name"
	case narrowed.RendersEventsView():
		return "the statement reads the change history, which is never as of the snapshot"
	}
	return unchanged(ctx, narrowed.SelectedBaselines())
}

func (e *sqlStarRefusal) Error() string { return e.Message }

// sqlStarRefusalFor says why the copy must not answer a statement's stars as
// MySQL would, or "" when it can. in is every view of the copy, narrowed the
// ones the statement reads.
//
// The tables that count are the ones a star expands (sqlsandbox.Refs.
// StarTables), and nothing else the statement reads: `SELECT l.*, g.id FROM
// lines l JOIN gen g` expands lines alone. Three things widen that back to
// every table the statement reads, because then the walk was not certain: a
// star it could not attribute (Refs.Star), a statement it could not read
// (Refs.Unsure), and a star table that matches no view of the copy.
func sqlStarRefusalFor(in, narrowed views.Input, refs sqlsandbox.Refs) string {
	const namedJoin = "a star over a join with USING or NATURAL returns its columns in another order than MySQL, " +
		"which puts the join's columns first; name the columns to read it here"
	uncertain := refs.Star || refs.Unsure
	if refs.StarNamedJoin || (uncertain && refs.NamedJoin) {
		return namedJoin
	}
	over := narrowed
	if !uncertain {
		if len(refs.StarTables) == 0 {
			return ""
		}
		if want := sqlWantedViews(in, sqlsandbox.Refs{Tables: refs.StarTables}); want != nil {
			over = in
			over.OnlyViews = want
		}
	}
	if table, why := sqlStarUnlikeMySQL(over); table != "" {
		return fmt.Sprintf("SELECT * on %s would not return the columns MySQL returns (%s), so the copy does not answer a statement "+
			"with a star over it; name the columns to read it here", table, why)
	}
	return ""
}

// sqlStrictRefusalFor is every reason the copy declines a statement a caller
// wants MySQL's answer to (sqlsandbox.Session.StrictStar), apart from the
// NATURAL JOIN one, or "" when the copy may answer:
//
//   - two tables the statement may read differ only by letter case. They are
//     one name on the copy, so the statement would read the one that kept the
//     name, whichever the source reads (views.Input.SelectedCaseTwin);
//   - a star returns other columns than MySQL's (sqlStarRefusalFor, #2111);
//   - a name could bind to something else (sqlNamesRefusalFor, #2123);
//   - a date, time or year column is used where the copy's type for it
//     answers differently (sqlTypesRefusalFor, #2133);
//   - an aggregate over DISTINCT text (sqlDistinctRefusalFor, #2532), or a
//     ROUND of something not known to be exact (sqlRoundRefusalFor, #2641);
//   - a FLOAT column is read at all (sqlFloatRefusalFor, #2827);
//   - an UNSIGNED whole-number column is in arithmetic
//     (sqlUnsignedRefusalFor, #2848);
//   - a binary column's value is turned into text, or a BIT column is
//     compared with something else, or returned through a call
//     (sqlBinaryTextRefusalFor, #3741, #3802, #3816);
//   - a column's name stands right before a string, which the copy reads
//     as a constant of a type called that (sqlWordsRefusalFor, #2131).
//
// types is sqlsandbox.Session.Types.
func sqlStrictRefusalFor(in, narrowed views.Input, refs sqlsandbox.Refs, statement string, types sqlsandbox.ColumnTypes) string {
	if table, twin := narrowed.SelectedCaseTwin(); table != "" {
		return fmt.Sprintf("the copy does not answer this statement: %s and %s differ only by letter case, "+
			"which the copy does not tell apart, so it could read the other table", table, twin)
	}
	if msg := sqlStarRefusalFor(in, narrowed, refs); msg != "" {
		return msg
	}
	if msg := sqlNamesRefusalFor(narrowed, statement); msg != "" {
		return msg
	}
	if msg := sqlTypesRefusalFor(narrowed, refs, types); msg != "" {
		return msg
	}
	if msg := sqlDistinctRefusalFor(narrowed, statement, types); msg != "" {
		return msg
	}
	if msg := sqlRoundRefusalFor(narrowed, statement, types); msg != "" {
		return msg
	}
	if msg := sqlLengthRefusalFor(narrowed, statement, types); msg != "" {
		return msg
	}
	if msg := sqlFloatRefusalFor(narrowed, refs, types); msg != "" {
		return msg
	}
	if msg := sqlUnsignedRefusalFor(narrowed, refs, types); msg != "" {
		return msg
	}
	if msg := sqlBinaryILikeRefusalFor(narrowed, statement, types); msg != "" {
		return msg
	}
	if msg := sqlBinaryTextRefusalFor(narrowed, refs); msg != "" {
		return msg
	}
	return sqlWordsRefusalFor(narrowed, types)
}

// sqlStrictHeavyRefusalFor is the part of sqlStrictRefusalFor an expensive
// routed statement is still held to (sqlsandbox.Session.HeavyOnCopy): what
// changes which table it reads (a twin by letter case), which columns a
// star returns, what a name it writes means on the copy, and a name the
// copy would read as a type. Each is another question on the copy, not
// another computation of the same one. And an AVG of arithmetic on dates,
// which the copy averages as days (#3388). And a binary column turned into
// text (#3741): the copy's answer is not another rounding or another order,
// it is other bytes, with nothing in it that says so. And a BIT column
// compared with something else (#3802), which picks other rows, or returned
// through a call or a sorted DISTINCT (#3816), where the source may return
// its number.
func sqlStrictHeavyRefusalFor(in, narrowed views.Input, refs sqlsandbox.Refs, statement string, types sqlsandbox.ColumnTypes) string {
	if table, twin := narrowed.SelectedCaseTwin(); table != "" {
		return fmt.Sprintf("the copy does not answer this statement: %s and %s differ only by letter case, "+
			"which the copy does not tell apart, so it could read the other table", table, twin)
	}
	if msg := sqlStarRefusalFor(in, narrowed, refs); msg != "" {
		return msg
	}
	if msg := sqlNamesRefusalFor(narrowed, statement); msg != "" {
		return msg
	}
	if msg := sqlAvgDateRefusalFor(narrowed, types); msg != "" {
		return msg
	}
	if msg := sqlBinaryTextRefusalFor(narrowed, refs); msg != "" {
		return msg
	}
	return sqlWordsRefusalFor(narrowed, types)
}

// ilikeWord is ILIKE as a word, wherever it is in the statement, a quoted
// name glued to it included ("code"ILIKE, which is how the copy is sent
// `code`LIKE). Inside a string literal or as a quoted name of its own it
// costs a refusal, never a wrong answer.
var ilikeWord = regexp.MustCompile(`(?i)(^|[^.\w])ilike\b`)

// sqlBinaryILikeRefusalFor says why the copy must not answer a routed
// statement with ILIKE over a table with a _bin text column, or "" when it
// can. The routing layer writes LIKE as ILIKE for a server whose LIKE switch
// is on (readrouter.CopyOptions), since MySQL compares LIKE without case
// under its default collations. A _bin column it compares with case, and the
// copy's ILIKE ignores the byte collation the column's view gives it
// (views.BaselineTable.BinaryText): 'AB1' would match 'ab%' on the copy
// alone. Which column the ILIKE reads is not followed: a table with any such
// column keeps the statement on MySQL. types is nil where the copy answers
// alone, and ILIKE there is the client's own.
func sqlBinaryILikeRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes) string {
	if types == nil || !ilikeWord.MatchString(statement) {
		return ""
	}
	for _, t := range narrowed.SelectedBaselines() {
		if len(t.BinaryText) > 0 {
			return fmt.Sprintf("the copy does not answer this statement: %s.%s has a column MySQL compares with case (%s), "+
				"and LIKE would ignore it on the copy", t.Schema, t.Table, t.BinaryText[0])
		}
	}
	return ""
}

// sqlDistinctRefusalFor says why the copy must not answer a statement because
// of an aggregate over DISTINCT values, or "" when it can (#2532). The
// copy's collation does not reach DISTINCT inside an aggregate, so over text
// it counts 'Paid' and 'paid' as two values where MySQL counts one; over a
// whole or exact number both count the same. The rule is the routing layer's
// (readrouter.DistinctVeto, asked through types), over every table's columns
// split by type from its snapshot's table definition. With no reading of the
// statement to ask (types is nil) the copy does not answer a statement that
// holds the word DISTINCT anywhere: not known is never "nothing to find".
func sqlDistinctRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes) string {
	why := ""
	switch {
	case types == nil && strings.Contains(strings.ToLower(statement), "distinct"):
		why = "the statement could not be searched for an aggregate over DISTINCT values"
	case types != nil:
		var safe, other []string
		for _, t := range narrowed.SelectedBaselines() {
			safe, other = append(safe, t.DistinctSafe...), append(other, t.DistinctOther...)
		}
		why = types.DistinctVeto(safe, other)
	}
	if why == "" {
		return ""
	}
	return "the copy does not answer this statement: " + why
}

// sqlRoundRefusalFor says why the copy must not answer a statement because of
// a ROUND call, or "" when it can (#2641). Over a FLOAT or a DOUBLE MySQL
// rounds a half to even and the copy away from zero (ROUND(2.5e0) is 2 on
// MySQL and 3 on the copy); over a whole number or an exact DECIMAL both
// agree. The rule is the routing layer's (readrouter.RoundVeto, asked through
// types), over the same split of every table's columns DISTINCT uses. With
// no reading of the statement (types is nil) the copy does not answer a
// statement that holds the word ROUND anywhere: not known is never "nothing
// to find".
func sqlRoundRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes) string {
	why := ""
	switch {
	case types == nil && strings.Contains(strings.ToLower(statement), "round"):
		why = "the statement could not be searched for ROUND"
	case types != nil:
		var safe, other []string
		unknown := false
		for _, t := range narrowed.SelectedBaselines() {
			unknown = unknown || !t.SchemaKnown
			safe, other = append(safe, t.DistinctSafe...), append(other, t.DistinctOther...)
		}
		if unknown {
			// A table whose column types are not known can hold a DOUBLE
			// under any name: no column is known to be exact. A number
			// written in the statement still is.
			safe = nil
		}
		why = types.RoundVeto(safe, other)
	}
	if why == "" {
		return ""
	}
	return "the copy does not answer this statement: " + why
}

// lengthWord is a call of one of the length functions anywhere in a
// statement's Shape (each name ends with LENGTH), for a statement that could
// not be read (sqlLengthRefusalFor). It is matched against the Shape and not
// the raw text: there comments are blanked, so LENGTH/**/(c) and a name
// split from its parenthesis by a -- or # comment are the calls the rewriter
// takes them for. A string is blanked too, which only spares a refusal.
var lengthWord = regexp.MustCompile(`(?i)length[\s\v"` + "`" + `]*\(`)

// blankCommentsAndStrings is the statement with every comment (/* */, -- and
// #) and every single-quoted string replaced by spaces, for the one search
// that has no reading of the statement (sqlLengthRefusalFor). The console
// cannot import the routing package (its read layer must not link a capture
// library), so this is the small part of its Shape the search needs. A name
// quoted with a backtick or a double quote is kept as written. An
// unterminated comment or string blanks to the end: over-blanking can only
// hide a call that MySQL does not run either.
func blankCommentsAndStrings(s string) string {
	b := []byte(s)
	blank := func(from, to int) {
		for i := from; i < to && i < len(b); i++ {
			if b[i] != '\n' {
				b[i] = ' '
			}
		}
	}
	for i := 0; i < len(b); {
		switch {
		case b[i] == '/' && i+1 < len(b) && b[i+1] == '*':
			end := strings.Index(string(b[i+2:]), "*/")
			to := len(b)
			if end >= 0 {
				to = i + 2 + end + 2
			}
			blank(i, to)
			i = to
		case b[i] == '#' || b[i] == '-' && i+1 < len(b) && b[i+1] == '-' && (i+2 >= len(b) || b[i+2] == ' ' || b[i+2] == '\t' || b[i+2] == '\n' || b[i+2] == '\r'):
			to := i
			for to < len(b) && b[to] != '\n' {
				to++
			}
			blank(i, to)
			i = to
		case b[i] == '\'':
			to := i + 1
			for to < len(b) {
				if b[to] == '\\' {
					to += 2
					continue
				}
				if b[to] == '\'' {
					if to+1 < len(b) && b[to+1] == '\'' {
						to += 2
						continue
					}
					to++
					break
				}
				to++
			}
			if to > len(b) {
				to = len(b)
			}
			blank(i, to)
			i = to
		case b[i] == '`' || b[i] == '"':
			q := b[i]
			i++
			for i < len(b) && b[i] != q {
				i++
			}
			i++
		default:
			i++
		}
	}
	return string(b)
}

// sqlLengthRefusalFor says why the copy must not answer a statement because of
// a LENGTH, OCTET_LENGTH, BIT_LENGTH, CHAR_LENGTH or CHARACTER_LENGTH call, or
// "" when it can (#2918). MySQL counts the bytes of a text in its column's
// character set, the copy those of the UTF-8 it holds: over a latin1 column
// 'é' is 1 on MySQL and 2 on the copy. The rule is the routing layer's
// (readrouter.LengthVeto, asked through types), over every table's columns
// split by character set from its snapshot's table definition. A table whose
// column types are not known can hold any text under any name: no column is
// safe then. With no reading of the statement (types is nil) the copy does
// not answer a statement with such a call: not known is never "nothing to
// find".
func sqlLengthRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes) string {
	why := ""
	switch {
	case types == nil && lengthWord.MatchString(blankCommentsAndStrings(statement)):
		why = "the statement could not be searched for its LENGTH and CHAR_LENGTH calls"
	case types != nil:
		var safe, other []string
		unknown := false
		for _, t := range narrowed.SelectedBaselines() {
			unknown = unknown || !t.SchemaKnown
			safe, other = append(safe, t.LengthSafe...), append(other, t.LengthOther...)
		}
		if unknown {
			safe = nil
		}
		why = types.LengthVeto(safe, other)
	}
	if why == "" {
		return ""
	}
	return "the copy does not answer this statement: " + why
}

// sqlFloatRefusalFor says why the copy must not answer a statement because it
// reads a FLOAT column, or "" when it can (#2827). MySQL compares and
// computes a FLOAT as a double, the copy as a float: WHERE f = 3.14 finds no
// row on MySQL and the row on the copy, f * 2 is a double on one and a float
// on the other. The rule is the routing layer's (readrouter.FloatVeto, asked
// through types), over every table's FLOAT columns from its snapshot's
// table definition; a table without one never gets here (sqlNamesRefusalFor
// refuses it first). With no reading of the statement (types is nil), a
// statement over a table with a FLOAT column is refused: not known is never
// "nothing to find".
func sqlFloatRefusalFor(narrowed views.Input, refs sqlsandbox.Refs, types sqlsandbox.ColumnTypes) string {
	var floats, tables []string
	for _, t := range narrowed.SelectedBaselines() {
		if len(t.Float) == 0 {
			continue
		}
		floats = append(floats, t.Float...)
		if len(tables) < 3 {
			tables = append(tables, t.Schema+"."+t.Table)
		}
	}
	if len(floats) == 0 {
		return ""
	}
	why := "the statement could not be searched for its FLOAT columns"
	if types != nil {
		// A NATURAL JOIN compares the columns two tables share without
		// naming them: a FLOAT against a DECIMAL of the same name is
		// compared as a double on MySQL and as a float on the copy.
		why = types.FloatVeto(floats, refs.Star || refs.StarNamedJoin || len(refs.StarTables) > 0 || refs.Natural)
	}
	if why == "" {
		return ""
	}
	return fmt.Sprintf("the copy does not answer this statement: it reads a FLOAT column of %s (%s)", strings.Join(tables, ", "), why)
}

// sqlBinaryTextRefusalFor says why the copy must not answer a statement
// because it turns the value of a binary column into text, or "" when it can
// (#3741): CONCAT(b, 'x'), CAST(b AS CHAR) and the others of
// sqlsandbox.BinaryUse, over a BLOB, BINARY, VARBINARY, BIT or spatial column.
// MySQL uses the bytes; the copy writes \x00 for each one that is not
// printable. And HEX of a BIT, which MySQL prints as a number. And a BIT
// column compared with anything but itself (#3802): MySQL compares it as a
// number, and a string beside it as one too, so b'0' = 'a' holds there, and
// the copy compares the bytes it holds. And a BIT column returned through a
// MIN, a MAX, a window function, COALESCE, IFNULL, IF, a CASE or a subquery,
// or by a SELECT DISTINCT with an ORDER BY (#3816): the source returns its
// number there in some plans and its bytes in others, which the parse does
// not tell apart, and the copy always the bytes. Read from the parse, so it needs no
// reading of the statement's text. A table whose column types are not known
// never gets here (sqlNamesRefusalFor refuses it first).
func sqlBinaryTextRefusalFor(narrowed views.Input, refs sqlsandbox.Refs) string {
	const refuse = "the copy does not answer this statement: "
	var binary, bit []string
	for _, t := range narrowed.SelectedBaselines() {
		binary = append(binary, t.Binary...)
		bit = append(bit, t.Bit...)
	}
	stars := refs.Star || refs.StarNamedJoin || len(refs.StarTables) > 0
	if name, ok := refs.Binary.Reads(binary, false, stars); ok {
		what := "bytes (the binary column " + name + ")"
		if name == "" {
			what = "bytes (the result of UNHEX, FROM_BASE64 or a cast to BINARY)"
		}
		return refuse + "CONCAT, CONCAT_WS, LEAST, GREATEST or a CAST takes " + what +
			", which MySQL uses as they are and the copy writes as text, \\x00 for a byte that is not printable"
	}
	if name, ok := refs.Binary.Reads(bit, true, stars); ok {
		return refuse + "HEX takes the BIT column " + name + ", which MySQL prints as a number and the copy as the bytes it holds"
	}
	if name, ok := refs.ComparesBit(bit, sqlSingleBitColumns(narrowed)); ok {
		return refuse + "the BIT column " + name + " is compared with something that is not that same column, or shares a column of a " +
			"UNION with it: MySQL reads the BIT as a number there, and a string beside it as one too, and the copy compares the bytes it holds"
	}
	if name, ok := refs.ReturnsBit(bit); ok {
		return refuse + "the value of the BIT column " + name + " is returned through MIN, MAX, a window function, COALESCE, IFNULL, IF, a CASE " +
			"or a subquery, or by a SELECT DISTINCT with an ORDER BY: MySQL and MariaDB return its number there in some plans (2049) " +
			"and the copy the bytes it holds"
	}
	return ""
}

// sqlSingleBitColumns are the BIT columns of the tables a statement reads
// that are one column: no other column of those tables has the name, in any
// case. None when a table's column names are not known.
func sqlSingleBitColumns(narrowed views.Input) []string {
	named := map[string]int{}
	var bit []string
	for _, t := range narrowed.SelectedBaselines() {
		if len(t.Columns) == 0 {
			// Its names are not known: any of them may be a BIT column's.
			return nil
		}
		for _, c := range t.Columns {
			named[strings.ToLower(c)]++
		}
		bit = append(bit, t.Bit...)
	}
	return slices.DeleteFunc(bit, func(c string) bool { return named[strings.ToLower(c)] != 1 })
}

// sqlUnsignedRefusalFor says why the copy must not answer a statement because
// it does arithmetic on an UNSIGNED whole-number column, or "" when it can
// (#2848). MySQL computes b - u over a BIGINT and a BIGINT UNSIGNED as a
// BIGINT UNSIGNED and refuses a negative result with error 1690; the copy
// answers a 128-bit integer, and ui - 4 over an INT UNSIGNED holding 3 is -1
// there. The rule is the routing layer's (readrouter.UnsignedVeto, asked
// through types), over every table's UNSIGNED TINYINT to BIGINT columns from
// its snapshot's table definition; a table without one never gets here
// (sqlNamesRefusalFor refuses it first). With no reading of the statement
// (types is nil), a statement over a table with such a column is refused:
// not known is never "nothing to find".
func sqlUnsignedRefusalFor(narrowed views.Input, refs sqlsandbox.Refs, types sqlsandbox.ColumnTypes) string {
	var unsigned, tables []string
	for _, t := range narrowed.SelectedBaselines() {
		if len(t.Unsigned) == 0 {
			continue
		}
		unsigned = append(unsigned, t.Unsigned...)
		if len(tables) < 3 {
			tables = append(tables, t.Schema+"."+t.Table)
		}
	}
	if len(unsigned) == 0 {
		return ""
	}
	why := "the statement could not be searched for arithmetic on its UNSIGNED columns"
	if types != nil {
		why = types.UnsignedVeto(unsigned, refs.Star || refs.StarNamedJoin || len(refs.StarTables) > 0)
	}
	if why == "" {
		return ""
	}
	return fmt.Sprintf("the copy does not answer this statement: it may do arithmetic on an UNSIGNED whole-number column of %s (%s)", strings.Join(tables, ", "), why)
}

// sqlFixedPrintRefusalFor says why the copy must not answer a routed
// statement because it may print a FLOAT or DOUBLE column MySQL prints with
// fixed decimals or zero padding (baseline.FixedPrintColumns, #2829), or ""
// when it may answer. 0.1 in a DOUBLE(10,2) is 0.10 on MySQL, and the copy's
// answer, a plain DOUBLE, would print 0.1. The statement then goes to MySQL.
//
// The search is the statement's raw text, and it errs toward refusing: a
// name counts wherever it stands, inside a string or a quoted name too, up
// to letter case; a name that is not made of word characters counts as a
// piece of text anywhere. A star counts unless it is COUNT(*), and so do the
// word TABLE (MySQL's TABLE t) and a statement with no SELECT in it: each
// can print every column without its name. A refusal is never a wrong
// answer: MySQL answers.
func sqlFixedPrintRefusalFor(narrowed views.Input, statement string) string {
	low := strings.ToLower(statement)
	for _, t := range narrowed.SelectedBaselines() {
		for _, name := range t.FixedPrint {
			if containsName(low, strings.ToLower(name)) {
				return fmt.Sprintf("the copy does not answer this statement: it names %s of %s.%s, which MySQL prints with fixed decimals "+
					"or zero padding as the column is declared, and the copy cannot print as MySQL does", name, t.Schema, t.Table)
			}
		}
		if len(t.FixedPrint) > 0 && mayPrintEveryColumn(low) {
			return fmt.Sprintf("the copy does not answer this statement: it may print every column of %s.%s, and %s is a column MySQL prints "+
				"with fixed decimals or zero padding as it is declared, which the copy cannot print as MySQL does", t.Schema, t.Table, t.FixedPrint[0])
		}
	}
	return ""
}

// sqlFixedPrintNote is the warning the MySQL port without routing sends with
// an answer over a table that has a FLOAT or DOUBLE column MySQL prints with
// fixed decimals or zero padding (#2829), or "" when no table read has one.
// It is said for every statement over such a table, whether or not the
// statement prints the column: the copy's dialect reaches a column in more
// ways than a search of the text can tell (FROM t first, COLUMNS('re'), a
// list of column aliases, the row as a STRUCT), so the table is the only
// sure test.
func sqlFixedPrintNote(narrowed views.Input) string {
	var cols []string
	for _, t := range narrowed.SelectedBaselines() {
		for _, name := range t.FixedPrint {
			cols = append(cols, t.Schema+"."+t.Table+"."+name)
		}
	}
	if len(cols) == 0 {
		return ""
	}
	more := ""
	if len(cols) > 3 {
		cols, more = cols[:3], fmt.Sprintf(" and %d more", len(cols)-3)
	}
	return fmt.Sprintf("%s%s: declared with fixed decimals or ZEROFILL, which the copy does not print: a value there is written "+
		"without them (0.1 where MySQL writes 0.10)", strings.Join(cols, ", "), more)
}

// countStar is COUNT(*), the one star that prints no column.
var countStar = regexp.MustCompile(`count\s*\(\s*\*\s*\)`)

// mayPrintEveryColumn says whether a lowercased statement may print every
// column of a table without naming one (sqlFixedPrintRefusalFor).
func mayPrintEveryColumn(low string) bool {
	return strings.Contains(countStar.ReplaceAllString(low, ""), "*") || containsName(low, "table") || !containsName(low, "select")
}

// containsName says whether name stands in text as a whole word, both
// lowercased; a name with a byte that is not a word byte is looked for as a
// piece of text anywhere.
func containsName(text, name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		if !nameByte(name[i]) {
			return strings.Contains(text, name)
		}
	}
	for from := 0; ; {
		i := strings.Index(text[from:], name)
		if i < 0 {
			return false
		}
		i += from
		end := i + len(name)
		if (i == 0 || !nameByte(text[i-1])) && (end == len(text) || !nameByte(text[end])) {
			return true
		}
		from = i + 1
	}
}

// nameByte is a byte an unquoted name is made of: an ASCII letter, a digit,
// _, $, or any byte of a character outside ASCII.
func nameByte(b byte) bool {
	return b == '_' || b == '$' || b >= 0x80 || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9'
}

// sqlUnixTimeRefusalFor says why the copy must not answer a statement because
// of a UNIX_TIMESTAMP or FROM_UNIXTIME call, or "" when it can (#2493). Over
// a column of the right type (readrouter.UnixTimeVeto, asked through types,
// over every table's columns split by baseline.UnixTimeColumns and
// baseline.WholeNumberColumns) the copy's unix_timestamp is MySQL's number in UTC and in a fixed-offset zone (zone is
// sqlsandbox.Session.TimeZone: "" for UTC, Etc/GMT... for an offset). A named
// zone is MySQL's: a wall clock in a clock change's gap or overlap has not
// been measured to read the same on both sides. FROM_UNIXTIME needs no zone
// rule: an instant has one wall clock in any zone. With no reading of the
// statement (types is nil), a statement that may hold a call is refused.
func sqlUnixTimeRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes, zone string) string {
	if low := strings.ToLower(statement); !strings.Contains(low, "unix_timestamp") && !strings.Contains(low, "from_unixtime") {
		return ""
	}
	why := ""
	switch {
	case types == nil:
		why = "the statement could not be searched for UNIX_TIMESTAMP and FROM_UNIXTIME"
	case zone != "" && !strings.HasPrefix(zone, "Etc/GMT") && strings.Contains(strings.ToLower(statement), "unix_timestamp"):
		why = "UNIX_TIMESTAMP under the named time zone " + zone + " (a wall clock at a clock change may read another way)"
	default:
		var dates, notDates, whole, notWhole []string
		for _, t := range narrowed.SelectedBaselines() {
			dates, notDates = append(dates, t.UnixTimeSafe...), append(notDates, t.UnixTimeOther...)
			whole, notWhole = append(whole, t.WholeSafe...), append(notWhole, t.WholeOther...)
		}
		why = types.UnixTimeVeto(dates, notDates, whole, notWhole)
	}
	if why == "" {
		return ""
	}
	return "the copy does not answer this statement: " + why
}

// sqlNowRefusalFor says why the copy must not answer a routed statement that
// calls NOW(), CURDATE(), UTC_TIMESTAMP() or UTC_DATE(), or "" when it can
// (#2611). zone is sqlsandbox.Session.TimeZone: "" for UTC, Etc/GMT... for a
// fixed offset, a name otherwise. Under a zone with clock changes a wall
// clock can stand for two instants or none (NOW() - INTERVAL 30 DAY landing
// in the hour that repeats), and the copy reads it back into an instant
// where MySQL reads a TIMESTAMP column into a wall clock: their answers
// differ there. A named zone is MySQL's whether or not it has clock changes,
// as for UNIX_TIMESTAMP (sqlUnixTimeRefusalFor). And a column CURDATE() or
// UTC_DATE() is compared with must be a DATE, a DATETIME or a TIMESTAMP of
// the tables the statement reads, and nothing else in any of them: MySQL
// compares a date with text that holds a time as a date and time, where the
// copy drops the time. The statement is read as the router reads it
// (types, the router's reading of it), so a comment inside NOW( ) is no way
// past this; with no reading (types is nil), a statement that may call one
// is refused: not known is never "nothing to find".
func sqlNowRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes, zone string) string {
	const refuse = "the copy does not answer this statement: "
	if types == nil {
		if mayCallNow.MatchString(statement) {
			return refuse + "it could not be searched for NOW(), CURDATE(), UTC_TIMESTAMP() and UTC_DATE()"
		}
		return ""
	}
	if !types.CallsNow() {
		return ""
	}
	if zone != "" && !strings.HasPrefix(zone, "Etc/GMT") {
		return refuse + "NOW(), CURDATE(), UTC_TIMESTAMP() or UTC_DATE() under the named time zone " + zone +
			" (a wall clock at a clock change may stand for another instant)"
	}
	cols := types.DateComparedColumns()
	if len(cols) == 0 {
		return ""
	}
	date, other := map[string]bool{}, map[string]bool{}
	for _, t := range narrowed.SelectedBaselines() {
		if !t.SchemaKnown {
			return refuse + fmt.Sprintf("CURDATE() or UTC_DATE() compared with a column of %s.%s, whose column types are not known", t.Schema, t.Table)
		}
		isDate := map[string]bool{}
		for _, c := range t.Temporal {
			if ty := strings.ToLower(c.Type); strings.HasPrefix(ty, "date") || strings.HasPrefix(ty, "timestamp") {
				isDate[strings.ToLower(c.Name)] = true
			}
		}
		for _, n := range t.Columns {
			if f := strings.ToLower(n); isDate[f] {
				date[f] = true
			} else {
				other[f] = true
			}
		}
	}
	for _, c := range cols {
		if !date[c] || other[c] {
			return refuse + "CURDATE() or UTC_DATE() compared with " + c +
				", which is not a date, a date and time or a timestamp of the tables it reads (MySQL compares a date with text holding a time as a date and time; the copy drops the time)"
		}
	}
	return ""
}

// sqlDateFunctionRefusalFor says why the copy must not answer a routed
// statement because of what its DATE_FORMAT and DATEDIFF calls are given, or
// "" when it can (#2611). Under routing the copy is sent them as strftime and
// date_diff, which give MySQL's answer over a date; over text MySQL reads the
// date its own way. The rule is the routing layer's
// (readrouter.DateFunctionVeto, asked through types) over the DATE, DATETIME
// and TIMESTAMP columns of the tables the statement reads and the rest of
// their columns. A table whose column types are not known can hold text
// under any name: refused when the statement calls one of the two. With no
// reading of the statement (types is nil), a statement that may call one, or
// the copy's spelling of one, is refused: not known is never "nothing to
// find".
func sqlDateFunctionRefusalFor(narrowed views.Input, statement string, types sqlsandbox.ColumnTypes) string {
	const refuse = "the copy does not answer this statement: "
	if !mayCallDateFunction.MatchString(statement) {
		return ""
	}
	if types == nil {
		return refuse + "it could not be searched for DATE_FORMAT and DATEDIFF"
	}
	var dates, other []string
	for _, t := range narrowed.SelectedBaselines() {
		if !t.SchemaKnown {
			if why := types.DateFunctionVeto(nil, nil); why != "" {
				return refuse + fmt.Sprintf("DATE_FORMAT or DATEDIFF over %s.%s, whose column types are not known", t.Schema, t.Table)
			}
			continue
		}
		isDate := map[string]bool{}
		for _, c := range t.Temporal {
			if ty := strings.ToLower(c.Type); strings.HasPrefix(ty, "date") || strings.HasPrefix(ty, "timestamp") {
				isDate[strings.ToLower(c.Name)] = true
			}
		}
		for _, n := range t.Columns {
			if isDate[strings.ToLower(n)] {
				dates = append(dates, n)
			} else {
				other = append(other, n)
			}
		}
	}
	if why := types.DateFunctionVeto(dates, other); why != "" {
		return refuse + why
	}
	return ""
}

// mayCallDateFunction is a word of DATE_FORMAT or DATEDIFF, or of the copy's
// calls the router writes them as, anywhere in a statement.
var mayCallDateFunction = regexp.MustCompile(`(?i)\b(date_format|datediff|strftime|date_diff)\b`)

// mayCallNow is a word of NOW(), CURDATE(), UTC_TIMESTAMP() or UTC_DATE(),
// or of a keyword the router writes as one of them (CURRENT_TIMESTAMP,
// CURRENT_DATE, LOCALTIME, LOCALTIMESTAMP), anywhere in a statement, comments
// and literals included: with no reading of the statement, a literal can only
// cost a refusal.
var mayCallNow = regexp.MustCompile(`(?i)\b(now|curdate|utc_timestamp|utc_date|current_timestamp|current_date|localtime|localtimestamp)\b`)

// sqlWordsRefusalFor says why the copy would refuse a statement because of
// how it writes the name of a column of a table it reads, or "" (#2131):
// the name right before a string literal. `SELECT status 'Label' FROM t` is
// the column under an alias on MySQL and a constant of a type called status
// on the copy. The rule is the routing layer's (readrouter.NameVeto), asked
// once with the columns of every table the statement reads.
//
// The copy would refuse such a statement and MySQL would answer after the
// failed attempt, counted as a fault of the copy; this refuses it before
// the views are built, as the decision about a table's columns it is.
// Nothing here keeps a wrong answer away (the words the copy answers on are
// vetoed from the text, before any table is known), so what is not known
// asks nothing: no reading of the statement (types is nil), or a table
// whose columns were not read, which sqlNamesRefusalFor has refused
// already.
func sqlWordsRefusalFor(narrowed views.Input, types sqlsandbox.ColumnTypes) string {
	if types == nil {
		return ""
	}
	var names []string
	for _, t := range narrowed.SelectedBaselines() {
		names = append(names, t.Columns...)
	}
	if len(names) == 0 {
		return ""
	}
	if why := types.NameVeto(names); why != "" {
		return "the copy does not answer this statement: " + why
	}
	return ""
}

// sqlTypesRefusalFor says why the copy must not answer a statement because of
// the TYPE of a column it names, or "" when it can (#2133). narrowed is the
// views the statement reads (every view, when the walk was not certain of
// them) and types the routing layer's reading of the statement, which
// holds the rule (readrouter.ColumnVeto: this package does not link the
// routing layer, so the rule comes to it).
//
// The copy holds a DATE, a DATETIME and a TIMESTAMP as what they are, where
// MySQL turns one into a number wherever a number is asked for: created_on +
// 1 is 20260102 on MySQL and 2026-01-02 on the copy, both answered with no
// error. It holds a TIME as text and a YEAR as a plain number.
// Each table's columns of those types come from its snapshot's table
// definition. A table with no definition never gets here:
// sqlNamesRefusalFor has refused the statement already. With no reading of
// the statement to ask (types is nil), a statement over a table with such a
// column is refused: not known is never "nothing to find".
func sqlTypesRefusalFor(narrowed views.Input, refs sqlsandbox.Refs, types sqlsandbox.ColumnTypes) string {
	// Every table's columns in one question, so the statement is read once
	// however many tables it reads (every table of the copy, when the walk
	// was not certain of them).
	var dates, whole, tables []string
	for _, t := range narrowed.SelectedBaselines() {
		d, w := t.TypedColumns()
		if len(d) == 0 && len(w) == 0 {
			continue
		}
		dates, whole = append(dates, d...), append(whole, w...)
		if len(tables) < 3 {
			tables = append(tables, t.Schema+"."+t.Table)
		}
	}
	if len(tables) == 0 {
		return ""
	}
	why := "the statement could not be searched for its date, time and year columns"
	if types != nil {
		star := refs.Star || refs.StarNamedJoin || len(refs.StarTables) > 0
		why = types.ColumnVeto(dates, whole, star)
	}
	if why == "" {
		return ""
	}
	return fmt.Sprintf("the copy does not answer this statement: a date, time or year column of the tables it reads (%s among them) "+
		"would be read another way than on MySQL (%s)", strings.Join(tables, ", "), why)
}

// sqlNamesRefusalFor says why the copy must not answer a statement because of
// the NAMES in it, or "" when it can (#2123). narrowed is the views the
// statement reads; when the walk was not certain of them it is every view
// (sqlWantedViews), so a statement that may read any table is held to all of
// them.
//
// The copy holds no generated column, and a statement that names one does not
// always fail there: views.BaselineTable.NamesUnlikeMySQL lists what the name
// binds to instead, and why the rule is "the statement's text holds the
// name" and not "the table is read beside another". A table whose missing
// columns are not known by name (no table definition in its snapshot, one
// that could not be read) is refused whatever the statement says.
//
// Every way out of here that is not "" keeps the statement on the source,
// and nothing in it can fail: it reads what the footer read already settled.
func sqlNamesRefusalFor(narrowed views.Input, statement string) string {
	for _, t := range narrowed.SelectedBaselines() {
		if why := t.NamesUnlikeMySQL(statement); why != "" {
			return fmt.Sprintf("the copy does not answer this statement: over %s.%s a name could mean something else than "+
				"it does on MySQL (%s)", t.Schema, t.Table, why)
		}
	}
	return ""
}

// sqlStarUnlikeMySQL names the first table this render defines whose
// `SELECT *` on the copy is not MySQL's, and why (views.BaselineTable.
// StarUnlikeMySQL); "" when every one answers a star as MySQL does.
func sqlStarUnlikeMySQL(in views.Input) (table, why string) {
	for _, t := range in.SelectedBaselines() {
		if why := t.StarUnlikeMySQL(); why != "" {
			return t.Schema + "." + t.Table, why
		}
	}
	return "", ""
}

// sqlFoldName folds A-Z only, as DuckDB does when it compares names: Ñ and ñ
// are two names there.
func sqlFoldName(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

// sqlQuoteIdent quotes an identifier for DuckDB.
func sqlQuoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// sqlCopyDirs lists the directories the generated views read, and nothing
// wider: each archive base (bintrail_id=<id>), the directory holding each
// pinned table file (its schema directory under the snapshot, where a
// legacy delta pair sits beside it), and the directory of each delta file
// the chain names. NEVER the snapshot ROOT (bundle.baselineSrc): the root is
// operator-editable with servers:write, and a root such as the state
// directory would put the servers registry (DSN passwords, S3 keys), the
// auth file and the MCP token within read_text's reach inside the sandbox.
// Order is stable: archives first, then tables in their listed order.
//
// Every directory is made absolute: a relative boot --baseline-dir, or a
// relative --archive-dir recorded in archive_state, is still a LOCAL copy,
// and the sandbox refuses a relative directory as "not local", which the
// user would read as "only on S3". A path that cannot be made absolute is
// kept as given and refused downstream.
func sqlCopyDirs(in views.Input) []string {
	var dirs []string
	seen := map[string]bool{}
	add := func(d string) {
		if d == "" {
			return
		}
		if abs, err := filepath.Abs(d); err == nil {
			d = abs
		}
		d = filepath.Clean(d)
		// The directory as it is, and as the views spell it (#2235): the
		// sandbox allows a path by its text, and a view reads a table
		// through views.FileGlob, where a directory named "sh[o]p" is
		// written "sh[[]o]p". The second spelling is the same directory,
		// not a pattern for others.
		for _, spelling := range []string{d, views.FileGlob(d)} {
			if spelling == "." || seen[spelling] {
				continue
			}
			seen[spelling] = true
			dirs = append(dirs, spelling)
		}
	}
	// The archive bases only when the events view is installed: they are
	// what it reads, and nothing else does.
	if in.RendersEventsView() {
		for _, src := range in.ArchiveSources {
			add(src)
		}
	}
	for _, t := range in.SelectedBaselines() {
		if t.Path != "" {
			add(filepath.Dir(t.Path))
		}
		for _, f := range t.DeltaFiles {
			for _, p := range []string{f.Posdel, f.Upserts} {
				if filepath.IsAbs(p) {
					add(filepath.Dir(p))
				}
			}
		}
		// The resolved pair lives beside the snapshots, not in one (#2231).
		if f := t.DeltaResolved; f != nil {
			add(filepath.Dir(f.Upserts))
		}
	}
	for _, d := range sqlKeptDirs(in.SelectedBaselines()) {
		add(d)
	}
	return dirs
}

// protectedConfigFiles are the console's own files a copy directory must not
// contain: the servers registry, the auth file and the managed MCP token.
// The paths this process resolved at boot, or the defaults when a unit
// server did not resolve them.
func (s *Server) protectedConfigFiles() []string {
	files := []string{s.cm.reg.Path(), s.authPath, s.mcpTokenPath}
	if files[1] == "" {
		files[1] = DefaultAuthPath()
	}
	if files[2] == "" {
		files[2] = DefaultMCPTokenPath()
	}
	var out []string
	for _, f := range files {
		if f != "" {
			out = append(out, f)
		}
	}
	return out
}

// dirCoversConfig reports the first copy directory that is the directory of
// one of files, or an ancestor of it, on the cleaned paths and on their
// resolved forms when they exist (a symlinked state directory is the same
// directory). A copy that covers a config file would let the sandbox read
// it, so the second belt behind sqlCopyDirs' narrowing.
//
// Two gaps this lexical check leaves, known and accepted: a config file
// path given as RELATIVE never matches (filepath.Rel across an absolute
// copy dir errors, which reads as not covered; the console resolves its
// config paths absolute at boot, and the first belt does not depend on
// this one), and a case-insensitive file system (macOS) can spell the same
// directory two ways; Linux is the shipping target.
func dirCoversConfig(copyDirs, files []string) (dir, file string, covered bool) {
	forms := func(p string) []string {
		out := []string{filepath.Clean(p)}
		if r, err := filepath.EvalSymlinks(p); err == nil && filepath.Clean(r) != out[0] {
			out = append(out, filepath.Clean(r))
		}
		return out
	}
	for _, d := range copyDirs {
		for _, f := range files {
			for _, dd := range forms(d) {
				for _, ff := range forms(filepath.Dir(f)) {
					rel, err := filepath.Rel(dd, ff)
					if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
						return d, f, true
					}
				}
			}
		}
	}
	return "", "", false
}

// sqlStateTablesRequest lists the copy for a statement that names no events
// (sqlViewsFor). The tail follower lists it with the same request
// (tailRelister), so the snapshot it moves the tails to is the one statements
// read, spelled the same: a cut spelled otherwise would never be the one a
// statement asks for.
var sqlStateTablesRequest = viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true, ApplyHidden: true}

// sqlViewsFor resolves the views the worker installs for one statement, the
// way /api/views.sql resolves them: local paths (never the portable S3
// spellings), the state views pinned to the snapshot that exists now, no
// live leg.
//
// The events view is decided in two steps. First the layout WITHOUT it:
// that read never touches S3, and it says where the change log lives. Then
// the view is added only when the statement names it (sqlMentionsEvents) or
// when it is all the copy has, AND the change log is local. eventsInS3
// reports the other case: the statement names events (or nothing else is
// defined) and the change log is in S3, so the view was left out. A
// statement that merely contains the word then runs over the tables as it
// should, and one that really reads events gets sqlEventsInS3Message
// instead of "the copy is only on S3", which would be false for a server
// whose tables are local.
func (s *Server) sqlViewsFor(ctx context.Context, b *bundle, statement string, at time.Time) (in views.Input, eventsInS3 bool, err error) {
	// A statement that does not name events needs the state views alone:
	// no archive_state read, no per-file check of the change log, no listing
	// of the other snapshot location (#2026). That was most of the daemon's
	// fixed cost per statement, paid by every statement. A copy that gives
	// no state view this way (no snapshot, or every table in a schema
	// DuckDB keeps for itself) falls through to the archive, as before.
	tablesOnly := sqlStateTablesRequest
	tablesOnly.SnapshotAt = at
	if !sqlMentionsEvents(statement) {
		in, err = s.buildViewsInput(ctx, b, tablesOnly)
		if err == nil && in.RendersAnyView() {
			return in, false, nil
		}
		if err != nil && !errors.Is(err, errNoViewSources) {
			return views.Input{}, false, err
		}
	}
	// The archive is needed. Read it WITHOUT the events view first: that
	// build does no S3 work (NeedsS3 is false with events omitted), so an
	// S3 change log is detected from the sources alone and answered with
	// the tables, exactly as before; only a local change log is then built
	// with the events view on.
	in, err = s.buildViewsInput(ctx, b, viewsRequest{PinSnapshot: true, OmitEvents: true, ForStatement: true, LocalCopy: true, SnapshotAt: at, ApplyHidden: true})
	if err != nil {
		return views.Input{}, false, err
	}
	if len(in.ArchiveSources) == 0 {
		return in, false, nil
	}
	if !sqlArchivesLocal(in.ArchiveSources) {
		return in, true, nil
	}
	in, err = s.buildViewsInput(ctx, b, viewsRequest{PinSnapshot: true, ForStatement: true, LocalCopy: true, SnapshotAt: at, ApplyHidden: true})
	if err != nil {
		return views.Input{}, false, err
	}
	return in, false, nil
}

// sqlHiddenNameMissing matches DuckDB's answers to a statement naming a
// table or column that is not in its view (#2529): on a server with hidden
// rules the name may be hidden rather than mistyped, and the bare answer
// would read as "no such thing on the source".
var sqlHiddenNameMissing = regexp.MustCompile(`(?i)Referenced column|Table with name|Referenced table|does not have a column named|does not exist on (left|right) side of join|resulted in an empty set of columns`)

// sqlHiddenNameRefusal refuses a statement in which a hidden column's name
// could bind to another column: an UNQUALIFIED reference to it while
// another table the statement may read has (or may have) a column of that
// name, or a NATURAL JOIN over a table with hidden columns. It reads DuckDB's parse (Refs.Columns), never the text.
func sqlHiddenNameRefusal(refs sqlsandbox.Refs, tables []views.BaselineTable) string {
	hiddenIn := map[string][]views.BaselineTable{} // folded column -> tables hiding it
	for _, t := range tables {
		for _, c := range t.HiddenColumns {
			k := strings.ToLower(c)
			hiddenIn[k] = append(hiddenIn[k], t)
		}
	}
	if len(hiddenIn) == 0 {
		return ""
	}
	if refs.Natural {
		return "a NATURAL JOIN pairs on the columns its tables share, and some columns are not in the copy for this server" +
			sqlHiddenHint + "; write the join with ON or USING"
	}
	hides := func(t views.BaselineTable, col string) bool {
		for _, c := range t.HiddenColumns {
			if strings.EqualFold(c, col) {
				return true
			}
		}
		return false
	}
	// mayHold: a visible column of that name in t, or t's columns unknown.
	mayHold := func(t views.BaselineTable, col string) bool {
		if hides(t, col) {
			return false
		}
		if len(t.Columns) == 0 {
			return true
		}
		for _, c := range t.Columns {
			if strings.EqualFold(c, col) {
				return true
			}
		}
		return false
	}
	for _, ref := range refs.Columns {
		col := strings.ToLower(ref.Name)
		if len(hiddenIn[col]) == 0 {
			continue
		}
		if ref.Qualifier != "" {
			// A qualified name binds inside the relation it names (a table,
			// a subquery, a CTE), whose columns come from the views: it
			// answers there or fails there, and cannot reach another table.
			continue
		}
		for _, t := range tables {
			if mayHold(t, ref.Name) {
				return fmt.Sprintf("the statement names %q, which is not in the copy for this server", ref.Name) + sqlHiddenHint
			}
		}
	}
	return ""
}

// sqlAllHiddenMessage answers a server whose every table the rules hide: the
// copy is there, which "no snapshot" or "only on S3" would deny.
const sqlAllHiddenMessage = "every table of this server's copy is hidden by this server's rules; its settings list them"

// sqlHiddenHint is appended to those answers. It names no hidden table or
// column: an error answers one statement, and the rules are listed where
// the server's settings and status are (their names are server metadata).
const sqlHiddenHint = "; this server hides some tables and columns from SQL on the copy (its settings list them), so a hidden name reads as missing"

// sqlEventsMissing matches DuckDB's answer to a statement that reads a
// table named events that is not defined.
var sqlEventsMissing = regexp.MustCompile(`(?i)table with name "?events"? does not exist`)

// sqlEventsInS3Message answers a statement that reads events on a server
// whose change log is in S3, which is every server of the bundled stack:
// rotation removes the local file once the upload is confirmed (#2028). It
// names what does answer: the Events page for one row, the person's own
// DuckDB for the whole history. The port has its own wording
// (sqlEventsInS3PortMessage): a MySQL client has no page to open.
const sqlEventsInS3Message = "the change history for this server is on S3, so events cannot be read here; the tables can. " +
	"For one row's history, open the Events page. " +
	"To query the whole history, download a DuckDB schema with the change log included (Snapshots, Download, Use it where it lives) and run it in your own DuckDB"

// sqlEventsInS3Note is the same fact on GET /api/sql, under the list of
// tables: without it the list is one name short and reads as "this server
// has no change log".
const sqlEventsInS3Note = "events, the change log, is not listed: this server's change history is on S3. " +
	"The Events page shows a row's history. Your own DuckDB reads all of it: Snapshots, Download, Use it where it lives."

// sqlEventsLookupFailedMessage answers a statement that reads events when
// the archive registry could not be read (#2078), so the view was not
// installed and nothing here knows where the change log is. The cause is in
// the log, where consoleArchiveSources wrote it; this answer does not repeat
// it.
const sqlEventsLookupFailedMessage = "where the change history for this server is kept could not be read, so events cannot be read; the tables can. DBTrail's log has the reason"

// sqlEventsLookupFailedNote is the same fact under the list of tables.
const sqlEventsLookupFailedNote = "events, the change log, is not listed: where it is kept could not be read. DBTrail's log has the reason."

// sqlWorkerFailedMessage replaces a WorkerError on every wire: its text can
// carry host paths, so the log gets it and the client gets this.
const sqlWorkerFailedMessage = "the SQL worker failed before it could answer; DBTrail's log has the details"

// sqlCopyMirrorNotReadyMessage is the refusal for a server whose snapshots
// are only in S3 and whose local mirror holds none yet (#2302): the copy is
// on its way, which "only on S3" does not say. Written for a browser and for
// a MySQL client alike, and short: a client cuts a message at 512 bytes.
//
// It promises nothing about when: the same refusal is sent while a first
// download runs, while the disk is too full for it, and while the bucket
// holds nothing to bring. The Snapshots page and the log say which.
const sqlCopyMirrorNotReadyMessage = "this server's snapshots are in S3 and the local copy SQL reads is not ready yet: " +
	"DBTrail brings the newest snapshot from the bucket by itself. " +
	"The " + PageSnapshots + " page says how that stands, and the DBTrail log says why under \"copy mirror\""

// sqlCopyMirrorOffMessage is the refusal for a server whose snapshots are
// only in S3 and whose local mirror is switched off (#2302). True in every
// process, and it names the setting, because no page offers it.
const sqlCopyMirrorOffMessage = "this server's snapshots are only in S3, and the local copy SQL reads is turned off for it " +
	"(no_sql_mirror in this server's snapshot settings). Turn it back on, or give the server a local folder on the " +
	PageSnapshots + " page, and SQL becomes available once a snapshot is on this machine"

// sqlNotLocalMessage is the refusal for a server SQL cannot read locally:
// one whose mirror is switched off, one that has a mirror on its way, or one
// that has none. "On its way" is
// said only by a process that fills mirrors (Config.FillsCopyMirrors): the
// read-only console and the router have the folder and nobody bringing
// anything to it, and must not promise a download.
func (s *Server) sqlNotLocalMessage(b *bundle) string {
	if b != nil && b.sqlMirrorOff && strings.HasPrefix(b.baselineSrc, "s3://") {
		return sqlCopyMirrorOffMessage
	}
	if s.fillsCopyMirrors && b != nil && b.sqlMirrorDir != "" {
		return sqlCopyMirrorNotReadyMessage
	}
	return sqlCopyNotLocalMessage
}

// sqlCopyNotLocalMessage is the 409 for a copy the worker cannot reach.
const sqlCopyNotLocalMessage = "the copy for this server is only on S3; SQL in the browser needs a local copy"

// writeSQLError maps the runner's typed errors to actionable responses. A
// WorkerError never reaches the client (its stderr can carry host paths);
// the console log gets it.
func (s *Server) writeSQLError(w http.ResponseWriter, r *http.Request, err error) {
	var refused *sqlsandbox.RefusedError
	var qerr *sqlsandbox.QueryError
	var timeout *sqlsandbox.TimeoutError
	var werr *sqlsandbox.WorkerError
	switch {
	case errors.As(err, &refused):
		writeJSONError(w, http.StatusUnprocessableEntity, refused.Reason)
	case errors.As(err, &qerr):
		writeJSONError(w, http.StatusUnprocessableEntity, qerr.Message)
	case errors.As(err, &timeout):
		writeJSONError(w, http.StatusGatewayTimeout,
			fmt.Sprintf("the query ran longer than this server's cap of %.0f s and was stopped; narrow it "+
				"(a WHERE on a state view, or a smaller window on events)", timeout.Limit.Seconds()))
	case errors.Is(err, sqlsandbox.ErrBusy):
		writeJSONError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, sqlsandbox.ErrCopyNotLocal):
		writeJSONError(w, http.StatusConflict, sqlCopyNotLocalMessage)
	case errors.Is(err, sqlsandbox.ErrResultTooLarge):
		writeJSONError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		// The client went away; there is nobody to answer.
		slog.Debug("console: sql request cancelled by the client", "error", err)
	case errors.As(err, &werr):
		slog.Error("console: the SQL worker failed", "error", err, "server", r.Header.Get(serverHeader))
		writeJSONError(w, http.StatusInternalServerError, sqlWorkerFailedMessage)
	default:
		slog.Error("console: sql query failed", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "the query could not be run; DBTrail's log has the details")
	}
}

// writeSQLCSV renders the result as text/csv, one line per row, CRLF
// separated, cells rendered by csvCell: the SAME dialect the console's
// client-side events export writes (csvCell in assets/app.js), so a file
// from either download opens the same way. Streamed row by row.
func writeSQLCSV(w http.ResponseWriter, res sqlsandbox.Result) {
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="dbtrail-sql-`+time.Now().UTC().Format("2006-01-02T15-04-05Z")+`.csv"`)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	bw := bufio.NewWriter(w)
	names := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		names[i] = csvCell(c.Name)
	}
	bw.WriteString(strings.Join(names, ","))
	for _, row := range res.Rows {
		bw.WriteString("\r\n")
		for i, v := range row {
			if i > 0 {
				bw.WriteByte(',')
			}
			bw.WriteString(csvCell(v))
		}
	}
	if err := bw.Flush(); err != nil {
		slog.Debug("console: client went away while receiving the CSV", "error", err)
	}
}

// csvCell renders one cell the way assets/app.js csvCell does: null is
// empty, a nested value is its JSON, a leading formula character (=, +, -,
// @, tab, CR) is neutralized with a quote (OWASP formula injection), and a
// value with a quote, comma or line break is quoted with quotes doubled.
// TestCSVCellMatchesTheClientDialect pins the two rule sets together.
func csvCell(v any) string {
	var s string
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		s = x
	case json.Number:
		s = x.String()
	case bool:
		s = strconv.FormatBool(x)
	case []any, map[string]any:
		// Not json.Marshal: it HTML-escapes <, > and &, which JSON.stringify
		// in the client twin does not.
		var buf strings.Builder
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(x); err != nil {
			s = fmt.Sprint(x)
		} else {
			s = strings.TrimSuffix(buf.String(), "\n")
		}
	default:
		s = fmt.Sprint(x)
	}
	if s != "" {
		switch s[0] {
		case '=', '+', '-', '@', '\t', '\r':
			s = "'" + s
		}
	}
	if strings.ContainsAny(s, "\",\r\n") {
		return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	}
	return s
}

// markReadTableDeadRows runs views.MarkTableDeltaDeadRows on
// the entries of tables that are also in read, matched by schema and table:
// one footer read per table the statement reads (every table, when the parse
// could not tell which ones).
func markReadTableDeadRows(tables, read []views.BaselineTable) {
	want := make(map[[2]string]bool, len(read))
	for _, t := range read {
		want[[2]string{t.Schema, t.Table}] = true
	}
	for i := range tables {
		if want[[2]string{tables[i].Schema, tables[i].Table}] {
			views.MarkTableDeltaDeadRows(tables[i : i+1])
		}
	}
}
