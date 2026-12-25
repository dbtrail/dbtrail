package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The answers below have the shape of DBTrail's own (BaselineStatus in
// internal/console/baseline_trigger.go, ReadProgress in read_progress_3442.go,
// FirstRunReport in firstrun.go), with the fields the plugin does not read
// left in, so a test sees what a real answer carries.

const baselineSucceeded = `{"baseline":{"state":"succeeded","since":"2026-12-20T10:00:00Z","finished_at":"2026-12-20T10:42:00Z","published":true,"tables":12,"rows":48211}}`

const baselineIdle = `{"baseline":{"state":"idle"}}`

const progressLineText = "reading the tables: 52.0 GiB of about 180.0 GiB read (about 1.2 GiB/min), about 1 hour 45 minutes left for this part; the copy is written from them next"

const baselineRunning = `{"baseline":{"state":"running","since":"2026-12-20T10:00:00Z","disk_check":"ok","disk_note":"room for the read","progress":{"step":"dump","tables":167,"tables_done":0,"bytes":193273528320,"bytes_done":55834574848,"line":"` + progressLineText + `"}}}`

// A running read with no measurement yet: no progress at all.
const baselineRunningNoProgress = `{"baseline":{"state":"running","since":"2026-12-20T10:00:00Z"}}`

// secretTable is a table name DBTrail puts in last_error, failure.summary,
// left_out_tables and a failed step's detail. It must never reach the tab.
const secretTable = "payroll_secret_salaries"

const failedText = "mydumper: exit status 1: Error dumping table (shop." + secretTable + ") data: Lock wait timeout exceeded"

const baselineFailed = `{"baseline":{"state":"failed","since":"2026-12-20T10:00:00Z","finished_at":"2026-12-20T10:01:00Z",` +
	`"last_error":"` + failedText + `; output: ** (mydumper:1): CRITICAL **: table shop.` + secretTable + `",` +
	`"failure":{"summary":"` + failedText + `","server":"shop"},` +
	`"left_out_tables":[{"name":"shop.` + secretTable + `","verdict":"left-out","reason":"its name cannot be read back"}]}}`

const baselineFailedScheduled = `{"baseline":{"state":"failed","last_error":"` + failedText + `","failure":{"summary":"` + failedText + `","server":"shop","scheduled":true}}}`

const grantText = "GRANT RELOAD, BACKUP_ADMIN ON *.* TO 'dbtrail'@'%';"

const baselineFailedPermission = `{"baseline":{"state":"failed","last_error":"` + failedText + `","failure":{"kind":"missing_permission","grant":"` + grantText + `","privileges":2,"server":"shop"}}}`

const baselineFailedMydumper = `{"baseline":{"state":"failed","last_error":"mydumper 0.10.0 is older than 0.16.0","failure":{"kind":"mydumper_too_old","min_version":"0.16.0","server":"shop"}}}`

const baselineFailedDisk = `{"baseline":{"state":"failed","last_error":"the disk holding /var/lib/dbtrail has 2.0 GiB free, the read needs about 9.0 GiB (table shop.` + secretTable + `)","disk_refused":true,"failure":{"summary":"the disk is full while writing shop.` + secretTable + `","server":"shop"}}}`

// A full read that wrote its copy and failed only to send it to S3.
const baselinePublishedUploadFailed = `{"baseline":{"state":"failed","published":true,"last_error":"upload to s3://bucket/x: AccessDenied","failure":{"summary":"upload to s3://bucket/x: AccessDenied","server":"shop"}}}`

const firstRunCaptureSteps = `{"name":"Create the index database","state":"done"},{"name":"Connect to the source","state":"done"},` +
	`{"name":"Read the table structure","state":"done"},{"name":"Start capturing changes","state":"done"},` +
	`{"name":"Capture the first change","state":"running","detail":"Waiting for the first change on the source. A quiet database is normal."}`

const firstRunWaiting = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"waiting","fix":"Create one on the Snapshots page."}]}`

const firstRunDone = `{"complete":true,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"done"}]}`

const firstRunRunning = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"running"}]}`

const firstRunFailed = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"failed","detail":"` + failedText + `",` +
	`"fix":"Try again on the Snapshots page.","snapshot_failed":true,"failure":{"summary":"` + failedText + `","server":"shop"}}]}`

// Creating full reads from the web interface is off: the step waits with
// its reason, and no copy exists.
const firstRunBlocked = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"waiting",` +
	`"detail":"Creating full reads from the web interface is turned off. Restoring a whole table to a past moment needs a full read.","fix":"Creating full reads is turned on where DBTrail is started."}]}`

const firstRunCouldNotCheckRaw = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"waiting",` +
	`"fix":"Create one on the Snapshots page.","detail":"Could not check for an existing snapshot: s3://bucket/shop: AccessDenied"}]}`

const firstRunCheckError = `{"complete":false,"steps":null,"check_error":"dial tcp 10.0.0.9:3306: connect: connection refused"}`

// A PostgreSQL server DBTrail cannot capture yet lists no snapshot step.
const firstRunNoSnapshotStep = `{"complete":false,"steps":[` + firstRunCaptureSteps + `]}`

func TestStatusCopyStates(t *testing.T) {
	cases := []struct {
		name                           string
		baseline, firstRun             string
		baselineStatus, firstRunStatus int
		state, line, reason, command   string
		portLine                       bool
		wantFirstRun                   bool
	}{
		{name: "a read succeeded", baseline: baselineSucceeded, state: copyReady, portLine: true},
		{name: "published, then the upload failed", baseline: baselinePublishedUploadFailed, state: copyReady, portLine: true},
		{name: "reading", baseline: baselineRunning, state: copyReading, line: progressLineText},
		{name: "reading, no progress yet", baseline: baselineRunningNoProgress, state: copyReading},
		{name: "failed, any cause", baseline: baselineFailed, state: copyFailed,
			reason: "To see why, run dbtrail snapshot status shop in the DBTrail pod.", command: "dbtrail snapshot run shop"},
		// A read the backup schedule started may be the first one: no line.
		{name: "a scheduled read failed", baseline: baselineFailedScheduled, state: copyFailed,
			reason: "To see why, run dbtrail snapshot status shop in the DBTrail pod.", command: "dbtrail snapshot run shop"},
		{name: "failed for a permission", baseline: baselineFailedPermission, state: copyFailed, command: "dbtrail snapshot run shop",
			reason: "The account DBTrail reads the database with lacks a permission the full read needs. Run this on the database: " + grantText},
		{name: "failed for mydumper", baseline: baselineFailedMydumper, state: copyFailed, command: "dbtrail snapshot run shop",
			reason: "The full read needs mydumper 0.16.0 or later in the DBTrail pod."},
		{name: "failed for disk", baseline: baselineFailedDisk, state: copyFailed, command: "dbtrail snapshot run shop",
			reason: "DBTrail's disk has no room for the copy. Give DBTrail's volume more space."},
		// DBTrail restarted: its memory says idle, its folders hold a copy.
		{name: "restart with a copy", baseline: baselineIdle, firstRun: firstRunDone, state: copyReady, portLine: true, wantFirstRun: true},
		{name: "no copy", baseline: baselineIdle, firstRun: firstRunWaiting, state: copyNone, command: "dbtrail snapshot run shop", wantFirstRun: true},
		{name: "no copy, reads from the web off", baseline: baselineIdle, firstRun: firstRunBlocked, state: copyNone, command: "dbtrail snapshot run shop", wantFirstRun: true},
		{name: "first-run reading", baseline: baselineIdle, firstRun: firstRunRunning, state: copyReading, wantFirstRun: true},
		{name: "first-run failed", baseline: baselineIdle, firstRun: firstRunFailed, state: copyFailed, wantFirstRun: true,
			reason: "To see why, run dbtrail snapshot status shop in the DBTrail pod.", command: "dbtrail snapshot run shop"},
		{name: "index unreadable", baseline: baselineIdle, firstRun: firstRunCheckError, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "DBTrail could not read this server's index to say whether a copy exists."},
		{name: "folders unreadable", baseline: baselineIdle, firstRun: firstRunCouldNotCheckRaw, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "DBTrail could not read its snapshot folders to say whether a copy exists."},
		{name: "no snapshot step", baseline: baselineIdle, firstRun: firstRunNoSnapshotStep, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "DBTrail did not say whether a copy exists."},
		// The first-run list answers and the baseline does not (reads from the
		// web interface off: 403), and the other way round.
		{name: "baseline 403, copy found", baselineStatus: 403, firstRun: firstRunDone, state: copyReady, portLine: true, wantFirstRun: true},
		{name: "baseline 500, no copy", baselineStatus: 500, firstRun: firstRunWaiting, state: copyNone, command: "dbtrail snapshot run shop", wantFirstRun: true},
		{name: "baseline not DBTrail's", baseline: `{}`, firstRun: firstRunDone, state: copyReady, portLine: true, wantFirstRun: true},
		{name: "baseline idle, first-run 500", baseline: baselineIdle, firstRunStatus: 500, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "DBTrail did not answer whether a copy exists."},
		{name: "first-run not DBTrail's", baseline: baselineIdle, firstRun: `{"steps":[]}`, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "DBTrail did not answer whether a copy exists."},
		{name: "older DBTrail: 404 on both", baselineStatus: 404, firstRunStatus: 404, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "This DBTrail does not answer whether a copy exists (HTTP 404): it may be older than this plugin."},
		{name: "both fail", baselineStatus: 500, firstRunStatus: 502, state: copyUnknown, portLine: true, wantFirstRun: true,
			reason: "DBTrail did not answer whether a copy exists."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			h.dt.baselineRaw, h.dt.baselineStatus = tc.baseline, tc.baselineStatus
			h.dt.firstRunRaw, h.dt.firstRunStatus = tc.firstRun, tc.firstRunStatus
			code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
			if code != http.StatusOK {
				t.Fatalf("code %d: %s", code, body)
			}
			d := resp.DBTrail
			// The rest of the card draws whatever the copy's reads did.
			if d.Server == nil || d.Server.State != "running" || d.Error != "" || !resp.Capture.Checked {
				t.Fatalf("card: %s", body)
			}
			c := d.Copy
			if c == nil {
				t.Fatalf("no copy: %s", body)
			}
			if c.State != tc.state || c.Line != tc.line || c.Reason != tc.reason || c.Command != tc.command {
				t.Errorf("copy = %+v, want state %q line %q reason %q command %q", *c, tc.state, tc.line, tc.reason, tc.command)
			}
			if (d.PortLine != "") != tc.portLine {
				t.Errorf("port line %q, want shown=%v", d.PortLine, tc.portLine)
			}
			if got := h.dt.firstRunCalls.Load() > 0; got != tc.wantFirstRun {
				t.Errorf("first-run read = %v, want %v", got, tc.wantFirstRun)
			}
			if strings.Contains(body, secretTable) {
				t.Errorf("a table name reached the tab: %s", body)
			}
			t.Logf("copy: %s", mustJSON(t, c))
		})
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// The copy is read only for the one server that records the instance: not
// for several, none, or with no DBTrail at all.
func TestStatusCopyOnlyForOneServer(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.servers = append(h.dt.servers, dbtrailServer{ID: "id2", Name: "shop-copy", HasSource: true, SourceHost: "db-haproxy.ns.svc"})
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if !resp.DBTrail.Ambiguous || resp.DBTrail.Copy != nil {
		t.Errorf("ambiguous: %+v", resp.DBTrail)
	}
	h.dt.servers = []dbtrailServer{{ID: "x", Name: "other", HasSource: true, SourceHost: "elsewhere.ns.svc"}}
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if resp.DBTrail.Registered || resp.DBTrail.Copy != nil {
		t.Errorf("not registered: %+v", resp.DBTrail)
	}
	if n := h.dt.baselineCalls.Load() + h.dt.firstRunCalls.Load(); n != 0 {
		t.Errorf("copy reads = %d, want 0", n)
	}
	h.srv.dbtrail = nil
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if resp.DBTrail.Configured || resp.DBTrail.Copy != nil {
		t.Errorf("no DBTrail: %+v", resp.DBTrail)
	}
}

// PostgreSQL's port refusal still hides the line, ready copy or not.
func TestStatusCopyReadyPortRefused(t *testing.T) {
	h := pgHarness(t, nil)
	h.dt.servers = []dbtrailServer{{ID: "p1", Name: "shop", HasSource: true, SourceHost: "db-pgbouncer.ns.svc", SourcePort: "5432", SourceDatabase: "shop",
		PGPortRefused: `the PostgreSQL port does not serve server "shop"`}}
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if d.Copy == nil || d.Copy.State != copyReady || d.PortLine != "" || !strings.Contains(d.PortRefused, "does not serve") {
		t.Fatalf("%s", body)
	}
}

// A capture that is stopped has a copy state all the same: the two are
// apart. registrationCore answers "stopped" and a server with no copy.
func TestStatusCopyServerStopped(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{{"id": "1", "name": "db.ns", "has_source": true, "source_host": "db-haproxy.ns.svc", "source_port": "3306"}}
	_, st, body := h.status(t, instanceQuery, "tok")
	d := st.DBTrail
	if d.Server == nil || d.Server.State != "stopped" || d.Copy == nil || d.Copy.State != copyNone || d.Copy.Command != "dbtrail snapshot run db.ns" || d.PortLine != "" {
		t.Fatalf("%s", body)
	}
}

// A server name that is not a plain word is quoted in both commands.
func TestStatusCopyCommandQuoted(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.servers[0].Name = "-x; $(id)"
	h.dt.baselineRaw = baselineFailed
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	c := resp.DBTrail.Copy
	if c == nil || c.Command != "dbtrail snapshot run -- '-x; $(id)'" || c.Reason != "To see why, run dbtrail snapshot status -- '-x; $(id)' in the DBTrail pod." {
		t.Fatalf("%s", body)
	}
}

// DBTrail's texts the tab shows are cut to one line.
func TestCopyTextsBounded(t *testing.T) {
	long := strings.Repeat("GRANT SELECT ON a.b TO 'x'@'%';\n", 200)
	v, ok := copyFromBaseline(baselineState{State: "failed", Failure: &copyFailure{Kind: "missing_permission", Grant: long}}, "cmd")
	if !ok || strings.Contains(v.Reason, "\n") || len([]rune(v.Reason)) > 200+maxCopyText+3 || !strings.HasSuffix(v.Reason, "...") {
		t.Errorf("reason: %d %q", len(v.Reason), v.Reason)
	}
	line := strings.Repeat("reading the tables: 1 of 2 read\n", 100)
	v, _ = copyFromBaseline(baselineState{State: "running", Progress: &struct {
		Line string `json:"line"`
	}{Line: line}}, "cmd")
	if strings.Contains(v.Line, "\n") || len([]rune(v.Line)) != maxCopyText+3 {
		t.Errorf("line: %d %q", len(v.Line), v.Line)
	}
	// A grant of spaces says no statement: the generic sentence.
	v, _ = copyFromBaseline(baselineState{State: "failed", Failure: &copyFailure{Kind: "missing_permission", Grant: "  "}}, "cmd")
	if v.Reason != "To see why, run cmd in the DBTrail pod." {
		t.Errorf("blank grant: %q", v.Reason)
	}
	v, _ = copyFromBaseline(baselineState{State: "failed", Failure: &copyFailure{Kind: "mydumper_too_old"}}, "cmd")
	if v.Reason != "The full read needs a newer mydumper in the DBTrail pod." {
		t.Errorf("no version: %q", v.Reason)
	}
}

// The copy's reads run beside the monitor's: a DBTrail slow on them costs
// the answer the time of one read, not two.
func TestStatusCopyReadBesideMonitor(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	release := make(chan struct{})
	seen := make(chan string, 4)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/monitor"):
			seen <- "monitor"
			<-release
			_, _ = w.Write([]byte(`{"monitor":{"state":"running"}}`))
		case strings.HasSuffix(r.URL.Path, "/baseline"):
			seen <- "baseline"
			<-release
			_, _ = w.Write([]byte(baselineSucceeded))
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"servers": h.dt.servers})
		}
	}))
	defer s.Close()
	h.srv.dbtrail = newDBTrailClient(s.URL, "mon-tok-1234")
	done := make(chan statusResponse, 1)
	go func() {
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		done <- resp
	}()
	// Both are asked before either answers.
	got := map[string]bool{<-seen: true, <-seen: true}
	close(release)
	resp := <-done
	if !got["monitor"] || !got["baseline"] || resp.DBTrail.Copy == nil || resp.DBTrail.Copy.State != copyReady {
		t.Fatalf("seen %v, copy %+v", got, resp.DBTrail.Copy)
	}
}
