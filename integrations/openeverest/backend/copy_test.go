package main

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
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

// The snapshot step of a DBTrail that says whether its folders hold a copy
// (snapshot_exists, #3801), while a read runs and after one failed.
const firstRunRunningOverACopy = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"running","snapshot_exists":true}]}`

const firstRunRunningNoCopy = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"running","snapshot_exists":false}]}`

const firstRunFailedOverACopy = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"failed","detail":"` + failedText + `",` +
	`"fix":"Try again on the Snapshots page.","snapshot_failed":true,"failure":{"summary":"` + failedText + `","server":"shop"},"snapshot_exists":true}]}`

const firstRunFailedNoCopy = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"failed","detail":"` + failedText + `",` +
	`"fix":"Try again on the Snapshots page.","snapshot_failed":true,"failure":{"summary":"` + failedText + `","server":"shop"},"snapshot_exists":false}]}`

// A read runs and DBTrail could not read its folders: the field is left out.
const firstRunRunningCouldNotCheck = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"running",` +
	`"detail":"Could not check for an existing snapshot: s3://bucket/shop: AccessDenied"}]}`

// Creating full reads from the web interface is off: the step waits with
// its reason, and no copy exists.
const firstRunBlocked = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"waiting",` +
	`"detail":"Creating full reads from the web interface is turned off. Restoring a whole table to a past moment needs a full read.","fix":"Creating full reads is turned on where DBTrail is started."}]}`

// Full reads off and the snapshot folders unreadable: the core appends its
// could-not-check text to the blocked step's detail (withCheckError in
// internal/console/firstrun.go), so it sits in the MIDDLE of the detail.
const firstRunBlockedCouldNotCheck = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"waiting",` +
	`"detail":"Creating full reads from the web interface is turned off. Restoring a whole table to a past moment needs a full read. Could not check for an existing snapshot: s3: AccessDenied","fix":"Creating full reads is turned on where DBTrail is started."}]}`

const firstRunCouldNotCheckRaw = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"waiting",` +
	`"fix":"Create one on the Snapshots page.","detail":"Could not check for an existing snapshot: s3://bucket/shop: AccessDenied"}]}`

const firstRunCheckError = `{"complete":false,"steps":null,"check_error":"dial tcp 10.0.0.9:3306: connect: connection refused"}`

// A server DBTrail lists no snapshot step for (one whose location another
// server writes too, or a PostgreSQL one it cannot capture yet).
const firstRunNoSnapshotStep = `{"complete":false,"steps":[` + firstRunCaptureSteps + `]}`

const firstRunPaused = `{"complete":false,"steps":[` + firstRunCaptureSteps + `,{"name":"Take the first full DB snapshot","state":"paused"}]}`

// A read that published, and left two tables out by name and one more by
// count only.
const baselineLeftOut = `{"baseline":{"state":"succeeded","published":true,"tables":9,` +
	`"left_out_tables":[{"name":"shop.` + secretTable + `","verdict":"left-out","reason":"its name cannot be read back"},` +
	`{"name":"shop.` + secretTable + `_2","verdict":"left-out"}],"left_out_tables_omitted":1}}`

const baselineNotAGrant = `{"baseline":{"state":"failed","last_error":"` + failedText + `","failure":{"kind":"missing_permission","grant":"REVOKE ALL ON shop.` + secretTable + ` FROM 'x'@'%';","server":"shop"}}}`

// copyJobsPublished is DBTrail's copy-job history (copyJobDTO,
// internal/console/copy_jobs_api.go) for a server whose last full read failed
// after an update had left a copy. Its free texts name a table.
const copyJobsPublished = `{"jobs":[` +
	`{"kind":"dump","trigger":"scheduled","outcome":"failed","started_at":"2026-12-20T03:00:00Z","finished_at":"2026-12-20T03:01:00Z",` +
	`"why":"weekly full read of shop.` + secretTable + `","error":"` + failedText + `","summary":"` + failedText + `"},` +
	`{"kind":"refresh","trigger":"scheduled","outcome":"ok","started_at":"2026-12-19T03:00:00Z","finished_at":"2026-12-19T03:04:00Z",` +
	`"published":true,"snapshot_time":"2026-12-19T03:00:00Z","tables":12,"rows":48211}],"cap":40}`

// copyJobsNonePublished: one run, which failed and left nothing.
const copyJobsNonePublished = `{"jobs":[{"kind":"dump","outcome":"failed","started_at":"2026-12-20T03:00:00Z","error":"` + failedText + `","summary":"` + failedText + `"}],"cap":40}`

// copyFixture is src/testdata/copy-states.json, which reports.test.tsx reads
// too. It lives beside the frontend because the image build type-checks the
// frontend tests with only src/ copied in.
type copyFixture struct {
	Copy        map[string]any `json:"copy"`
	PortLine    bool           `json:"port_line"`
	Text        []string       `json:"text"`
	MySQLOnly   bool           `json:"mysql_only"`
	PortRefused bool           `json:"port_refused"`
	// DBTrailNames: DBTrail's namespace and release as the plugin knows them
	// (secretNames); nil is dbtrail and dbtrail. Server: the saved server's
	// name; "" is shop.
	DBTrailNames *struct {
		Namespace string `json:"namespace"`
		Release   string `json:"release"`
	} `json:"dbtrail_names"`
	Server string `json:"server"`
	// CommandLeftOut: the field whose character left the full-read command
	// out, as the copy log names it; "" when the command is there.
	CommandLeftOut string `json:"command_left_out"`
}

func loadCopyFixtures(t *testing.T) map[string]copyFixture {
	t.Helper()
	raw, err := os.ReadFile("../src/testdata/copy-states.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Cases map[string]copyFixture `json:"cases"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f.Cases
}

// copyBlock is the raw "copy" block of a status answer, decoded as JSON
// values so its field names are compared, not the plugin's own struct.
func copyBlock(t *testing.T, body string) (map[string]any, string) {
	t.Helper()
	var resp struct {
		DBTrail map[string]json.RawMessage `json:"dbtrail"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("decode: %v: %s", err, body)
	}
	raw, ok := resp.DBTrail["copy"]
	if !ok {
		return nil, ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m, string(raw)
}

type copyCase struct {
	name                                   string
	baseline, firstRun, jobs               string
	baselineStatus, firstRunStatus, jobsSt int
	// The reads the case must make past the baseline.
	wantFirstRun, wantJobs bool
}

var copyCases = []copyCase{
	{name: "a read succeeded", baseline: baselineSucceeded},
	{name: "succeeded, not published", baseline: `{"baseline":{"state":"succeeded","tables":3}}`},
	{name: "published, then the upload failed", baseline: baselinePublishedUploadFailed},
	{name: "ready with tables left out", baseline: baselineLeftOut},
	{name: "reading, first read", baseline: baselineRunning, jobs: copyJobsNonePublished, wantFirstRun: true, wantJobs: true},
	{name: "reading, no progress yet", baseline: baselineRunningNoProgress, wantFirstRun: true, wantJobs: true},
	// A full read DBTrail runs again (by hand, or the schedule's) over a copy
	// an earlier run left: reports keep reading that one.
	{name: "reading again over an earlier copy", baseline: baselineRunning, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	{name: "reading, history refused", baseline: baselineRunning, jobsSt: 403, wantFirstRun: true, wantJobs: true},
	{name: "reading, history {}", baseline: baselineRunning, jobs: `{}`, wantFirstRun: true, wantJobs: true},
	{name: "reading, history jobs null", baseline: baselineRunning, jobs: `{"jobs":null,"cap":40}`, wantFirstRun: true, wantJobs: true},
	{name: "reading, history HTML", baseline: baselineRunning, jobs: `<html><body>a proxy</body></html>`, wantFirstRun: true, wantJobs: true},
	{name: "reading, history 404", baseline: baselineRunning, jobsSt: 404, wantFirstRun: true, wantJobs: true},
	{name: "reading, history 401", baseline: baselineRunning, jobsSt: 401, wantFirstRun: true, wantJobs: true},
	{name: "ready, port refused", baseline: baselineSucceeded},
	{name: "reading, port refused", baseline: baselineRunningNoProgress, wantFirstRun: true, wantJobs: true},
	{name: "reading over an earlier copy, port refused", baseline: baselineRunningNoProgress, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	{name: "failed over an earlier copy, port refused", baseline: baselineFailed, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	{name: "failed for disk over an earlier copy", baseline: baselineFailedDisk, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	{name: "failed, any cause", baseline: baselineFailed, jobs: copyJobsNonePublished, wantFirstRun: true, wantJobs: true},
	{name: "a scheduled read failed over an earlier copy", baseline: baselineFailedScheduled, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	{name: "failed, history unreadable", baseline: baselineFailed, jobsSt: 500, wantFirstRun: true, wantJobs: true},
	{name: "failed for a permission", baseline: baselineFailedPermission, wantFirstRun: true, wantJobs: true},
	{name: "failed, a grant that is not one", baseline: baselineNotAGrant, wantFirstRun: true, wantJobs: true},
	{name: "failed, a grant too long to show whole", wantFirstRun: true, wantJobs: true,
		baseline: `{"baseline":{"state":"failed","failure":{"kind":"missing_permission","grant":"GRANT RELOAD ON *.* TO '` + strings.Repeat("a", 300) + `'@'%';"}}}`},
	{name: "failed for mydumper", baseline: baselineFailedMydumper, wantFirstRun: true, wantJobs: true},
	{name: "failed for disk", baseline: baselineFailedDisk, wantFirstRun: true, wantJobs: true},
	// DBTrail restarted: its memory says idle, its folders hold a copy.
	{name: "restart with a copy", baseline: baselineIdle, firstRun: firstRunDone, wantFirstRun: true},
	{name: "no copy", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	// The command of the full read, from the names the plugin knows of
	// DBTrail (dbtrail_names in the fixture) and the saved server's name
	// (server): placeholders, and names a shell must get quoted.
	{name: "no copy, DBTrail's names unknown", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, DBTrail's release unknown", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, another release in another namespace", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, a server name with a dot", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, a server name with a space and a quote", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "failed, a server name that starts with a dash", baseline: baselineFailed, jobs: copyJobsNonePublished, wantFirstRun: true, wantJobs: true},
	// A character a terminal does not show as itself in a name: the backend
	// sends no command, so no box can hold a command other than the one
	// built. The row says the command in words and why, without the name,
	// and the copy log names the field (command_left_out in the fixture).
	{name: "no copy, a server name with a newline", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, a server name with a carriage return", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, a server name with a tab", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, a server name with an escape", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, DBTrail's namespace with a newline", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, DBTrail's release with an escape", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "failed, a server name with a newline", baseline: baselineFailed, jobs: copyJobsNonePublished, wantFirstRun: true, wantJobs: true},
	{name: "no copy, a server name with a bidi override", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, DBTrail's namespace with a line separator", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "failed, a server name with a zero-width space", baseline: baselineFailed, jobs: copyJobsNonePublished, wantFirstRun: true, wantJobs: true},
	{name: "no copy, DBTrail's namespace unknown", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "no copy, a server name outside ASCII", baseline: baselineIdle, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "a scheduled read failed over an earlier copy, DBTrail's names unknown", baseline: baselineFailedScheduled, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	// Reads from the web interface off: the baseline route answers 403, and
	// `snapshot run` would be refused the same way.
	{name: "no copy, reads from the web off", baselineStatus: 403, firstRun: firstRunBlocked, wantFirstRun: true},
	{name: "reads off, folders unreadable", baselineStatus: 403, firstRun: firstRunBlockedCouldNotCheck, wantFirstRun: true},
	{name: "no copy, a step with a reason", baseline: baselineIdle, firstRun: firstRunBlocked, wantFirstRun: true},
	{name: "first-run reading", baseline: baselineIdle, firstRun: firstRunRunning, wantFirstRun: true, wantJobs: true},
	{name: "first-run failed", baseline: baselineIdle, firstRun: firstRunFailed, wantFirstRun: true, wantJobs: true},
	{name: "index unreadable", baseline: baselineIdle, firstRun: firstRunCheckError, wantFirstRun: true},
	{name: "folders unreadable", baseline: baselineIdle, firstRun: firstRunCouldNotCheckRaw, wantFirstRun: true},
	{name: "no snapshot step", baseline: baselineIdle, firstRun: firstRunNoSnapshotStep, wantFirstRun: true},
	{name: "a step state the plugin does not know", baseline: baselineIdle, firstRun: firstRunPaused, wantFirstRun: true},
	{name: "baseline 403, copy found", baselineStatus: 403, firstRun: firstRunDone, wantFirstRun: true},
	{name: "baseline 500, no copy", baselineStatus: 500, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "baseline not DBTrail's", baseline: `{}`, firstRun: firstRunDone, wantFirstRun: true},
	{name: "baseline HTML with 200", baseline: `<html><body>a proxy</body></html>`, firstRun: firstRunDone, wantFirstRun: true},
	{name: "baseline state in upper case", baseline: `{"baseline":{"state":"Running"}}`, firstRun: firstRunWaiting, wantFirstRun: true},
	{name: "baseline idle, first-run 500", baseline: baselineIdle, firstRunStatus: 500, wantFirstRun: true},
	{name: "baseline idle, first-run 403", baseline: baselineIdle, firstRunStatus: 403, wantFirstRun: true},
	{name: "first-run not DBTrail's", baseline: baselineIdle, firstRun: `{"steps":[]}`, wantFirstRun: true},
	{name: "404 on both", baselineStatus: 404, firstRunStatus: 404, wantFirstRun: true},
	{name: "both fail", baselineStatus: 500, firstRunStatus: 502, wantFirstRun: true},
	{name: "401 on both", baselineStatus: 401, firstRunStatus: 401, wantFirstRun: true},
	// snapshot_exists on the first-run list's snapshot step (#3801): DBTrail
	// read its snapshot folders, so the history is not asked.
	{name: "reading, a copy in the folder", baseline: baselineRunning, firstRun: firstRunRunningOverACopy, wantFirstRun: true},
	{name: "reading, no copy in the folder", baseline: baselineRunning, firstRun: firstRunRunningNoCopy, wantFirstRun: true},
	{name: "reading, a copy in the folder, port refused", baseline: baselineRunningNoProgress, firstRun: firstRunRunningOverACopy, wantFirstRun: true},
	{name: "failed, a copy in the folder", baseline: baselineFailed, firstRun: firstRunFailedOverACopy, wantFirstRun: true},
	{name: "failed, no copy in the folder", baseline: baselineFailed, firstRun: firstRunFailedNoCopy, wantFirstRun: true},
	// The two cases the history got wrong: it names a copy the folder no
	// longer holds, and it names none where the folder holds one (made from
	// the command line).
	{name: "failed, the history names a copy the folder lost", baseline: baselineFailed, firstRun: firstRunFailedNoCopy, jobs: copyJobsPublished, wantFirstRun: true},
	{name: "reading, a copy the history does not name", baseline: baselineRunning, firstRun: firstRunRunningOverACopy, jobs: copyJobsNonePublished, wantFirstRun: true},
	// After a restart of DBTrail mid-list: the step itself says both.
	{name: "first-run failed, a copy in the folder", baseline: baselineIdle, firstRun: firstRunFailedOverACopy, wantFirstRun: true},
	// The step does not say: DBTrail could not read its folders, or the list
	// could not be read. The history is asked, as with an older DBTrail.
	{name: "reading, folders unreadable, history names a copy", baseline: baselineRunning, firstRun: firstRunRunningCouldNotCheck, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
	{name: "reading, first-run 500, history names a copy", baseline: baselineRunning, firstRunStatus: 500, jobs: copyJobsPublished, wantFirstRun: true, wantJobs: true},
}

// copyHangCase and copyJobsHangCase are the fixture cases of the budget
// tests.
const (
	copyHangCase     = "a DBTrail that never answers"
	copyJobsHangCase = "reading, history never answers"
)

func TestCopyFixtureEveryCaseRuns(t *testing.T) {
	fixtures := loadCopyFixtures(t)
	seen := map[string]bool{copyHangCase: true, copyJobsHangCase: true}
	for _, tc := range copyCases {
		if _, ok := fixtures[tc.name]; !ok {
			t.Errorf("case %q has no fixture", tc.name)
		}
		seen[tc.name] = true
	}
	for name := range fixtures {
		if !seen[name] {
			t.Errorf("fixture %q is not run", name)
		}
	}
}

func TestStatusCopyStates(t *testing.T) {
	fixtures := loadCopyFixtures(t)
	for _, family := range []string{familyMySQL, familyPostgres} {
		for _, tc := range copyCases {
			want := fixtures[tc.name]
			// A port refusal is PostgreSQL's; a cause DBTrail sends only for
			// MySQL and MariaDB (snapshotFailureOf in
			// consoleapp/snapshot_failure.go) is not.
			if (want.MySQLOnly && family == familyPostgres) || (want.PortRefused && family == familyMySQL) {
				continue
			}
			t.Run(family+"/"+tc.name, func(t *testing.T) {
				var h *harness
				if family == familyPostgres {
					h = pgHarness(t, nil)
					h.dt.servers = []dbtrailServer{{ID: "p1", Name: "shop", HasSource: true, SourceHost: "db-pgbouncer.ns.svc", SourcePort: "5432", SourceDatabase: "shop"}}
					if want.PortRefused {
						h.dt.servers[0].PGPortRefused = `the PostgreSQL port does not serve server "shop"`
					}
				} else {
					h = newHarness(t, "percona-xtradb-cluster")
				}
				h.srv.secretNamespace, h.srv.secretRelease = "dbtrail", "dbtrail"
				if n := want.DBTrailNames; n != nil {
					h.srv.secretNamespace, h.srv.secretRelease = n.Namespace, n.Release
				}
				if want.Server != "" {
					h.dt.servers[0].Name = want.Server
				}
				h.dt.baselineRaw, h.dt.baselineStatus = tc.baseline, tc.baselineStatus
				h.dt.firstRunRaw, h.dt.firstRunStatus = tc.firstRun, tc.firstRunStatus
				h.dt.copyJobsRaw, h.dt.copyJobsStatus = tc.jobs, tc.jobsSt
				var logged bytes.Buffer
				log.SetOutput(&logged)
				t.Cleanup(func() { log.SetOutput(os.Stderr) })
				code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
				if code != http.StatusOK {
					t.Fatalf("code %d: %s", code, body)
				}
				d := resp.DBTrail
				// The rest of the card draws whatever the copy's reads did.
				if d.Server == nil || d.Server.State != "running" || d.Error != "" {
					t.Fatalf("card: %s", body)
				}
				// The copy log says why the command is left out, naming the
				// field, never its character.
				leftOut := "no command to copy: the " + want.CommandLeftOut + " holds a character the tab does not put in a command"
				switch {
				case want.CommandLeftOut != "" && !strings.Contains(logged.String(), leftOut):
					t.Errorf("log %q does not say %q", logged.String(), leftOut)
				case want.CommandLeftOut == "" && strings.Contains(logged.String(), "no command to copy"):
					t.Errorf("log %q says a command was left out", logged.String())
				case want.CommandLeftOut != "" && strings.IndexFunc(logged.String(), func(r rune) bool { return r != '\n' && unshown(r) }) >= 0:
					t.Errorf("log %q carries the character", logged.String())
				}
				got, raw := copyBlock(t, body)
				if !reflect.DeepEqual(got, want.Copy) {
					t.Errorf("copy = %s, want %s", raw, mustJSON(t, want.Copy))
				}
				if (d.PortLine != "") != want.PortLine {
					t.Errorf("port line %q, want shown=%v", d.PortLine, want.PortLine)
				}
				// No line shown here (no copy yet, a read running or failed, the
				// port refused): nothing was left out either, whatever the names.
				if !want.PortLine && d.PortLineLeftOut {
					t.Errorf("port_line_left_out where the row shows no line")
				}
				// The password's command comes with the line, and only with it.
				if (d.PortPasswordCommand != "") != (d.PortLine != "") {
					t.Errorf("password command %q beside port line %q", d.PortPasswordCommand, d.PortLine)
				}
				if family == familyPostgres && d.PortLine != "" && !strings.Contains(d.PortLine, "psql") {
					t.Errorf("port line on PostgreSQL: %s", d.PortLine)
				}
				if g := h.dt.firstRunCalls.Load() > 0; g != tc.wantFirstRun {
					t.Errorf("first-run read = %v, want %v", g, tc.wantFirstRun)
				}
				if g := h.dt.copyJobsCalls.Load() > 0; g != tc.wantJobs {
					t.Errorf("copy-jobs read = %v, want %v", g, tc.wantJobs)
				}
				if strings.Contains(body, secretTable) {
					t.Errorf("a table name reached the tab: %s", body)
				}
				// Someone looking at a PostgreSQL database is not told about
				// MySQL, and not about mydumper, which DBTrail runs only for it.
				if family == familyPostgres && (strings.Contains(raw, "MySQL") || strings.Contains(raw, "mydumper")) {
					t.Errorf("PostgreSQL copy text names MySQL: %s", raw)
				}
				t.Logf("copy: %s", raw)
			})
		}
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

// A DBTrail that never answers the copy's reads: unknown, with that reason,
// the line kept, the card drawn, and all in one budget, not one per read:
// the baseline read takes the whole budget, and a first-run read with a
// budget of its own would take as long again.
func TestStatusCopyBudget(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	const budget = 500 * time.Millisecond
	h.srv.copyBudget = budget
	h.dt.baselineHang, h.dt.firstRunHang = true, true
	start := time.Now()
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	took := time.Since(start)
	want := loadCopyFixtures(t)[copyHangCase]
	got, raw := copyBlock(t, body)
	if !reflect.DeepEqual(got, want.Copy) || resp.DBTrail.PortLine == "" || resp.DBTrail.Server == nil || resp.DBTrail.Server.State != "running" {
		t.Fatalf("copy %s: %s", raw, body)
	}
	if took < budget || took >= budget*17/10 {
		t.Errorf("answered in %s, want one budget of %s", took, budget)
	}
}

// A copy-job history that never answers while a read runs: reading, with the
// history unknown, inside the same budget. The baseline read takes most of
// it first, so a history read with a budget of its own would end past it.
func TestStatusCopyJobsBudget(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	const budget = 500 * time.Millisecond
	h.srv.copyBudget = budget
	h.dt.baselineRaw, h.dt.baselineDelay = baselineRunning, 350*time.Millisecond
	h.dt.copyJobsHang = true
	start := time.Now()
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	took := time.Since(start)
	want := loadCopyFixtures(t)[copyJobsHangCase]
	got, raw := copyBlock(t, body)
	if !reflect.DeepEqual(got, want.Copy) || resp.DBTrail.PortLine != "" || resp.DBTrail.Server == nil || resp.DBTrail.Server.State != "running" {
		t.Fatalf("copy %s: %s", raw, body)
	}
	if took < budget || took >= budget*15/10 {
		t.Errorf("answered in %s, want one budget of %s", took, budget)
	}
}

// A panic while reading the copy gives unknown and leaves the plugin up.
func TestStatusCopyPanic(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	copyReadStarts = func() { panic("a test panic") }
	t.Cleanup(func() { copyReadStarts = func() {} })
	code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	c := resp.DBTrail.Copy
	if code != http.StatusOK || c == nil || c.State != copyUnknown || resp.DBTrail.PortLine == "" ||
		c.Reason != "The plugin failed while reading whether a copy exists; its log says why." {
		t.Fatalf("%d %s", code, body)
	}
}

// The log says what was set aside, once per change, and never a token.
func TestCopyLogOncePerChange(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.baselineStatus, h.dt.firstRunRaw = 403, firstRunCheckError
	for range 3 {
		h.status(t, "namespace=ns&instance=db", "tok")
	}
	out := buf.String()
	if n := strings.Count(out, "dbtrail copy of server id1:"); n != 1 {
		t.Errorf("logged %d times:\n%s", n, out)
	}
	for _, want := range []string{"state unknown", "GET /api/servers/id1/baseline: DBTrail answered HTTP 403", "check_error set"} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	h.dt.firstRunRaw = firstRunPaused
	h.status(t, "namespace=ns&instance=db", "tok")
	if out := buf.String(); strings.Count(out, "dbtrail copy of server id1:") != 2 || !strings.Contains(out, `state "paused"`) {
		t.Errorf("a change is not logged:\n%s", out)
	}
	h.dt.baselineStatus, h.dt.baselineRaw = 0, `{"baseline":{"state":"Running"}}`
	h.dt.firstRunRaw = firstRunCouldNotCheckRaw
	h.status(t, "namespace=ns&instance=db", "tok")
	out = buf.String()
	for _, want := range []string{`state "Running"`, "could not check its snapshot folders"} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	for _, secret := range []string{"mon-tok-1234", "secret-pw", "10.0.0.9"} {
		if strings.Contains(out, secret) {
			t.Errorf("the log carries %q:\n%s", secret, out)
		}
	}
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
	if n := h.dt.baselineCalls.Load() + h.dt.firstRunCalls.Load() + h.dt.copyJobsCalls.Load(); n != 0 {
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
	h.srv.secretNamespace, h.srv.secretRelease = "dbtrail", "dbtrail"
	_, st, body := h.status(t, instanceQuery, "tok")
	d := st.DBTrail
	if d.Server == nil || d.Server.State != "stopped" || d.Copy == nil || d.Copy.State != copyNone || d.Copy.Command != "kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns" || d.PortLine != "" {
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
	if c == nil || c.Command != "kubectl -n '<namespace>' exec '<release>-0' -- dbtrail snapshot run -- '-x; $(id)'" || c.Reason != "To see why, run dbtrail snapshot status -- '-x; $(id)' in the DBTrail pod." {
		t.Fatalf("%s", body)
	}
}

// DBTrail's texts the tab shows are one line; a progress line is cut to
// maxCopyText, and a statement is shown whole or not at all.
func TestCopyTextsBounded(t *testing.T) {
	line := strings.Repeat("reading the tables: 1 of 2 read\n", 100)
	v, _ := copyFromBaseline(baselineState{State: "running", Progress: &struct {
		Line string `json:"line"`
	}{Line: line}}, "cmd")
	// 300 characters: nine whole "reading the tables: 1 of 2 read " (32 each)
	// and the first 12 of the tenth, then the mark of the cut.
	want := strings.Repeat("reading the tables: 1 of 2 read ", 9) + "reading the ..."
	if len(v.Line) != 303 || v.Line != want {
		t.Errorf("line: %d %q", len(v.Line), v.Line)
	}
	// A grant of spaces says no statement: the generic sentence. So does one
	// over the bound, which is never cut.
	for _, g := range []string{"  ", "GRANT SELECT ON *.* TO '" + strings.Repeat("x", maxCopyText) + "'@'%';"} {
		v, _ = copyFromBaseline(baselineState{State: "failed", Failure: &copyFailure{Kind: "missing_permission", Grant: g}}, "cmd")
		if v.Reason != "To see why, run cmd in the DBTrail pod." {
			t.Errorf("grant %.20q: %q", g, v.Reason)
		}
	}
	// One that fits, on several lines, is shown on one.
	v, _ = copyFromBaseline(baselineState{State: "failed", Failure: &copyFailure{Kind: "missing_permission", Grant: "GRANT RELOAD\n  ON *.* TO 'd'@'%';"}}, "cmd")
	if !strings.HasSuffix(v.Reason, "Run this on the database: GRANT RELOAD ON *.* TO 'd'@'%';") {
		t.Errorf("grant on lines: %q", v.Reason)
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
	defer close(release)
	h.srv.dbtrail = newDBTrailClient(s.URL, "mon-tok-1234")
	done := make(chan statusResponse, 1)
	go func() {
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		done <- resp
	}()
	// Both are asked before either answers; asked one after the other, the
	// second never comes while the first waits.
	got := map[string]bool{}
	for len(got) < 2 {
		select {
		case p := <-seen:
			got[p] = true
		case <-time.After(3 * time.Second):
			t.Fatalf("asked only %v while the first read waited: the reads are not side by side", got)
		}
	}
	release <- struct{}{}
	release <- struct{}{}
	select {
	case resp := <-done:
		if resp.DBTrail.Copy == nil || resp.DBTrail.Copy.State != copyReady {
			t.Fatalf("copy %+v", resp.DBTrail.Copy)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no answer")
	}
}

// Twenty tabs reading the status at once log the copy's state once: the
// lock in copyLogs holds under the race detector.
func TestCopyLogOnceUnderConcurrentReads(t *testing.T) {
	var buf safeBuffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.baselineStatus, h.dt.firstRunRaw = 403, firstRunCheckError
	mux := newMux(h.srv)
	var wg sync.WaitGroup
	codes := make(chan int, 20)
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/api/status?namespace=ns&instance=db", nil)
			req.Header.Set("Authorization", "Bearer tok")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			codes <- rec.Code
		}()
	}
	wg.Wait()
	close(codes)
	for c := range codes {
		if c != http.StatusOK {
			t.Errorf("status %d", c)
		}
	}
	if n := strings.Count(buf.String(), "dbtrail copy of server id1:"); n != 1 {
		t.Errorf("logged %d times:\n%s", n, buf.String())
	}
}

// safeBuffer is a bytes.Buffer the log and the test can share.
type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
