package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgbaseline"
)

func everyPoll(t *testing.T) {
	t.Helper()
	old := snapshotNoteEvery
	snapshotNoteEvery = 0
	t.Cleanup(func() { snapshotNoteEvery = old })
}

// The line of #3442, as the daemon writes it on a running read.
var progress3442 = map[string]any{
	"step": "copy", "tables": 167, "tables_done": 40, "bytes": 193273528320, "bytes_done": 55834574848,
	"line": "40 of 167 tables, 52.0 GiB of about 180.0 GiB (about 1.1 GiB/min), about 2 hours left",
}

// `snapshot run` and `snapshot status` show the same line for the same read.
func TestSnapshotRunAndStatusShowTheSameProgress(t *testing.T) {
	fastPoll(t)
	everyPoll(t)
	running := baselineAnswer(map[string]any{"state": "running", "since": "2026-12-03T05:00:00Z", "progress": progress3442})

	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("POST /api/servers/id1/baseline", 202, running)
	d.seq("GET /api/servers/id1/baseline", running, running, baselineAnswer(map[string]any{"state": "succeeded", "tables": 167}))
	d.on(schedPath, 200, refreshSchedule("5m"))
	var run bytes.Buffer
	if err := runSnapshotRun(context.Background(), c, "shop", true, &run); err != nil {
		t.Fatalf("err = %v\n%s", err, run.String())
	}
	t.Logf("snapshot run:\n%s", run.String())

	d2, c2 := newFakeDaemon(t)
	twoServers(d2)
	d2.on("GET /api/servers/id1/baseline", 200, running)
	d2.on(schedPath, 200, refreshSchedule("5m"))
	var status bytes.Buffer
	if err := runSnapshotStatus(context.Background(), c2, "shop", &status); err != nil {
		t.Fatal(err)
	}
	t.Logf("snapshot status:\n%s", status.String())

	line := progress3442["line"].(string)
	if !strings.Contains(run.String(), "Ctrl-C stops the waiting, not the read") {
		t.Errorf("run no longer says what Ctrl-C does:\n%s", run.String())
	}
	if !strings.Contains(run.String(), "\n  still reading: "+line+"\n") {
		t.Errorf("run lacks the progress line:\n%s", run.String())
	}
	if want := "shop: a read is running since 2026-12-03T05:00:00Z: " + line + ".\n"; !strings.HasPrefix(status.String(), want) {
		t.Errorf("status\n got %q\nwant prefix %q", status.String(), want)
	}
}

// A DBTrail that measures nothing (older, or a read not yet writing) keeps
// the line it always printed.
func TestSnapshotRunWithoutProgress(t *testing.T) {
	fastPoll(t)
	everyPoll(t)
	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("POST /api/servers/id1/baseline", 202, baselineAnswer(map[string]any{"state": "running"}))
	d.seq("GET /api/servers/id1/baseline", baselineAnswer(map[string]any{"state": "running"}), baselineAnswer(map[string]any{"state": "succeeded", "tables": 2}))
	d.on(schedPath, 200, refreshSchedule("5m"))
	var out bytes.Buffer
	if err := runSnapshotRun(context.Background(), c, "shop", true, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "  still reading (0s)\n") {
		t.Errorf("output:\n%s", out.String())
	}

	d2, c2 := newFakeDaemon(t)
	twoServers(d2)
	d2.on("GET /api/servers/id1/baseline", 200, baselineAnswer(map[string]any{"state": "running", "since": "2026-12-03T05:00:00Z"}))
	d2.on(schedPath, 200, refreshSchedule("5m"))
	var status bytes.Buffer
	if err := runSnapshotStatus(context.Background(), c2, "shop", &status); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(status.String(), "shop: a read is running since 2026-12-03T05:00:00Z.\n") {
		t.Errorf("status:\n%s", status.String())
	}
}

// A read that fails halfway: the progress it showed, then why it failed.
func TestSnapshotRunFailsHalfway(t *testing.T) {
	fastPoll(t)
	everyPoll(t)
	d, c := newFakeDaemon(t)
	twoServers(d)
	running := baselineAnswer(map[string]any{"state": "running", "progress": progress3442})
	d.on("POST /api/servers/id1/baseline", 202, running)
	d.seq("GET /api/servers/id1/baseline", running, baselineAnswer(map[string]any{"state": "failed", "last_error": "pg baseline: shop.orders: connection reset"}))
	var out bytes.Buffer
	err := runSnapshotRun(context.Background(), c, "shop", true, &out)
	if !errors.Is(err, errSnapshotFailed) || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(out.String(), "still reading: 40 of 167 tables") || strings.Contains(out.String(), "is ready") {
		t.Errorf("output:\n%s", out.String())
	}
}

// server add says the size before the first snapshot, from the daemon's
// answer; any other answer leaves it out and the add stands.
func TestServerAddSaysTheFirstSnapshotSize(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		answer any
		want   string // "" = no line
	}{
		{"sized", 200, map[string]any{"estimate": map[string]any{"tables": 167, "bytes": 193273528320}},
			"shop: 167 tables, about 180.0 GiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at 100 down to 15 MiB/s that takes between about 31 minutes and 3.5 hours, longer on a busy server.\n"},
		{"no tables", 200, map[string]any{"estimate": map[string]any{"tables": 0, "bytes": 0}}, "shop: DBTrail sees no tables to copy yet.\n"},
		{"the size could not be read", 502, map[string]any{"error": "the table sizes could not be read from the source: i/o timeout"}, ""},
		{"an older DBTrail", 404, map[string]any{"error": "not found"}, ""},
		{"snapshots not enabled", 403, map[string]any{"error": "snapshot creation from the web interface is not enabled"}, ""},
		{"an answer with no estimate", 200, map[string]any{}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			d, cl := newFakeDaemon(t)
			d.on("POST /api/servers/identify", 200, map[string]any{"addr": "db1:3306", "flavor": "mysql", "version": "8.0.40"})
			d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "doctor": passReport(), "server": map[string]any{"id": "id9", "name": "shop"}})
			d.on("GET /api/servers/id9/baseline/estimate", c.status, c.answer)
			var out bytes.Buffer
			in := addInput{Host: "db1", Port: "3306", User: "dbtrail", Password: "pw", Name: "shop", FwdUser: "", Schemas: "shop"}
			if err := runServerAdd(context.Background(), cl, in, false, &out); err != nil {
				t.Fatalf("err = %v\n%s", err, out.String())
			}
			next := "Next, the first copy of its tables:  bintrail-console snapshot run shop\n"
			if !strings.HasSuffix(out.String(), c.want+firstSnapshotMachineNote+"\n"+next) {
				t.Errorf("output does not end with\n%q\n%s", c.want+firstSnapshotMachineNote+"\n"+next, out.String())
			}
			if c.want == "" && strings.Count(out.String(), "first snapshot") != 1 {
				t.Errorf("a size line from a failed answer:\n%s", out.String())
			}
			t.Logf("server add:\n%s", out.String())
		})
	}
}

// Against the daemon's real handler and supervisor: the size server add
// prints is the one the read's disk check reads, for MySQL and PostgreSQL,
// and a source that cannot be sized prints nothing and fails nothing.
// estimateDaemon is the daemon's real handler and supervisor over a
// registry holding e alone: an installation serves one database family.
func estimateDaemon(t *testing.T, e console.ServerEntry) (*ctlClient, string) {
	t.Helper()
	reg, err := console.LoadRegistry(t.TempDir() + "/console-servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	added, err := reg.Add(e)
	if err != nil {
		t.Fatal(err)
	}
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg, MonitorCtrl: &stubMonitor{states: map[string]console.MonitorStatus{}}, BaselineCtrl: sup})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &ctlClient{base: ts.URL, token: "tok", hc: ts.Client()}, added.ID
}

func TestServerAddEstimateThroughTheDaemon(t *testing.T) {
	c, myID := estimateDaemon(t, console.ServerEntry{Name: "shop", DSN: "u:p@tcp(127.0.0.1:1)/idx_a", SourceDSN: "src:pw@tcp(127.0.0.1:2)/", BaselineDir: t.TempDir(), Schemas: "shop, crm"})
	pgc, pgID := estimateDaemon(t, console.ServerEntry{Name: "pgshop", DSN: "u:p@tcp(127.0.0.1:1)/idx_b", Flavor: console.FlavorPostgres,
		SourceDSN: "postgres://src:pw@127.0.0.1:3/shop", SourceSlot: "slot", SourcePublication: "pub", BaselineDir: t.TempDir(), Schemas: "public"})

	var mySchemas []string
	var myErr error
	oldMy := dumpSizeEstimateFn
	dumpSizeEstimateFn = func(_ context.Context, _ string, _ config.SSL, schemas []string) (dumpEstimate, error) {
		mySchemas = schemas
		return doctor.DumpEstimate{Tables: 12, Bytes: 3 << 30, DataBytes: 2 << 30}, myErr
	}
	t.Cleanup(func() { dumpSizeEstimateFn = oldMy })
	var pgPub string
	var pgFilters event.Filters
	oldPG := pgCopyEstimateFn
	pgCopyEstimateFn = func(_ context.Context, _ string, pub string, f event.Filters) (pgbaseline.CopyEstimate, error) {
		pgPub, pgFilters = pub, f
		return pgbaseline.CopyEstimate{Tables: 4, Bytes: 500 << 20}, nil
	}
	t.Cleanup(func() { pgCopyEstimateFn = oldPG })

	var out bytes.Buffer
	printFirstSnapshotNext(context.Background(), c, ctlCheckResponse{Name: "shop", Server: &ctlServer{ID: myID}}, firstSnapshotMachineNote, &out)
	if want := "shop: 12 tables, about 3.0 GiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at 100 down to 15 MiB/s that takes between about 1 and 3 minutes, longer on a busy server.\n" + firstSnapshotMachineNote + "\nNext, the first copy of its tables:  bintrail-console snapshot run shop\n"; out.String() != want {
		t.Errorf("mysql\n got %q\nwant %q", out.String(), want)
	}
	if strings.Join(mySchemas, ",") != "shop,crm" {
		t.Errorf("sized the schemas %v, want the read's own", mySchemas)
	}

	out.Reset()
	printFirstSnapshotNext(context.Background(), pgc, ctlCheckResponse{Name: "pgshop", Server: &ctlServer{ID: pgID}}, "", &out)
	if want := "pgshop: 4 tables, about 500.0 MiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at this size that is a short read, longer on a busy server.\nNext, the first copy of its tables:  bintrail-console snapshot run pgshop\n"; out.String() != want {
		t.Errorf("postgres\n got %q\nwant %q", out.String(), want)
	}
	if pgPub != "pub" || !pgFilters.Matches("public", "t") || pgFilters.Matches("other", "t") {
		t.Errorf("sized publication %q with filters %+v, want the snapshot's own", pgPub, pgFilters)
	}
	if strings.Contains(out.String(), "MySQL") {
		t.Errorf("a PostgreSQL server is told about MySQL:\n%s", out.String())
	}

	myErr = errors.New("dial tcp 127.0.0.1:2: connect: connection refused")
	out.Reset()
	printFirstSnapshotNext(context.Background(), c, ctlCheckResponse{Name: "shop", Server: &ctlServer{ID: myID}}, firstSnapshotMachineNote, &out)
	if want := firstSnapshotMachineNote + "\nNext, the first copy of its tables:  bintrail-console snapshot run shop\n"; out.String() != want {
		t.Errorf("unsized\n got %q\nwant %q", out.String(), want)
	}
}
