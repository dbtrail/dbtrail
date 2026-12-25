package console

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestFirstRunSaysWhetherASnapshotExists is #3801. The snapshot step says a
// snapshot exists only by being done, and a full read that runs or failed
// outranks that: the step then reads running or failed, and a client could
// not tell from it whether an older snapshot is there to read. The step now
// carries snapshot_exists in every state, through the real route and the
// real reading of the server's own folder, and its state does not change.
func TestFirstRunSaysWhetherASnapshotExists(t *testing.T) {
	srv, ctrl := newBaselineTriggerServer(t)
	srv.monitorCtrl.(*stubMonitorCtrl).status = MonitorStatus{State: "stopped"}
	// A folder of its own per server: two servers on one folder are refused
	// every write (#1684), and such a server lists no snapshot step.
	folder := func(t *testing.T, snapshot bool) string {
		t.Helper()
		dir := t.TempDir()
		if !snapshot {
			return dir
		}
		table := filepath.Join(dir, "2026-09-22T11-52-50Z", "shop")
		if err := os.MkdirAll(table, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, f := range []string{filepath.Join(table, "orders.parquet"), filepath.Join(dir, "2026-09-22T11-52-50Z", "_SUCCESS")} {
			if err := os.WriteFile(f, nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if ok, err := hasCompleteSnapshot(context.Background(), dir); !ok || err != nil {
			t.Fatalf("the folder built here holds no complete snapshot: %v %v", ok, err)
		}
		return dir
	}
	n := 0
	step := func(t *testing.T, e ServerEntry, st BaselineStatus) (FirstRunStep, map[string]any) {
		t.Helper()
		n++
		e.Name, e.SourceDSN = "s"+strconv.Itoa(n), "src:srcpw@tcp(127.0.0.1:2)/"
		ctrl.status = st
		rec, body := doServersReq(t, srv, "GET", "/api/servers/"+addByHand(t, srv.cm.reg, e).ID+"/first-run", "")
		var rep FirstRunReport
		var raw struct {
			Steps []map[string]any `json:"steps"`
		}
		if rec.Code != 200 || json.Unmarshal(body, &rep) != nil || json.Unmarshal(body, &raw) != nil || len(rep.Steps) == 0 {
			t.Fatalf("first-run = %d %s", rec.Code, body)
		}
		// Only the snapshot step carries the field.
		for _, s := range raw.Steps[:len(raw.Steps)-1] {
			if _, ok := s["snapshot_exists"]; ok {
				t.Errorf("step %v carries snapshot_exists", s["name"])
			}
		}
		last := rep.Steps[len(rep.Steps)-1]
		if last.Name != backupStepName {
			t.Fatalf("last step = %+v", last)
		}
		return last, raw.Steps[len(raw.Steps)-1]
	}
	for _, c := range []struct {
		name      string
		status    BaselineStatus
		wantState string
	}{
		{"running", BaselineStatus{State: "running"}, firstRunRunning},
		{"failed", BaselineStatus{State: "failed", LastError: "no space left on device"}, firstRunFailed},
		{"idle", BaselineStatus{State: "idle"}, ""},
	} {
		for _, f := range []struct {
			name string
			want bool
		}{{"a snapshot in the folder", true}, {"an empty folder", false}} {
			t.Run(c.name+", "+f.name, func(t *testing.T) {
				got, raw := step(t, ServerEntry{BaselineDir: folder(t, f.want)}, c.status)
				want := c.wantState
				if want == "" {
					want = map[bool]string{true: firstRunDone, false: firstRunWaiting}[f.want]
				}
				if got.State != want {
					t.Errorf("state = %q, want %q", got.State, want)
				}
				if raw["snapshot_exists"] != f.want {
					t.Errorf("snapshot_exists = %v, want %v (%v)", raw["snapshot_exists"], f.want, raw)
				}
				if c.name == "failed" && (got.Detail != "no space left on device" || !got.SnapshotFailed) {
					t.Errorf("the failed step lost its error: %+v", got)
				}
			})
		}
	}
	// This process's read left a snapshot: no folder is read, and the field
	// is true all the same.
	t.Run("published by this process", func(t *testing.T) {
		srv.snapshotLister = func(context.Context, string) (bool, error) {
			t.Error("the folder was read")
			return false, nil
		}
		defer func() { srv.snapshotLister = nil }()
		for _, st := range []BaselineStatus{{State: "succeeded"}, {State: "failed", Published: true, LastError: "upload refused"}} {
			got, raw := step(t, ServerEntry{BaselineDir: t.TempDir()}, st)
			if got.State != firstRunDone || raw["snapshot_exists"] != true {
				t.Errorf("%+v: step = %v", st, raw)
			}
		}
	})
	// A folder that could not be read is not a folder with no snapshot: the
	// field is left out, and the step says why as before.
	t.Run("a folder that could not be read", func(t *testing.T) {
		srv.snapshotLister = func(context.Context, string) (bool, error) { return false, errors.New("AccessDenied") }
		defer func() { srv.snapshotLister = nil }()
		for _, st := range []BaselineStatus{{State: "running"}, {State: "failed", LastError: "x"}, {State: "idle"}} {
			got, raw := step(t, ServerEntry{BaselineDir: t.TempDir()}, st)
			if _, ok := raw["snapshot_exists"]; ok {
				t.Errorf("%s: snapshot_exists = %v, want it left out", st.State, raw["snapshot_exists"])
			}
			if !strings.Contains(got.Detail+got.Note, "Could not check for an existing snapshot: AccessDenied") {
				t.Errorf("%s: step = %+v", st.State, got)
			}
		}
	})
	// A server the console cannot take a full read for (no job of its own).
	t.Run("full reads off", func(t *testing.T) {
		srv.baselineCtrl = nil
		for _, want := range []bool{true, false} {
			_, raw := step(t, ServerEntry{BaselineDir: folder(t, want)}, BaselineStatus{})
			if raw["snapshot_exists"] != want {
				t.Errorf("snapshot_exists = %v, want %v (%v)", raw["snapshot_exists"], want, raw)
			}
		}
	})
}
