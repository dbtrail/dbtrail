package console

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestBaselineRefreshNote_saysWhatTheBackgroundRewritesSaved (#3681): a
// refresh that took a table from a rewrite prepared in the background says so,
// drawn by the real page code from a status Go marshals. Those tables are among
// the refreshed ones (the partition with the reused count holds), and a run
// that took none reads exactly as before.
func TestBaselineRefreshNote_saysWhatTheBackgroundRewritesSaved(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv(requireNodeEnv) != "" {
			t.Fatalf("%s is set and node is not on PATH", requireNodeEnv)
		}
		t.Skip("node is not installed")
	}
	marshal := func(st BaselineStatus) string {
		b, err := json.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	at := "2026-12-19T20:18:52Z"
	appJS, err := filepath.Abs("assets/app.js")
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + `
const note = vm.runInContext("baselineRefreshNote", ctx);
console.log(JSON.stringify({
  one: note(` + marshal(BaselineStatus{State: "succeeded", FinishedAt: at, Tables: 5, Carried: 2, StagedRewrites: 1}) + `)._text,
  two: note(` + marshal(BaselineStatus{State: "succeeded", FinishedAt: at, Tables: 3, StagedRewrites: 2}) + `)._text,
  none: note(` + marshal(BaselineStatus{State: "succeeded", FinishedAt: at, Tables: 5, Carried: 2}) + `)._text,
}));
`
	path := filepath.Join(t.TempDir(), "staged.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got struct{ One, Two, None string }
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%v\n%s", err, raw)
	}
	want := map[string]string{
		"one":  "Automatic refresh at 2026-12-19 20:18:52 UTC: 3 table(s) refreshed (1 from a rewrite prepared in the background), 2 unchanged and reused.",
		"two":  "Automatic refresh at 2026-12-19 20:18:52 UTC: 3 table(s) refreshed (2 from a rewrite prepared in the background).",
		"none": "Automatic refresh at 2026-12-19 20:18:52 UTC: 3 table(s) refreshed, 2 unchanged and reused.",
	}
	for name, text := range map[string]string{"one": got.One, "two": got.Two, "none": got.None} {
		if text != want[name] {
			t.Errorf("%s:\n got %q\nwant %q", name, text, want[name])
		}
	}
	if strings.Contains(got.None, "background") {
		t.Errorf("a run that took no prepared rewrite mentions one: %q", got.None)
	}
}

// The status field the note reads is the one Go writes.
func TestBaselineStatus_stagedRewritesOnTheWire(t *testing.T) {
	raw, err := json.Marshal(BaselineStatus{State: "succeeded", StagedRewrites: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"staged_rewrites":2`) {
		t.Fatalf("BaselineStatus lacks staged_rewrites: %s", raw)
	}
	if !strings.Contains(readAsset(t, "app.js"), "rf.staged_rewrites") {
		t.Error("app.js does not read rf.staged_rewrites, so the count never reaches the page")
	}
	raw, err = json.Marshal(BaselineStatus{State: "succeeded"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "staged_rewrites") {
		t.Errorf("a zero count is on the wire: %s", raw)
	}
}
