package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// TestDoctorCommandReportsTheSpatialExtension (#3683): `bintrail doctor`
// prints one line about DuckDB's spatial extension file, through the real
// command, naming the path it looked for. With nothing there it is a skipped
// line and the warning count does not move; nothing reaches the network.
func TestDoctorCommandReportsTheSpatialExtension(t *testing.T) {
	base := t.TempDir()
	t.Setenv(duckdbext.DirEnv, base)
	want, err := duckdbext.Path("spatial")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(want, base+string(filepath.Separator)) {
		t.Fatalf("Path() = %s, not under %s", want, base)
	}
	prevOut, prevSrc, prevDir, prevFmt, prevIdx := doctorOut, docSourceDSN, docStagingDir, docFormat, docIndexDSN
	t.Cleanup(func() {
		doctorOut, docSourceDSN, docStagingDir, docFormat, docIndexDSN = prevOut, prevSrc, prevDir, prevFmt, prevIdx
	})
	run := func(format string) string {
		var buf bytes.Buffer
		doctorOut, docSourceDSN, docStagingDir, docFormat, docIndexDSN = &buf, "nouser:nopass@tcp(127.0.0.1:1)/", "", format, ""
		doctorCmd.SetContext(context.Background())
		_ = runDoctor(doctorCmd, nil)
		return buf.String()
	}

	out := run("text")
	var lines []string
	for l := range strings.SplitSeq(out, "\n") {
		if strings.Contains(l, doctor.SpatialExtensionCheckName) {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "- ") || !strings.Contains(lines[0], "not installed: looked for "+want) ||
		!strings.Contains(lines[0], "folder from "+duckdbext.DirEnv) || !strings.Contains(lines[0], "for information only") {
		t.Fatalf("spatial extension line: %q\n%s", lines, out)
	}

	var rep doctor.Report
	if err := json.Unmarshal([]byte(run("json")), &rep); err != nil {
		t.Fatal(err)
	}
	var got *doctor.CheckResult
	for i := range rep.Checks {
		if rep.Checks[i].Name == doctor.SpatialExtensionCheckName {
			got = &rep.Checks[i]
		}
	}
	if got == nil || got.Status != doctor.StatusSkip || !strings.Contains(got.Detail, want) {
		t.Fatalf("JSON check = %+v", got)
	}

	// A file there with this build's footer is a pass.
	if err := os.MkdirAll(filepath.Dir(want), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(want, nativeExtension(t), 0o644); err != nil {
		t.Fatal(err)
	}
	out = run("text")
	if !strings.Contains(out, "✓ "+doctor.SpatialExtensionCheckName+" (found at "+want+" (folder from "+duckdbext.DirEnv+")") {
		t.Fatalf("with the file there:\n%s", out)
	}
}

// nativeExtension is 512 bytes of footer naming this build's engine.
func nativeExtension(t *testing.T) []byte {
	t.Helper()
	v, err := duckdbext.Version()
	if err != nil {
		t.Fatal(err)
	}
	p, err := duckdbext.Platform()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 512)
	copy(b[3*32:], "CPP")
	copy(b[5*32:], v)
	copy(b[6*32:], p)
	copy(b[7*32:], "4")
	return b
}
