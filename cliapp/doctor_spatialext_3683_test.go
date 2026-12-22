package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
)

const unreachableDSN = "nouser:nopass@tcp(127.0.0.1:1)/"

// runDoctorCmd runs `bintrail doctor` against an unreachable source, through
// the real command, in format.
func runDoctorCmd(t *testing.T, format string) string {
	t.Helper()
	prevOut, prevSrc, prevDir, prevFmt, prevIdx := doctorOut, docSourceDSN, docStagingDir, docFormat, docIndexDSN
	t.Cleanup(func() {
		doctorOut, docSourceDSN, docStagingDir, docFormat, docIndexDSN = prevOut, prevSrc, prevDir, prevFmt, prevIdx
	})
	var buf bytes.Buffer
	doctorOut, docSourceDSN, docStagingDir, docFormat, docIndexDSN = &buf, unreachableDSN, "", format, ""
	doctorCmd.SetContext(context.Background())
	_ = runDoctor(doctorCmd, nil)
	return buf.String()
}

// TestDoctorCommandReportsTheSpatialExtension (#3683): `bintrail doctor`
// prints one line about DuckDB's spatial extension file, through the real
// command, naming the path it looked for. With nothing there it is a skipped
// line; with this build's file there, a pass.
func TestDoctorCommandReportsTheSpatialExtension(t *testing.T) {
	// The home folder is what this test is about: no shared folder, even on
	// a machine that has a /var/lib/dbtrail-duckdb.
	sharedPrev := duckdbext.SetSystemDir("")
	t.Cleanup(func() { duckdbext.SetSystemDir(sharedPrev) })
	base := t.TempDir()
	t.Setenv(duckdbext.DirEnv, base)
	eng := engine.Identify()
	want, err := duckdbext.Path("spatial", duckdbext.Options{Engine: eng})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(want, base+string(filepath.Separator)) {
		t.Fatalf("Path() = %s, not under %s", want, base)
	}

	out := runDoctorCmd(t, "text")
	var lines []string
	for l := range strings.SplitSeq(out, "\n") {
		if strings.Contains(l, doctor.SpatialExtensionCheckName) {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "- ") || !strings.Contains(lines[0], "not installed: looked for "+want+"; folder from the environment variable "+duckdbext.DirEnv) ||
		!strings.Contains(lines[0], "a statement that calls one of its ST_ functions") {
		t.Fatalf("spatial extension line: %q\n%s", lines, out)
	}

	var rep doctor.Report
	if err := json.Unmarshal([]byte(runDoctorCmd(t, "json")), &rep); err != nil {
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

	if err := os.MkdirAll(filepath.Dir(want), 0o755); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 512)
	copy(b[3*32:], "CPP")
	copy(b[5*32:], eng.Version)
	copy(b[6*32:], eng.Platform)
	copy(b[7*32:], "4")
	if err := os.WriteFile(want, b, 0o644); err != nil {
		t.Fatal(err)
	}
	if out := runDoctorCmd(t, "text"); !strings.Contains(out, "✓ "+doctor.SpatialExtensionCheckName+" (found at "+want+"; folder from ") {
		t.Fatalf("with the file there:\n%s", out)
	}
}

// TestDoctorSpatialLineMovesNoWarningOrFailure: the line adds one pass or
// one skip and nothing else; the warning and failure counts, which scripts
// read, are the same as a report without it.
func TestDoctorSpatialLineMovesNoWarningOrFailure(t *testing.T) {
	// The home folder is what this test is about: no shared folder, even on
	// a machine that has a /var/lib/dbtrail-duckdb.
	sharedPrev := duckdbext.SetSystemDir("")
	t.Cleanup(func() { duckdbext.SetSystemDir(sharedPrev) })
	for _, setup := range []func(t *testing.T){
		// The file missing, then the folder not decidable.
		func(t *testing.T) { t.Setenv(duckdbext.DirEnv, t.TempDir()) },
		func(t *testing.T) { t.Setenv(duckdbext.DirEnv, "relative/ext") },
	} {
		setup(t)
		report := func(checks []func(context.Context) doctor.CheckResult) doctor.Report {
			var buf bytes.Buffer
			_ = runDoctorTo(context.Background(), &buf, "json", unreachableDSN, "", "", 0, "", nil, "", "", "", checks...)
			var rep doctor.Report
			if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
				t.Fatalf("%v\n%s", err, buf.String())
			}
			return rep
		}
		with := doctorOptInChecks("", "", 0, "", unreachableDSN, "")
		// The spatial check is found by the name it reports, not by its
		// place in the list, so a check added after it does not make this
		// compare the wrong pair.
		var without []func(context.Context) doctor.CheckResult
		for _, c := range with {
			if c(context.Background()).Name != doctor.SpatialExtensionCheckName {
				without = append(without, c)
			}
		}
		if len(without) != len(with)-1 {
			t.Fatalf("%d of %d opt-in checks are not the spatial line, want exactly one to be", len(without), len(with))
		}
		a, b := report(with), report(without)
		if a.Warnings != b.Warnings || a.Failed != b.Failed || a.Optional != b.Optional || a.Passed+a.Skipped != b.Passed+b.Skipped+1 || len(a.Checks) != len(b.Checks)+1 {
			t.Fatalf("with the line %+v, without %+v", counts(a), counts(b))
		}
	}
}

func counts(r doctor.Report) [5]int {
	return [5]int{r.Passed, r.Failed, r.Warnings, r.Skipped, r.Optional}
}

// TestSpatialProbeNamesTheOptionFile: duckdb-extension-dir in dbtrail.cnf
// reaches the probe, and a bad value there is reported as that line of the
// file, not as an environment variable nobody set.
func TestSpatialProbeNamesTheOptionFile(t *testing.T) {
	// The home folder is what this test is about: no shared folder, even on
	// a machine that has a /var/lib/dbtrail-duckdb.
	sharedPrev := duckdbext.SetSystemDir("")
	t.Cleanup(func() { duckdbext.SetSystemDir(sharedPrev) })
	t.Setenv(duckdbext.DirEnv, "")
	os.Unsetenv(duckdbext.DirEnv)
	cnf := func(value string) string {
		p := filepath.Join(t.TempDir(), "dbtrail.cnf")
		if err := os.WriteFile(p, []byte("[dbtrail]\nduckdb-extension-dir = "+value+"\n"), 0o640); err != nil {
			t.Fatal(err)
		}
		return p
	}

	dir := t.TempDir()
	p := cnf(dir + "/")
	undo := cli.LoadOptionFileForTest(p)
	r := probeSpatial()
	undo()
	origin := "line 2 of " + p + " (duckdb-extension-dir)"
	if r.State != duckdbext.StateMissing || r.From != origin || !strings.HasPrefix(r.Path, dir+string(filepath.Separator)) {
		t.Fatalf("from the file: %+v", r)
	}

	// A line with no value is a line somebody wrote: refused, naming it,
	// never the home folder in silence. Spaces without quotes and a lone
	// comment both leave the value empty.
	for _, value := range []string{"", "    ", "# TODO"} {
		p := cnf(value)
		undo := cli.LoadOptionFileForTest(p)
		r := probeSpatial()
		undo()
		origin := "line 2 of " + p + " (duckdb-extension-dir)"
		if r.State != duckdbext.StateUnknown || r.From != origin || r.Path != "" || !strings.Contains(r.Reason, origin+" is empty") {
			t.Fatalf("duckdb-extension-dir = %q in the file: %+v", value, r)
		}
	}
	// The same empty value from the environment alone is nothing chosen.
	t.Setenv(duckdbext.DirEnv, "")
	t.Setenv("HOME", t.TempDir())
	if r := probeSpatial(); r.State != duckdbext.StateMissing || r.From != duckdbext.FromHome {
		t.Fatalf("an empty variable: %+v", r)
	}
	os.Unsetenv(duckdbext.DirEnv)

	p = cnf("relative/ext")
	undo = cli.LoadOptionFileForTest(p)
	r = probeSpatial()
	undo()
	origin = "line 2 of " + p + " (duckdb-extension-dir)"
	if r.State != duckdbext.StateUnknown || r.From != origin || !strings.Contains(r.Reason, origin+` is "relative/ext", a relative path`) || strings.Contains(r.Reason, "environment variable") {
		t.Fatalf("a relative value in the file: %+v", r)
	}
}

// TestStatusAsksForTheSpatialExtension: this binary hands the shared status
// command the probe (bintrail-pg does not; see its own test).
func TestStatusAsksForTheSpatialExtension(t *testing.T) {
	// The home folder is what this test is about: no shared folder, even on
	// a machine that has a /var/lib/dbtrail-duckdb.
	sharedPrev := duckdbext.SetSystemDir("")
	t.Cleanup(func() { duckdbext.SetSystemDir(sharedPrev) })
	if cli.StatusExtensions == nil {
		t.Fatal("cli.StatusExtensions is not set by the core binary")
	}
	t.Setenv(duckdbext.DirEnv, t.TempDir())
	if got := cli.StatusExtensions(); len(got) != 1 || got[0].Name != "spatial" || got[0].State != duckdbext.StateMissing {
		t.Fatalf("StatusExtensions() = %+v", got)
	}
}
