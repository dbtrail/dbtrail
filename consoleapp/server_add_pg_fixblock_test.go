package consoleapp

import (
	"bytes"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
)

// The notes and the block come after the checks, whose own remedies stay; the
// block is printed as it is pasted.
func TestPrintChecksPGFixBlock(t *testing.T) {
	r := &console.DoctorReport{Failed: 1, Checks: []console.DoctorCheck{{Name: "Publication coverage", Status: "fail", Detail: "none", Remediation: "Create it."}}}
	checks := "  FAIL  Publication coverage\n        none\n        Create it.\n"
	for want, set := range map[string]func(){
		checks: func() {},
		checks + "  note  Decide.\n\n" + pgFixIntro + "\n\npsql <<'E'\nX;\nE\n": func() { r.FixNotes, r.FixBlock = []string{"Decide."}, "psql <<'E'\nX;\nE\n" },
	} {
		r.FixNotes, r.FixBlock = nil, ""
		set()
		var out bytes.Buffer
		if n := printChecks(&out, r, false); n != 1 || out.String() != want {
			t.Errorf("%d:\n%s\nwant:\n%s", n, out.String(), want)
		}
	}
}
