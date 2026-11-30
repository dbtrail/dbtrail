package consoleapp

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
)

func pgFixReport(block string) *console.DoctorReport {
	return &console.DoctorReport{
		Failed: 2, Warnings: 1, Passed: 1,
		Checks: []console.DoctorCheck{
			{Name: "Source connection", Status: "pass"},
			{Name: "Publication coverage", Status: "fail", Detail: `publication "p" does not exist`, Remediation: "Create or extend the publication.", InFixBlock: true},
			{Name: "Replication slot health", Status: "fail", Detail: "wal_status=lost", Remediation: "Re-baseline:\n  1. reset"},
			{Name: "Read access to the published tables", Status: "warn", Detail: "no SELECT", Remediation: "Run this:", Statements: []string{"GRANT ..."}, InFixBlock: true},
		},
		FixBlock: block,
	}
}

// Without a block, the checks print as they always did: InFixBlock alone
// changes nothing.
func TestPrintChecksPGNoFixBlockUnchanged(t *testing.T) {
	var out bytes.Buffer
	if failed := printChecks(&out, pgFixReport(""), false); failed != 2 {
		t.Errorf("failed = %d", failed)
	}
	want := "  ok    Source connection\n" +
		"  FAIL  Publication coverage\n" +
		"        publication \"p\" does not exist\n" +
		"        Create or extend the publication.\n" +
		"  FAIL  Replication slot health\n" +
		"        wal_status=lost\n" +
		"        Re-baseline:\n" +
		"          1. reset\n" +
		"  warn  Read access to the published tables\n" +
		"        no SELECT\n" +
		"        Run this:\n" +
		"        GRANT ...\n"
	if out.String() != want {
		t.Errorf("output:\n%s\nwant:\n%s", out.String(), want)
	}
}

// With a block: a check whose remedy is in it says what is wrong and that
// the block fixes it; another keeps its own remedy; the notes come
// before the block, which is not indented, as it is pasted; what to do once it
// ran comes after.
func TestPrintChecksPGFixBlock(t *testing.T) {
	block := "PGDATABASE='shop' psql -X -v ON_ERROR_STOP=1 --single-transaction <<'DBTRAIL_FIX'\nCREATE PUBLICATION \"p\" FOR TABLE\n  \"public\".\"t\";\nDBTRAIL_FIX\n"
	var out bytes.Buffer
	r := pgFixReport(block)
	r.FixBlockNotes, r.FixBlockAfter = []string{"Decide: x."}, []string{"Restart."}
	printChecks(&out, r, false)
	want := "  ok    Source connection\n" +
		"  FAIL  Publication coverage\n" +
		"        publication \"p\" does not exist\n" +
		"        The block below fixes this, or a note says what is left to you.\n" +
		"  FAIL  Replication slot health\n" +
		"        wal_status=lost\n" +
		"        Re-baseline:\n" +
		"          1. reset\n" +
		"  warn  Read access to the published tables\n" +
		"        no SELECT\n" +
		"        The block below fixes this, or a note says what is left to you.\n" +
		"  note  Decide: x.\n" +
		"\n" + pgFixBlockIntro + "\n\n" + strings.TrimSuffix(block, "\n") + "\n" +
		"\nThen:\n  Restart.\n"
	if out.String() != want {
		t.Errorf("output:\n%s\nwant:\n%s", out.String(), want)
	}
	for _, no := range []string{"MySQL", "Create or extend", "GRANT ..."} {
		if strings.Contains(out.String(), no) {
			t.Errorf("output has %q:\n%s", no, out.String())
		}
	}
}

// The note that no block could be made is said once a check failed.
func TestPrintChecksPGFixBlockNote(t *testing.T) {
	r := pgFixReport("")
	r.FixBlockNotes = []string{"DBTrail could not put the fixes together in one block (x), so each check says its own."}
	var out bytes.Buffer
	printChecks(&out, r, false)
	if !strings.HasSuffix(out.String(), "        GRANT ...\n  note  "+r.FixBlockNotes[0]+"\n") {
		t.Errorf("output:\n%s", out.String())
	}
	r.Failed = 0
	out.Reset()
	printChecks(&out, r, false)
	if strings.Contains(out.String(), "could not put") {
		t.Errorf("a note with nothing failed:\n%s", out.String())
	}
}
