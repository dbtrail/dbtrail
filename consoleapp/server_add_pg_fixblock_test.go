package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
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

const (
	fixWalBlock = "env psql <<'DBTRAIL_FIX' && env psql -X -v ON_ERROR_STOP=1 -c \"ALTER SYSTEM SET wal_level = 'logical'\"\n" +
		"ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\nCREATE PUBLICATION \"p\" FOR TABLE\n  ONLY \"public\".\"a\";\nDBTRAIL_FIX\n"
	fixPubBlock  = "env psql <<'DBTRAIL_FIX'\nALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\nSELECT 1 \\gset\n\\if :x\nCREATE PUBLICATION \"p\" FOR TABLE\n  ONLY \"public\".\"a\";\n\\endif\nDBTRAIL_FIX\n"
	fixFullBlock = "env psql <<'DBTRAIL_FIX'\nGRANT USAGE ON SCHEMA \"s\" TO \"d\";\nGRANT SELECT ON TABLE \"s\".\"a\" TO \"d\";\nALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\nALTER TABLE \"public\".\"b\" REPLICA IDENTITY FULL;\nDBTRAIL_FIX\n"
)

var (
	fixOK    = console.DoctorCheck{Name: "Source PostgreSQL connection", Status: "pass"}
	fixSkip  = console.DoctorCheck{Name: "Replication slot health", Status: "skip", Detail: "no slot", Remediation: "Normal."}
	fixSkip2 = console.DoctorCheck{Name: "REPLICA IDENTITY FULL", Status: "skip", Detail: "requires wal_level=logical"}
	fixTip   = console.DoctorCheck{Name: "Something", Status: "warn", Optional: true, Detail: "could be on"}
	fixWal   = console.DoctorCheck{Name: "wal_level = logical", Status: "fail",
		Detail:      `pgcapture: wal_level is "replica", must be 'logical' for logical replication: wal_level is not 'logical'`,
		Remediation: "Set wal_level=logical in postgresql.conf and restart the server (this setting is not reloadable)."}
	fixNoPub = console.DoctorCheck{Name: "Publication coverage", Status: "fail", Detail: `pgcapture: publication "p" does not exist`, Remediation: "Create or extend the publication."}
	fixPub   = console.DoctorCheck{Name: "Publication coverage", Status: "fail", Detail: `publication "p" does not publish UPDATE: run ALTER PUBLICATION "p" SET (publish = 'x')`, Remediation: "Create or extend the publication."}
	fixFull  = console.DoctorCheck{Name: "REPLICA IDENTITY FULL", Status: "fail", Detail: "2 tables are not at REPLICA IDENTITY FULL: a, b",
		Remediation: "Run this on the database:\n\n  ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n  ALTER TABLE \"public\".\"b\" REPLICA IDENTITY FULL;\n\nCapture starts by itself."}
	fixDeferrable = console.DoctorCheck{Name: "Primary keys are not deferrable", Status: "fail", Detail: "1 table has a DEFERRABLE key", Remediation: "Make the key not deferrable."}
	fixRead       = console.DoctorCheck{Name: "Read access to the published tables", Status: "warn", Detail: "The role d cannot read s.a",
		Remediation: "Run this:\n\n  GRANT USAGE ON SCHEMA \"s\" TO \"d\";\n  GRANT SELECT ON TABLE \"s\".\"a\" TO \"d\";\n"}
	fixTruncate = console.DoctorCheck{Name: "Publication publishes TRUNCATE", Status: "warn", Detail: "It does not.", Remediation: "Run this:\n\n  ALTER PUBLICATION \"p\" SET (publish = 'all');\n"}
)

func with(c console.DoctorCheck, remediation string) console.DoctorCheck {
	c.Remediation = remediation
	return c
}

// What `server add` prints when there is a block: what is missing, a line
// each, and whole what the block is not known to do.
func TestServerAddPGFixBlock(t *testing.T) {
	const head = "Checking pg1:5432 as d ...\n"
	const short = head + "\nYour PostgreSQL needs a few changes before DBTrail can record it:\n\n"
	const none, some, may = ". The block does not fix this:\n", ". The block does not fix all of this:\n", ". The block may not fix all of this:\n"
	full := func(left string) string {
		return short + "  FAIL  REPLICA IDENTITY FULL" + left + "        2 tables are not at REPLICA IDENTITY FULL: a, b\n"
	}
	const oneSkip = "\n  1 check could not run yet; it runs the next time.\n"
	for name, c := range map[string]struct {
		checks []console.DoctorCheck
		block  string
		want   string // up to the notes
	}{
		"wal_level":            {[]console.DoctorCheck{fixOK, fixWal, fixSkip, fixSkip2, fixSkip2}, fixWalBlock, short + "  - wal_level is not logical\n\n  2 checks could not run yet; they run the next time.\n"},
		"wal_level, elsewhere": {[]console.DoctorCheck{fixWal}, fixPubBlock + "ALTER SYSTEM SET wal_level = 'logical'\"\n", short + "  FAIL  wal_level = logical" + none + "        " + fixWal.Detail + "\n        " + fixWal.Remediation + "\n"},
		"publication":          {[]console.DoctorCheck{fixOK, fixNoPub, fixSkip, fixSkip2, fixTip}, fixPubBlock, short + "  - the publication does not exist\n" + oneSkip},
		"full":                 {[]console.DoctorCheck{fixOK, fixFull, fixRead}, fixFullBlock, short + "  - 2 tables are not at REPLICA IDENTITY FULL: a, b\n  - The role d cannot read s.a\n"},
		"existing publication": {[]console.DoctorCheck{fixPub, fixTruncate, fixFull, fixDeferrable}, fixFullBlock, short +
			"  - 2 tables are not at REPLICA IDENTITY FULL: a, b\n" +
			"  FAIL  Publication coverage" + none + "        " + fixPub.Detail + "\n        Create or extend the publication.\n" +
			"  warn  Publication publishes TRUNCATE\n        It does not.\n        Run this:\n          ALTER PUBLICATION \"p\" SET (publish = 'all');\n" +
			"  FAIL  Primary keys are not deferrable" + none + "        1 table has a DEFERRABLE key\n        Make the key not deferrable.\n"},
		"a statement the block lacks": {[]console.DoctorCheck{with(fixFull, "Run:\n\n  ALTER TABLE \"public\".\"z\" REPLICA IDENTITY FULL;\n")}, fixFullBlock, full(none) +
			"        Run:\n          ALTER TABLE \"public\".\"z\" REPLICA IDENTITY FULL;\n"},
		"half a statement": {[]console.DoctorCheck{with(fixFull, "  ALTER TABLE \"public\".\"a\"")}, fixFullBlock, full(none) + "          ALTER TABLE \"public\".\"a\"\n"},
		"a list cut short": {[]console.DoctorCheck{with(fixFull, "  ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n\nThe same statement applies to the other 5 tables.\n")}, fixFullBlock,
			full(may) + "          ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n        The same statement applies to the other 5 tables.\n"},
		"a generated column": {[]console.DoctorCheck{with(fixFull, "  ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n\nOn PostgreSQL 18, z has one.")}, fixFullBlock,
			full(some) + "          ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n        On PostgreSQL 18, z has one.\n"},
		"one of two statements": {[]console.DoctorCheck{with(fixFull, "  ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n  ALTER TABLE \"public\".\"z\" REPLICA IDENTITY FULL;")}, fixFullBlock,
			full(some) + "          ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\n          ALTER TABLE \"public\".\"z\" REPLICA IDENTITY FULL;\n"},
		"a generated column and no statement": {[]console.DoctorCheck{with(fixFull, "Run:\n\nOn PostgreSQL 18, z has one.")}, fixFullBlock, full(none) + "        Run:\n        On PostgreSQL 18, z has one.\n"},
		// A name of the source moves no cursor and turns no text around.
		"odd names": {[]console.DoctorCheck{
			{Name: "Replica identity holds the primary key", Status: "fail", Detail: "column id\x1b[2J\r\u202e!$x left out\nhere", Remediation: "  ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;"},
			{Name: "Primary keys are not deferrable", Status: "fail", Detail: "key id\x1b[2J", Remediation: "Drop id\x1b[2J\rx\nor not $y!"}}, fixFullBlock,
			short + "  - column id?[2J??!$x left out here\n  FAIL  Primary keys are not deferrable" + none + "        key id?[2J\n        Drop id?[2J?x\n        or not $y!\n"},
	} {
		t.Run(name, func(t *testing.T) {
			d, c2 := newFakeDaemon(t)
			d.on("POST /api/servers/check", 200, map[string]any{"ok": false, "name": "shop",
				"doctor": console.DoctorReport{Failed: 1, Checks: c.checks, FixNotes: []string{"Decide."}, FixBlock: c.block}})
			in := addInput{Host: "pg1", Port: "5432", User: "d", Password: "p", Flavor: console.FlavorPostgres, Database: "shop", Publication: "p"}
			var out bytes.Buffer
			err := runServerAdd(context.Background(), c2, in, false, &out)
			want := c.want + "\n  note  Decide.\n\n" + pgFixIntro + "\n\n" + c.block + "\n" + pgFixEnd + "\n"
			if out.String() != want {
				t.Errorf("printed:\n%s\nwant:\n%s", out.String(), want)
			}
			if !errors.Is(err, errNotAdded) || !errors.As(err, new(saidError)) {
				t.Errorf("err = %v", err)
			}
			if strings.Contains(out.String(), "MySQL") {
				t.Error("MySQL is named to a PostgreSQL user")
			}
			// -v: every check, as it was.
			var all, checks bytes.Buffer
			err = runServerAdd(context.Background(), c2, in, true, &all)
			printChecks(&checks, &console.DoctorReport{Checks: c.checks, FixNotes: []string{"Decide."}, FixBlock: c.block}, true)
			if want := head + checks.String() + "\nthe database was not added: 1 check failed. Run the block above, read its notes, and run the command again\n"; all.String() != want || !errors.As(err, new(saidError)) {
				t.Errorf("-v: %v\n%s\nwant:\n%s", err, all.String(), want)
			}
		})
	}
}

// A failure with no block is what it was: every check on the output and the
// error for Main to print.
func TestServerAddPGNoFixBlock(t *testing.T) {
	d, c := newFakeDaemon(t)
	d.on("POST /api/servers/check", 200, map[string]any{"ok": false, "name": "shop", "doctor": console.DoctorReport{Failed: 1, FixNotes: []string{"N."},
		Checks: []console.DoctorCheck{{Name: "Source PostgreSQL connection", Status: "fail", Detail: "refused", Remediation: "Check it."}, fixSkip}}})
	var out bytes.Buffer
	err := runServerAdd(context.Background(), c, addInput{Host: "pg1", Port: "5432", User: "d", Password: "p", Flavor: console.FlavorPostgres, Database: "shop", Publication: "p"}, false, &out)
	if want := "Checking pg1:5432 as d ...\n  FAIL  Source PostgreSQL connection\n        refused\n        Check it.\n  skip  Replication slot health\n  note  N.\n"; out.String() != want {
		t.Errorf("printed:\n%s\nwant:\n%s", out.String(), want)
	}
	if errors.As(err, new(saidError)) || err == nil || err.Error() != "the database was not added: 1 check failed. Fix it and run the command again" {
		t.Errorf("err = %v", err)
	}
}

// An output that cannot be written: the error is left for Main to print.
func TestServerAddPGFixBlockOutputFails(t *testing.T) {
	d, c := newFakeDaemon(t)
	d.on("POST /api/servers/check", 200, map[string]any{"ok": false, "name": "shop", "doctor": console.DoctorReport{Failed: 1, Checks: []console.DoctorCheck{fixNoPub}, FixBlock: fixPubBlock}})
	for _, verbose := range []bool{false, true} {
		err := runServerAdd(context.Background(), c, addInput{Host: "pg1", Port: "5432", User: "d", Password: "p", Flavor: console.FlavorPostgres, Database: "shop", Publication: "p"}, verbose, brokenOut{})
		if !errors.Is(err, errNotAdded) || errors.As(err, new(saidError)) || !strings.Contains(err.Error(), "1 check failed") || !strings.Contains(err.Error(), "no space") {
			t.Errorf("verbose %v: err = %v", verbose, err)
		}
	}
}

type brokenOut struct{}

func (brokenOut) Write([]byte) (int, error) { return 0, errors.New("no space") }

// The block and what comes after it go to one output, in order, and the
// command still exits 1: over two, Docker can bring the second one's line
// first.
func TestServerAddPGFixBlockOneOutput(t *testing.T) {
	if args := os.Getenv("BINTRAIL_TEST_SERVER_ADD"); args != "" {
		rootCmd.SetArgs(strings.Split(args, " "))
		os.Exit(Main("test", "none", "unknown"))
	}
	run := func(report console.DoctorReport) (stdout, stderr string, code int) {
		d, c := newFakeDaemon(t)
		d.on("POST /api/servers/check", 200, map[string]any{"ok": false, "name": "shop", "doctor": report})
		cmd := exec.Command(os.Args[0], "-test.run=^TestServerAddPGFixBlockOneOutput$")
		cmd.Env = append(os.Environ(), "HOME="+t.TempDir(), "BINTRAIL_TELEMETRY=0", "DO_NOT_TRACK=1", "BINTRAIL_CONSOLE_TOKEN=tok",
			"BINTRAIL_TEST_SERVER_ADD=server add --url "+c.base+" --flavor postgres -h pg1 -u d --password-stdin -d shop --publication p --no-forward")
		cmd.Stdin = strings.NewReader("secret\n")
		var o, e bytes.Buffer
		cmd.Stdout, cmd.Stderr = &o, &e
		_ = cmd.Run()
		return o.String(), e.String(), cmd.ProcessState.ExitCode()
	}
	o, e, code := run(console.DoctorReport{Failed: 1, Checks: []console.DoctorCheck{fixNoPub}, FixNotes: []string{"N."}, FixBlock: fixPubBlock})
	if code != 1 || e != "" || !strings.HasSuffix(o, fixPubBlock+"\n"+pgFixEnd+"\n") {
		t.Errorf("exit %d, errors %q, output:\n%s", code, e, o)
	}
	// With no block the error is the error output's, as ever.
	o, e, code = run(console.DoctorReport{Failed: 1, Checks: []console.DoctorCheck{fixNoPub}})
	if code != 1 || e != "the database was not added: 1 check failed. Fix it and run the command again\n" || !strings.Contains(o, "FAIL  Publication coverage") {
		t.Errorf("exit %d, errors %q, output:\n%s", code, e, o)
	}
}
