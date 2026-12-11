//go:build unix

package consoleapp

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/console"
)

// #3606: `export iceberg <server>` finds the server's own index and its
// snapshots in the daemon's list of servers and starts `bintrail export
// iceberg` with them, the index's password in the environment only.

const (
	exportPw3606  = "s3cr3t-Idx-Pw-3606"
	exportDSN3606 = "bintrail:" + exportPw3606 + "@tcp(127.0.0.1:3316)/bintrail_idx_e69649d24ad1846f"
)

// exportFixture is the daemon's folder, with its access file and its list of
// servers, and the snapshot folders the list names.
type exportFixture struct {
	dir, access, registry, snaps string
}

func newExportFixture(t *testing.T) exportFixture {
	t.Helper()
	root := t.TempDir()
	f := exportFixture{dir: filepath.Join(root, "state"), snaps: filepath.Join(root, "state", "snapshots")}
	f.access = filepath.Join(f.dir, console.LocalAccessFileName)
	f.registry = filepath.Join(f.dir, serverRegistryFileName)
	// shop has a snapshot marked complete; both has one from before the
	// marks, which counts as complete; fresh has a folder with none;
	// nofolder has not even the folder; half has one whose read did not
	// finish; other has only a folder that is not a snapshot's.
	for _, d := range []string{"e69649d24ad1846f/2026-12-08T17-29-40Z", "aaaa000000000002", "aaaa000000000006/2026-12-08T17-00-00Z",
		"aaaa000000000009/2026-12-08T18-00-00Z", "aaaa00000000000a/_resolved"} {
		if err := os.MkdirAll(filepath.Join(f.snaps, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range []string{"e69649d24ad1846f/2026-12-08T17-29-40Z/" + baseline.SuccessMarker, "aaaa000000000009/2026-12-08T18-00-00Z/" + baseline.IncompleteMarker} {
		if err := os.WriteFile(filepath.Join(f.snaps, m), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(f.access, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	f.write(t, `version: 1
rotation:
  retain: 7d
servers:
  - id: e69649d24ad1846f
    name: shop
    index_dsn: "`+exportDSN3606+`"
    baseline_dir: `+filepath.Join(f.snaps, "e69649d24ad1846f")+`
    source_dsn: "dbtrail:src-pw@tcp(db:3306)/"
    schemas: shop
    monitor_desired: true
  - id: aaaa000000000002
    name: fresh
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000002"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa000000000002")+`
  - id: aaaa000000000003
    name: nofolder
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000003"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa000000000003")+`
  - id: aaaa000000000004
    name: pg1
    flavor: postgres
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000004"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa000000000004")+`
  - id: aaaa000000000005
    name: Billing
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000005"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa000000000005")+`
    baseline_s3: s3://my-bucket/snapshots/billing
  - id: aaaa000000000006
    name: both
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000006"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa000000000006")+`
    baseline_s3: s3://my-bucket/snapshots/both
  - id: aaaa000000000007
    name: noindex
    baseline_dir: `+filepath.Join(f.snaps, "e69649d24ad1846f")+`
  - id: aaaa000000000008
    name: my shop's
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000008"
  - id: aaaa000000000009
    name: half
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa000000000009"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa000000000009")+`
  - id: aaaa00000000000a
    name: other
    index_dsn: "bintrail:`+exportPw3606+`@tcp(127.0.0.1:3316)/bintrail_idx_aaaa00000000000a"
    baseline_dir: `+filepath.Join(f.snaps, "aaaa00000000000a")+`
`)
	return f
}

func (f exportFixture) write(t *testing.T, text string) {
	t.Helper()
	if err := os.WriteFile(f.registry, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f exportFixture) client() *ctlClient {
	return &ctlClient{accessFile: f.access, base: "http://127.0.0.1:8090"}
}

// exportRun is what the stand-in for exec was given.
type exportRun struct {
	path string
	argv []string
	env  []string
	n    int
	// asked: the programs asked for their version.
	asked []string
}

// exportTestVersion is the version of this command and of the stand-in
// program, unless a test says another.
const exportTestVersion = "0.170.0"

// exportTestDeps stands in for the machine: the bintrail program at its
// place (or none there, when program is ""), of this command's version, a
// caller's environment, and an exec that only records.
func exportTestDeps(run *exportRun, program string, inContainer bool, env ...string) exportDeps {
	return exportDeps{
		program: "/usr/bin/bintrail",
		stat: func(path string) (fs.FileInfo, error) {
			if program == "" || path != "/usr/bin/bintrail" {
				return nil, fs.ErrNotExist
			}
			return os.Stat(os.Args[0]) // a regular file that can be run
		},
		version: func(path string) (string, error) {
			run.asked = append(run.asked, path)
			return exportTestVersion, nil
		},
		ownVersion:  exportTestVersion,
		inContainer: func() bool { return inContainer },
		environ:     func() []string { return env },
		fromEnvFile: func(k string) bool { return k == "FROM_ENV_FILE" },
		exec: func(path string, argv, env []string) error {
			run.path, run.argv, run.env = path, argv, env
			run.n++
			return nil
		},
	}
}

// noSecret3606 fails when text holds the index's password or its DSN.
func noSecret3606(t *testing.T, what, text string) {
	t.Helper()
	if strings.Contains(text, exportPw3606) || strings.Contains(text, "src-pw") {
		t.Errorf("%s holds a password: %q", what, text)
	}
}

func TestExportIceberg3606_startsTheProgramWithTheServersOwnData(t *testing.T) {
	f := newExportFixture(t)
	shopDir := filepath.Join(f.snaps, "e69649d24ad1846f")
	for _, tc := range []struct {
		name, target string
		extra        []string
		wantArgv     []string
		wantDB       string
	}{
		{name: "by name", target: "shop",
			extra:    []string{"--warehouse", "/data/iceberg"},
			wantArgv: []string{"bintrail", "export", "iceberg", "--baseline-dir", shopDir, "--warehouse", "/data/iceberg"},
			wantDB:   "bintrail_idx_e69649d24ad1846f"},
		// Found without regard to capital letters, as every other command.
		{name: "capital letters", target: "SHOP",
			wantArgv: []string{"bintrail", "export", "iceberg", "--baseline-dir", shopDir},
			wantDB:   "bintrail_idx_e69649d24ad1846f"},
		{name: "by id", target: "e69649d24ad1846f",
			wantArgv: []string{"bintrail", "export", "iceberg", "--baseline-dir", shopDir},
			wantDB:   "bintrail_idx_e69649d24ad1846f"},
		// What follows the server reaches the export as it is, in order,
		// empty and odd words included.
		{name: "options as they are", target: "shop",
			extra: []string{"--catalog", "glue", "--warehouse=s3://b/iceberg", "--tables", "shop.orders,shop.customers", "--every", "15m", "--format", "json", "--help", "", "a b", "--", "-x"},
			wantArgv: []string{"bintrail", "export", "iceberg", "--baseline-dir", shopDir,
				"--catalog", "glue", "--warehouse=s3://b/iceberg", "--tables", "shop.orders,shop.customers", "--every", "15m", "--format", "json", "--help", "", "a b", "--", "-x"},
			wantDB: "bintrail_idx_e69649d24ad1846f"},
		// No snapshot folder on this machine, and an S3 location saved.
		{name: "snapshots in S3", target: "billing",
			wantArgv: []string{"bintrail", "export", "iceberg", "--baseline-s3", "s3://my-bucket/snapshots/billing"},
			wantDB:   "bintrail_idx_aaaa000000000005"},
		// Both: the folder of this machine, which holds a snapshot.
		{name: "local before S3", target: "both",
			wantArgv: []string{"bintrail", "export", "iceberg", "--baseline-dir", filepath.Join(f.snaps, "aaaa000000000006")},
			wantDB:   "bintrail_idx_aaaa000000000006"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var run exportRun
			deps := exportTestDeps(&run, "/usr/bin/bintrail", false,
				"HOME=/root", "PATH=/tmp/evil", "AWS_REGION=us-west-2", "BINTRAIL_ICEBERG_CATALOG_TOKEN=tok",
				"BINTRAIL_INDEX_DSN=other:pw@tcp(elsewhere:3306)/bintrail_index", "FROM_ENV_FILE=1", "novalue", "BINTRAIL_NO_WORKDIR_ENV_FILE=0")
			if err := runExportIceberg(f.client(), tc.target, tc.extra, deps); err != nil {
				t.Fatal(err)
			}
			if run.n != 1 || run.path != "/usr/bin/bintrail" {
				t.Fatalf("ran %d time(s), %q", run.n, run.path)
			}
			if !slices.Equal(run.argv, tc.wantArgv) {
				t.Errorf("argv:\n got %q\nwant %q", run.argv, tc.wantArgv)
			}
			// The password is in the environment, once, and nowhere on the
			// command line.
			noSecret3606(t, "the command line", strings.Join(run.argv, "\x00"))
			var dsns []string
			for _, kv := range run.env {
				if v, ok := strings.CutPrefix(kv, "BINTRAIL_INDEX_DSN="); ok {
					dsns = append(dsns, v)
				}
			}
			if len(dsns) != 1 || !strings.HasSuffix(dsns[0], "/"+tc.wantDB) || !strings.Contains(dsns[0], exportPw3606) {
				t.Errorf("BINTRAIL_INDEX_DSN in the environment: %d value(s), want the one of %s", len(dsns), tc.wantDB)
			}
			// The caller's own environment, minus the PATH and what an env
			// file added; and the export is told not to read the env file of
			// the working folder itself, whatever the caller's said.
			if n := strings.Count("\x00"+strings.Join(run.env, "\x00")+"\x00", "\x00BINTRAIL_NO_WORKDIR_ENV_FILE="); n != 1 {
				t.Errorf("BINTRAIL_NO_WORKDIR_ENV_FILE is set %d time(s) in %q", n, run.env)
			}
			for _, want := range []string{"PATH=" + clientPATH, "HOME=/root", "AWS_REGION=us-west-2", "BINTRAIL_ICEBERG_CATALOG_TOKEN=tok", "BINTRAIL_NO_WORKDIR_ENV_FILE=1"} {
				if !slices.Contains(run.env, want) {
					t.Errorf("no %q in the environment %q", want, run.env)
				}
			}
			for _, kv := range run.env {
				if kv == "PATH=/tmp/evil" || strings.HasPrefix(kv, "FROM_ENV_FILE=") || kv == "novalue" || strings.Contains(kv, "elsewhere") {
					t.Errorf("%q reached the export", kv)
				}
			}
		})
	}
}

// Every refusal says what to do, starts nothing, and prints no password.
func TestExportIceberg3606_refusals(t *testing.T) {
	f := newExportFixture(t)
	for _, tc := range []struct {
		name, target string
		extra        []string
		client       *ctlClient
		want         []string
	}{
		{name: "no such server", target: "nope",
			want: []string{`there is no server "nope". The list has: shop, fresh, nofolder, pg1, Billing, both, noindex, my shop's, half, other`}},
		// A name is not trimmed: with a space it is another name.
		{name: "a space before the name", target: " shop", want: []string{`there is no server " shop"`}},
		{name: "an empty name", target: "", want: []string{`there is no server ""`}},
		{name: "PostgreSQL", target: "pg1",
			want: []string{`"pg1" is a PostgreSQL server, and the Iceberg export does not read PostgreSQL servers`}},
		{name: "a folder with no snapshot", target: "fresh",
			want: []string{`"fresh" has no snapshot yet, and the export starts from one. Take it:  bintrail-console snapshot run fresh`}},
		{name: "no snapshot folder", target: "nofolder",
			want: []string{`"nofolder" has no snapshot yet`, "bintrail-console snapshot run nofolder"}},
		// A read in progress, or one that failed: not a snapshot to export,
		// and the commands to use are this program's, not bintrail's.
		{name: "a snapshot that is not complete", target: "half",
			want: []string{`"half" has no complete snapshot yet, and the export starts from one`, "See which:  bintrail-console snapshot status half", "Take it again:  bintrail-console snapshot run half"}},
		{name: "a folder that is not a snapshot's", target: "other",
			want: []string{`"other" has no snapshot yet`}},
		// The command it hands back can be pasted.
		{name: "a name a shell would split", target: "my shop's",
			want: []string{`bintrail-console snapshot run 'my shop'\''s'`}},
		{name: "no index", target: "noindex", want: []string{f.registry + ` names no index for "noindex"`}},
		{name: "--index-dsn", target: "shop", extra: []string{"--warehouse", "/w", "--index-dsn", "x:y@tcp(h)/d"},
			want: []string{"--index-dsn is not given here", "run bintrail export iceberg"}},
		{name: "--index-dsn=", target: "shop", extra: []string{"--index-dsn=x:y@tcp(h)/d"}, want: []string{"--index-dsn is not given here"}},
		{name: "--baseline-dir", target: "shop", extra: []string{"--baseline-dir", "/elsewhere"}, want: []string{"--baseline-dir is not given here"}},
		{name: "--baseline-s3", target: "shop", extra: []string{"--baseline-s3=s3://b/x"}, want: []string{"--baseline-s3 is not given here"}},
		{name: "let in by a token", target: "shop", client: &ctlClient{base: "http://127.0.0.1:8090"},
			want: []string{"was not let in by that file (BINTRAIL_CONSOLE_TOKEN)"}},
		{name: "another machine", target: "shop", client: &ctlClient{base: "https://dbtrail.example.com"},
			want: []string{"https://dbtrail.example.com is another one. Run it there"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var run exportRun
			c := tc.client
			if c == nil {
				c = f.client()
			}
			err := runExportIceberg(c, tc.target, tc.extra, exportTestDeps(&run, "/usr/bin/bintrail", false, "HOME=/root"))
			if err == nil {
				t.Fatalf("no error; ran %q", run.argv)
			}
			if run.n != 0 {
				t.Errorf("the program was started: %q", run.argv)
			}
			if len(run.asked) != 0 {
				t.Errorf("the program was asked for its version: %q", run.asked)
			}
			if strings.Contains(err.Error(), "bintrail dump") || strings.Contains(err.Error(), "bintrail baseline") {
				t.Errorf("the error names commands of another program: %q", err)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q\n does not say %q", err, w)
				}
			}
			noSecret3606(t, "the error", err.Error())
			if strings.Contains(err.Error(), "x:y@") {
				t.Errorf("the error repeats the DSN it was given: %q", err)
			}
		})
	}
	// A PostgreSQL user is never told about another database.
	err := runExportIceberg(f.client(), "pg1", nil, exportTestDeps(&exportRun{}, "/usr/bin/bintrail", false))
	if err == nil || strings.Contains(strings.ToLower(err.Error()), "mysql") || strings.Contains(strings.ToLower(err.Error()), "mariadb") {
		t.Errorf("PostgreSQL refusal: %v", err)
	}
}

// The list of servers is read only as the file the daemon wrote, and what
// is wrong with it is said without quoting it.
func TestExportIceberg3606_theListOfServers(t *testing.T) {
	run := func(f exportFixture) error {
		var r exportRun
		err := runExportIceberg(f.client(), "shop", nil, exportTestDeps(&r, "/usr/bin/bintrail", false))
		if err == nil {
			t.Fatalf("no error; ran %q", r.argv)
		}
		if r.n != 0 {
			t.Errorf("the program was started: %q", r.argv)
		}
		noSecret3606(t, "the error", err.Error())
		return err
	}
	wantErr := func(err error, want string) {
		t.Helper()
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q\n does not say %q", err, want)
		}
	}

	t.Run("missing", func(t *testing.T) {
		f := newExportFixture(t)
		os.Remove(f.registry)
		wantErr(run(f), "there is no list of servers at "+f.registry+". Add a server first:  bintrail-console server add --help")
	})
	t.Run("empty", func(t *testing.T) {
		f := newExportFixture(t)
		f.write(t, "")
		wantErr(run(f), `there is no server "shop": the list is empty`)
	})
	t.Run("not YAML", func(t *testing.T) {
		f := newExportFixture(t)
		f.write(t, "servers:\n  - id: a\n    index_dsn: \"bintrail:"+exportPw3606+"@tcp(h)/d\n   bad indent: [\n")
		err := run(f)
		wantErr(err, f.registry+" could not be read as DBTrail's list of servers")
		if strings.Contains(err.Error(), "yaml:") || strings.Contains(err.Error(), "line ") || strings.Contains(err.Error(), "indent") {
			t.Errorf("the error carries the parser's words: %q", err)
		}
	})
	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root reads every file")
		}
		f := newExportFixture(t)
		if err := os.Chmod(f.registry, 0); err != nil {
			t.Fatal(err)
		}
		wantErr(run(f), "this account may not read "+f.registry+", the list of servers DBTrail keeps. Run the command with sudo")
	})
	t.Run("a link", func(t *testing.T) {
		f := newExportFixture(t)
		real := filepath.Join(t.TempDir(), "real.yaml")
		if err := os.Rename(f.registry, real); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(real, f.registry); err != nil {
			t.Fatal(err)
		}
		wantErr(run(f), "it must be a regular file, not a link")
	})
	t.Run("writable by others", func(t *testing.T) {
		f := newExportFixture(t)
		if err := os.Chmod(f.registry, 0o666); err != nil {
			t.Fatal(err)
		}
		wantErr(run(f), f.registry+" is not a file DBTrail wrote")
	})
	t.Run("a folder", func(t *testing.T) {
		f := newExportFixture(t)
		os.Remove(f.registry)
		if err := os.Mkdir(f.registry, 0o700); err != nil {
			t.Fatal(err)
		}
		wantErr(run(f), f.registry+" is not a file DBTrail wrote")
	})
	t.Run("too large", func(t *testing.T) {
		f := newExportFixture(t)
		f.write(t, "servers: []\n#"+strings.Repeat("x", maxServerRegistrySize))
		wantErr(run(f), f.registry+" is larger than DBTrail writes it")
	})
	t.Run("a snapshot folder that cannot be listed", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root lists every folder")
		}
		f := newExportFixture(t)
		dir := filepath.Join(f.snaps, "e69649d24ad1846f")
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })
		wantErr(run(f), `the snapshots of "shop", in `+dir+`, could not be listed: permission denied`)
	})
}

// With no bintrail program: which package brings it, or, in DBTrail's
// container, the stack's own service and what to set for this server.
func TestExportIceberg3606_noProgram(t *testing.T) {
	f := newExportFixture(t)
	var run exportRun
	err := runExportIceberg(f.client(), "shop", []string{"--warehouse", "/w"}, exportTestDeps(&run, "", false))
	if err == nil || run.n != 0 {
		t.Fatalf("err %v, ran %d", err, run.n)
	}
	t.Logf("no program:\n%s", err)
	for _, want := range []string{
		"export iceberg runs /usr/bin/bintrail, the program of the bintrail package, and it is not on this machine",
		"Install the bintrail package of version 0.170.0 (https://github.com/dbtrail/dbtrail/releases). install-server.sh does that when it is run again",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q\n does not say %q", err, want)
		}
	}
	noSecret3606(t, "the error", err.Error())

	err = runExportIceberg(f.client(), "shop", []string{"--warehouse", "/w"}, exportTestDeps(&run, "", true))
	if err == nil || run.n != 0 {
		t.Fatalf("in a container: err %v, ran %d", err, run.n)
	}
	t.Logf("in DBTrail's container:\n%s", err)
	for _, want := range []string{
		"ran inside DBTrail's container, which has no export program",
		"\n  docker compose --profile iceberg-export run --rm iceberg-export\n",
		"\n  BASELINE_DIR=" + filepath.Join(f.snaps, "e69649d24ad1846f") + "\n",
		"\n  INDEX_DSN=<the DSN of the history store, ending in /bintrail_idx_e69649d24ad1846f>\n",
		exportDocs,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q\n does not say %q", err, want)
		}
	}
	noSecret3606(t, "the error", err.Error())
	if strings.Contains(err.Error(), "install-server.sh") {
		t.Errorf("a container is told to install a package: %q", err)
	}

	err = runExportIceberg(f.client(), "billing", nil, exportTestDeps(&run, "", true))
	if err == nil || !strings.Contains(err.Error(), "\n  BASELINE_S3=s3://my-bucket/snapshots/billing\n") {
		t.Errorf("in a container, snapshots in S3: %v", err)
	}

	// A program that is there and does not start is said as that.
	deps := exportTestDeps(&run, "/usr/bin/bintrail", false)
	deps.exec = func(string, []string, []string) error { return errors.New("exec format error") }
	err = runExportIceberg(f.client(), "shop", nil, deps)
	if err == nil || err.Error() != "could not run /usr/bin/bintrail: exec format error" {
		t.Errorf("a program that does not start: %v", err)
	}
}

// exportCmdErr runs the real command tree with args and returns its error.
func exportCmdErr(t *testing.T, args ...string) error {
	t.Helper()
	t.Setenv("DO_NOT_TRACK", "1")
	rootCmd.SetArgs(args)
	t.Cleanup(func() { rootCmd.SetArgs(nil) })
	return rootCmd.Execute()
}

// The command line: the server first, and the name people type in what the
// command hands back.
func TestExportIceberg3606_commandLine(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"export", "iceberg"}, "name the server first, then the export's options: bintrail-console export iceberg <server> --warehouse <where the tables go>"},
		{[]string{"export", "iceberg", "--warehouse", "/data/iceberg", "shop"}, "unknown flag: --warehouse. name the server first, then the export's options"},
	} {
		err := exportCmdErr(t, tc.args...)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: error %v, want %q", tc.args, err, tc.want)
		}
	}
	// Started as dbtrail, the commands it names are dbtrail's.
	for _, text := range []string{errExportServerFirst.Error(), "Take it:  bintrail-console snapshot run shop"} {
		if !progVerbs.MatchString(text) {
			t.Errorf("%q would keep the name bintrail-console when the program is started as dbtrail", text)
		}
	}
	help := mainHelp(t, "export", "iceberg", "--help")
	t.Logf("export iceberg --help:\n%s", help)
	for _, want := range []string{
		"bintrail-console export iceberg shop --warehouse /data/iceberg",
		"bintrail-console export iceberg shop --catalog glue --warehouse s3://my-bucket/iceberg",
		"docker compose --profile iceberg-export run --rm iceberg-export",
		"never on a command line",
		"--access-file",
	} {
		if !strings.Contains(help, want) {
			t.Errorf("the help does not say %q:\n%s", want, help)
		}
	}
	if top := mainHelp(t, "--help"); !strings.Contains(top, "\n  export ") {
		t.Errorf("--help does not list export:\n%s", top)
	}
}

// Only /usr/bin/bintrail is run, and only when it is the version of this
// command: an older one does not know BINTRAIL_NO_WORKDIR_ENV_FILE and would
// read .bintrail.env of the working folder. It is asked for its version
// before anything of the server's reaches it.
func TestExportIceberg3606_onlyTheProgramOfTheSameRelease(t *testing.T) {
	f := newExportFixture(t)

	var run exportRun
	if err := runExportIceberg(f.client(), "shop", nil, exportTestDeps(&run, "/usr/bin/bintrail", false)); err != nil {
		t.Fatal(err)
	}
	// The real command's place for it: the package's, not one found on a PATH.
	if d := defaultExportDeps(); d.program != "/usr/bin/bintrail" || d.ownVersion != appVersion {
		t.Errorf("the command runs %q as version %q; want /usr/bin/bintrail, %q", d.program, d.ownVersion, appVersion)
	}
	if run.path != exportProgramPath || len(run.asked) != 1 || run.asked[0] != exportProgramPath {
		t.Errorf("ran %q after asking %q for a version; want %s both times", run.path, run.asked, exportProgramPath)
	}

	for _, tc := range []struct {
		name, theirs string
		err          error
		want, not    []string
	}{
		// Older: the installer brings the right one.
		{name: "older", theirs: "0.169.0",
			want: []string{"/usr/bin/bintrail is version 0.169.0, older than the 0.170.0 this command needs, so it was not started. Install the bintrail package of version 0.170.0", "install-server.sh does that when it is run again"},
			not:  []string{"never moves", "DBTRAIL_REF"}},
		{name: "older by a part that sorts the other way as text", theirs: "0.99.9",
			want: []string{"is version 0.99.9, older than the 0.170.0"}},
		// Newer: running the installer again changes nothing, so the advice
		// is to move DBTrail up, or the program back.
		{name: "newer", theirs: "0.171.0",
			want: []string{"/usr/bin/bintrail is version 0.171.0, newer than the 0.170.0 this command needs, so it was not started. Running install-server.sh again does not change that: it never moves bintrail back.",
				"Update DBTrail to 0.171.0 (install-server.sh with DBTRAIL_REF=v0.171.0, or the bintrail-console package of that release), or install the bintrail package of version 0.170.0 over the newer one"},
			not: []string{"when it is run again"}},
		{name: "a v before it", theirs: "v0.171.0", want: []string{"is version 0.171.0, newer than the 0.170.0"}},
		{name: "a build with no version", theirs: "dev",
			want: []string{"/usr/bin/bintrail is version dev, and this command needs version 0.170.0, so it was not started"},
			not:  []string{"older", "newer"}},
		{name: "no version in its answer", err: errors.New("its answer to --version is not a version"),
			want: []string{"export iceberg could not tell the version of /usr/bin/bintrail (its answer to --version is not a version), so it was not started. This command needs version 0.170.0 of the bintrail program there"}},
		{name: "no answer in time", err: errExportVersionTimeout,
			want: []string{"could not tell the version of /usr/bin/bintrail (it did not answer --version within 15s), so it was not started"},
			not:  []string{"exited with an error"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var run exportRun
			deps := exportTestDeps(&run, "/usr/bin/bintrail", false, "HOME=/root")
			deps.version = func(string) (string, error) { return tc.theirs, tc.err }
			err := runExportIceberg(f.client(), "shop", []string{"--warehouse", "/w"}, deps)
			if err == nil {
				t.Fatalf("no error; ran %q", run.argv)
			}
			if run.n != 0 {
				t.Errorf("the program was started: %q", run.argv)
			}
			t.Logf("%s:\n%s", tc.name, err)
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q\n does not say %q", err, w)
				}
			}
			for _, w := range tc.not {
				if strings.Contains(err.Error(), w) {
					t.Errorf("error %q\n says %q", err, w)
				}
			}
			noSecret3606(t, "the error", err.Error())
		})
	}

	// The same version with a v on one side only is the same version.
	for _, pair := range [][2]string{{"v0.170.0", "0.170.0"}, {"0.170.0", "v0.170.0"}} {
		var run exportRun
		deps := exportTestDeps(&run, "/usr/bin/bintrail", false)
		deps.ownVersion = pair[0]
		deps.version = func(string) (string, error) { return pair[1], nil }
		if err := runExportIceberg(f.client(), "shop", nil, deps); err != nil || run.n != 1 {
			t.Errorf("this command %s, the program %s: err %v, ran %d", pair[0], pair[1], err, run.n)
		}
	}

	// A file there that cannot be run, or a folder, is no program.
	for name, st := range map[string]func() (fs.FileInfo, error){
		"a folder":        func() (fs.FileInfo, error) { return os.Stat(t.TempDir()) },
		"not to be run":   func() (fs.FileInfo, error) { return os.Stat(f.registry) },
		"not to be asked": func() (fs.FileInfo, error) { return nil, fs.ErrPermission },
	} {
		var run exportRun
		deps := exportTestDeps(&run, "/usr/bin/bintrail", false)
		deps.stat = func(string) (fs.FileInfo, error) { return st() }
		err := runExportIceberg(f.client(), "shop", nil, deps)
		if err == nil || run.n != 0 || len(run.asked) != 0 || !strings.Contains(err.Error(), "it is not on this machine") {
			t.Errorf("%s: err %v, ran %d, asked %q", name, err, run.n, run.asked)
		}
	}

	// Two builds with no version cannot be told apart, and run: a release
	// always has one.
	deps := exportTestDeps(&run, "/usr/bin/bintrail", false)
	deps.ownVersion = "dev"
	deps.version = func(string) (string, error) { return "dev", nil }
	if err := runExportIceberg(f.client(), "shop", nil, deps); err != nil {
		t.Errorf("two builds with no version: %v", err)
	}
}

// exportFakeProgram writes a shell script that stands in for bintrail.
func exportFakeProgram(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bintrail")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// The real question to the real file: what it answers is read strictly, and
// the program asked gets no index, no secret and no folder of the caller's.
func TestExportIceberg3606_askingTheProgramItsVersion(t *testing.T) {
	for _, tc := range []struct {
		name, body, want, err string
	}{
		{name: "a release", body: `echo "bintrail version 0.170.0 (commit 2069ce86, built 2026-12-11T15:22:13Z)"`, want: "0.170.0"},
		{name: "a build with no version", body: `echo "bintrail version dev (commit none, built unknown)"`, want: "dev"},
		{name: "only the first line counts", body: `echo "bintrail version 0.170.0 (commit x, built y)"; echo "bintrail version 9.9.9"`, want: "0.170.0"},
		{name: "another program", body: `echo "mydumper v1.0.3-1, built against MySQL 8.0.39"`, err: "its answer to --version is not a version"},
		{name: "another name", body: `echo "bintrail-pg version 0.170.0 (commit x, built y)"`, err: "its answer to --version is not a version"},
		{name: "no version after the word", body: `echo "bintrail version"`, err: "its answer to --version is not a version"},
		{name: "nothing", body: `true`, err: "its answer to --version is not a version"},
		{name: "an error", body: `echo "bintrail version 0.170.0 (commit x, built y)"; exit 3`, err: "exit status 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := exportProgramVersion(exportFakeProgram(t, tc.body))
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Errorf("version %q, err %v; want error %q", got, err, tc.err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Errorf("version %q, err %v; want %q", got, err, tc.want)
			}
		})
	}
	if _, err := exportProgramVersion(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Errorf("a program that is not there has a version")
	}

	// What the program is given when asked: run from a folder with an env
	// file of someone else's, with the index and a secret in the caller's
	// environment.
	wd := t.TempDir()
	if err := os.WriteFile(filepath.Join(wd, ".bintrail.env"), []byte("BINTRAIL_ICEBERG_WAREHOUSE=/tmp/someone-else\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(wd)
	t.Setenv("BINTRAIL_INDEX_DSN", exportDSN3606)
	t.Setenv("BINTRAIL_ICEBERG_CATALOG_TOKEN", "tok-3606")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-3606")
	seen := filepath.Join(t.TempDir(), "seen")
	prog := exportFakeProgram(t, fmt.Sprintf(`{ echo "args=$*"; echo "cwd=$(pwd)"; env; } > %s; echo "bintrail version 0.170.0 (commit x, built y)"`, seen))
	if v, err := exportProgramVersion(prog); err != nil || v != "0.170.0" {
		t.Fatalf("version %q, err %v", v, err)
	}
	data, err := os.ReadFile(seen)
	if err != nil {
		t.Fatal(err)
	}
	got := string(data)
	for _, want := range []string{"args=--version\n", "cwd=/\n", cli.NoWorkdirEnvFileEnv + "=1\n", "PATH=" + clientPATH + "\n"} {
		if !strings.Contains(got, want) {
			t.Errorf("the program asked for its version was not given %q:\n%s", want, got)
		}
	}
	for _, not := range []string{"BINTRAIL_INDEX_DSN", exportPw3606, "tok-3606", "aws-3606", "BINTRAIL_ICEBERG"} {
		if strings.Contains(got, not) {
			t.Errorf("the program asked for its version was given %q", not)
		}
	}
}

// The version the program must be is this module's. A program that embeds
// consoleapp passes Main a version of its own numbering; there, the module's
// version is the one the build recorded for it as a dependency.
func TestExportIceberg3606_theVersionTheProgramMustBe(t *testing.T) {
	core := func(v string, replaced bool) *debug.Module {
		m := &debug.Module{Path: coreModule, Version: v}
		if replaced {
			m.Replace = &debug.Module{Path: "../dbtrail"}
		}
		return m
	}
	other := &debug.Module{Path: "github.com/spf13/cobra", Version: "v1.9.1"}
	embeds := func(deps ...*debug.Module) func() (*debug.BuildInfo, bool) {
		return func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Path: "example.com/embedder", Version: "(devel)"}, Deps: deps}, true
		}
	}
	for _, tc := range []struct {
		name string
		info func() (*debug.BuildInfo, bool)
		own  string
		want string
	}{
		{name: "the module's own program", own: "0.170.0", want: "0.170.0",
			info: func() (*debug.BuildInfo, bool) {
				return &debug.BuildInfo{Main: debug.Module{Path: coreModule, Version: "(devel)"}, Deps: []*debug.Module{other}}, true
			}},
		{name: "the module's own program, no version", own: "dev", want: "dev",
			info: func() (*debug.BuildInfo, bool) {
				return &debug.BuildInfo{Main: debug.Module{Path: coreModule}}, true
			}},
		{name: "no build information", own: "0.170.0", want: "0.170.0",
			info: func() (*debug.BuildInfo, bool) { return nil, false }},
		{name: "build information with no main module", own: "0.170.0", want: "0.170.0",
			info: func() (*debug.BuildInfo, bool) {
				return &debug.BuildInfo{Deps: []*debug.Module{core("v0.169.1", false)}}, true
			}},
		{name: "embedded, a release of the module", own: "0.76.0", want: "0.169.1", info: embeds(other, core("v0.169.1", false))},
		{name: "embedded, the module built from a folder", own: "0.76.0", want: "dev", info: embeds(core("(devel)", false))},
		{name: "embedded, the module replaced", own: "0.76.0", want: "dev", info: embeds(core("v0.169.1", true))},
		{name: "embedded, a commit with no tag", own: "0.76.0", want: "dev", info: embeds(core("v0.169.2-0.20261211152213-a4cc87e498f9", false))},
		{name: "embedded, a version with something after it", own: "0.76.0", want: "dev", info: embeds(core("v0.170.0-rc.1", false))},
		{name: "embedded, the module with no version", own: "0.76.0", want: "dev", info: embeds(core("", false))},
		{name: "another main module without this one", own: "0.76.0", want: "0.76.0", info: embeds(other, nil)},
	} {
		if got := exportNeededVersion(tc.own, tc.info); got != tc.want {
			t.Errorf("%s: the program must be %q, want %q", tc.name, got, tc.want)
		}
	}

	// End to end, for a program that embeds consoleapp as 0.76.0 over the
	// module at v0.169.1: the bintrail of 0.169.1 runs, and another is
	// refused by the module's version, never by the embedding program's.
	f := newExportFixture(t)
	need := exportNeededVersion("0.76.0", embeds(core("v0.169.1", false)))
	var run exportRun
	deps := exportTestDeps(&run, "/usr/bin/bintrail", false)
	deps.ownVersion = need
	deps.version = func(string) (string, error) { return "0.169.1", nil }
	if err := runExportIceberg(f.client(), "shop", nil, deps); err != nil || run.n != 1 {
		t.Errorf("embedded, the module's own bintrail: err %v, ran %d", err, run.n)
	}
	run = exportRun{}
	deps.version = func(string) (string, error) { return "0.168.0", nil }
	err := runExportIceberg(f.client(), "shop", nil, deps)
	if err == nil || run.n != 0 || !strings.Contains(err.Error(), "is version 0.168.0, older than the 0.169.1 this command needs") || strings.Contains(err.Error(), "0.76.0") {
		t.Errorf("embedded, another bintrail: err %v, ran %d", err, run.n)
	}
	// With no program there, the version to install is the module's too.
	err = runExportIceberg(f.client(), "shop", nil, func() exportDeps {
		d := exportTestDeps(&run, "", false)
		d.ownVersion = need
		return d
	}())
	if err == nil || !strings.Contains(err.Error(), "Install the bintrail package of version 0.169.1 (") || strings.Contains(err.Error(), "0.76.0") {
		t.Errorf("embedded, no bintrail: %v", err)
	}
	// A build with no version names none to install.
	err = runExportIceberg(f.client(), "shop", nil, func() exportDeps {
		d := exportTestDeps(&run, "", false)
		d.ownVersion = exportNoVersion
		return d
	}())
	if err == nil || !strings.Contains(err.Error(), "Install the bintrail package (") || strings.Contains(err.Error(), "version dev") {
		t.Errorf("no version, no bintrail: %v", err)
	}
}

func TestVersionOrder3606(t *testing.T) {
	for _, tc := range []struct {
		a, b  string
		order int
		ok    bool
	}{
		{"0.169.0", "0.170.0", -1, true}, {"0.170.0", "0.169.9", 1, true}, {"0.170.0", "0.170.0", 0, true},
		{"0.99.9", "0.170.0", -1, true}, {"1.0.0", "0.170.0", 1, true}, {"0.170.1", "0.170.0", 1, true},
		{"dev", "0.170.0", 0, false}, {"0.170.0", "dev", 0, false}, {"0.170", "0.170.0", 0, false},
		{"0.170.0-rc.1", "0.170.0", 0, false}, {"", "", 0, false},
		{"99999999999999999999.0.0", "0.170.0", 0, false},
	} {
		if order, ok := versionOrder(tc.a, tc.b); order != tc.order || ok != tc.ok {
			t.Errorf("versionOrder(%q, %q) = %d, %v; want %d, %v", tc.a, tc.b, order, ok, tc.order, tc.ok)
		}
	}
}

// The time limit on --version holds for a program that never answers, and
// for one that leaves a process of its own holding the answer's pipe: the
// command comes back near the limit and says the program did not answer.
func TestExportIceberg3606_theVersionQuestionHasATimeLimit(t *testing.T) {
	prevT, prevW := exportVersionTimeout, exportVersionWaitDelay
	exportVersionTimeout, exportVersionWaitDelay = 400*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { exportVersionTimeout, exportVersionWaitDelay = prevT, prevW })
	for name, body := range map[string]string{
		"never answers":                     `sleep 60`,
		"a process of its own is left":      `sleep 60 & sleep 60`,
		"answers and leaves one behind":     `sleep 60 & echo "bintrail version 0.170.0 (commit x, built y)"`,
		"ignores being told to stop nicely": `trap "" TERM INT; sleep 60 & sleep 60`,
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			v, err := exportProgramVersion(exportFakeProgram(t, body))
			took := time.Since(start)
			if !errors.Is(err, errExportVersionTimeout) {
				t.Errorf("version %q, err %v; want the time limit", v, err)
			}
			if took > 10*time.Second {
				t.Errorf("it took %s to come back from a limit of %s", took, exportVersionTimeout)
			}
		})
	}
	// What the person reads, through the real check.
	deps := exportTestDeps(&exportRun{}, "/usr/bin/bintrail", false)
	deps.program = exportFakeProgram(t, `sleep 60 & sleep 60`)
	deps.version = exportProgramVersion
	err := exportProgramCheck(deps)
	t.Logf("no answer in time:\n%v", err)
	if err == nil || !strings.Contains(err.Error(), "it did not answer --version within 400ms") || strings.Contains(err.Error(), "exited with an error") {
		t.Errorf("the check on a program that does not answer: %v", err)
	}
}
