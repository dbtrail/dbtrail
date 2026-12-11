package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"
	yaml "go.yaml.in/yaml/v2"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// `export iceberg <server>` (#3606): the Iceberg export of one server, by
// its name. The export itself is `bintrail export iceberg`, a program of
// its own: this binary must never link the Iceberg or Arrow libraries
// (cliapp/icebergfree_test.go), and the export never runs inside the capture
// daemon. So this command only finds what that program has to be told, and
// starts it:
//
//   - the server's own index, which is not the BINTRAIL_INDEX_DSN of the
//     service's settings file, and
//   - where its snapshots are.
//
// Both are in the list of servers the daemon keeps (console-servers.yaml,
// 0600). The index's DSN holds a password: it goes to the program in its
// environment (BINTRAIL_INDEX_DSN), never on a command line ps shows, and no
// message of this command prints it.
//
// The program replaces this process (exec), so its exit status, its output
// and the signals sent to it (a --every loop stops on SIGTERM) are the
// export's own, with nothing in between.

// exportProgram is the program that exports, and exportProgramPath where
// the bintrail package puts it. Only that file is run, never a bintrail
// found on a PATH: a copy installed by hand in /usr/local/bin can be older
// than this command and would not know what it is told (exportProgramVersion).
const (
	exportProgram     = "bintrail"
	exportProgramPath = "/usr/bin/bintrail"
)

// exportVersionTimeout bounds the program's answer to --version, and
// exportVersionWaitDelay how long after it the answer's pipe is waited for:
// a program that left a process of its own holding the pipe would otherwise
// be waited for as long as that process lives. Variables for the tests.
var (
	exportVersionTimeout   = 15 * time.Second
	exportVersionWaitDelay = 2 * time.Second
)

// coreModule is the module this package is part of. A program that embeds
// consoleapp has another main module and this one among its dependencies.
const coreModule = "github.com/dbtrail/dbtrail"

// exportNoVersion is the version of a build that was given none.
const exportNoVersion = "dev"

// A released version of the module, as a dependency records it (v0.170.0),
// and the tail of a version made up for a commit that has no tag.
var (
	releasedModuleVersion = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)
	plainVersion          = regexp.MustCompile(`^([0-9]+)\.([0-9]+)\.([0-9]+)$`)
)

// exportNeededVersion is the version the export program must be. It is the
// version of this module, because that is what the bintrail packages are
// numbered by. In the module's own console program that is the version the
// program was built as (own). A program that embeds consoleapp passes Main a
// version of its own numbering, which says nothing about the module: there,
// the version is the one its build recorded for this module as a dependency.
// When that is not a release (a local replacement, a commit with no tag),
// the build is treated as one with no version.
func exportNeededVersion(own string, buildInfo func() (*debug.BuildInfo, bool)) string {
	bi, ok := buildInfo()
	if !ok || bi == nil || bi.Main.Path == "" || bi.Main.Path == coreModule {
		return own
	}
	for _, d := range bi.Deps {
		if d == nil || d.Path != coreModule {
			continue
		}
		if d.Replace != nil || !releasedModuleVersion.MatchString(d.Version) {
			return exportNoVersion
		}
		return strings.TrimPrefix(d.Version, "v")
	}
	return own
}

// versionOrder compares two versions of the form 1.2.3: -1, 0 or 1, and
// false when either is not of that form.
func versionOrder(a, b string) (int, bool) {
	ma, mb := plainVersion.FindStringSubmatch(a), plainVersion.FindStringSubmatch(b)
	if ma == nil || mb == nil {
		return 0, false
	}
	for i := 1; i <= 3; i++ {
		x, errX := strconv.Atoi(ma[i])
		y, errY := strconv.Atoi(mb[i])
		if errX != nil || errY != nil {
			return 0, false
		}
		if x != y {
			if x < y {
				return -1, true
			}
			return 1, true
		}
	}
	return 0, true
}

// serverRegistryFileName is the list of servers, beside the file the daemon
// writes for commands on its machine.
const serverRegistryFileName = "console-servers.yaml"

// maxServerRegistrySize bounds what is read of the list of servers.
const maxServerRegistrySize = 16 << 20

// exportDocs is where the export is described.
const exportDocs = "https://github.com/dbtrail/dbtrail/blob/main/docs/iceberg-export.md"

// errExportNoAccessFile: the command was let in by a token from the
// environment, so there is no file of the daemon's to find its list by.
var errExportNoAccessFile = errors.New("export iceberg finds the server's index and snapshots beside the file DBTrail writes for commands on its machine, and this command was not let in by that file (BINTRAIL_CONSOLE_TOKEN). Run it on DBTrail's machine without BINTRAIL_CONSOLE_TOKEN set")

// exportOwnFlags are the options of `bintrail export iceberg` that the
// server's name stands for. Given as well, they would either point the export
// at another server's data or put the index's password on a command line.
var exportOwnFlags = []string{"--index-dsn", exportDirFlag, exportS3Flag}

// exportDirFlag and exportS3Flag are the two options of `bintrail export
// iceberg` that say where a server's snapshots are.
const (
	exportDirFlag = "--baseline-dir"
	exportS3Flag  = "--baseline-s3"
)

// exportServer is what the export needs of one entry of the list of servers.
// The other fields of an entry are not read.
type exportServer struct {
	ID          string `yaml:"id"`
	Name        string `yaml:"name"`
	DSN         string `yaml:"index_dsn"`
	BaselineDir string `yaml:"baseline_dir"`
	BaselineS3  string `yaml:"baseline_s3"`
	Flavor      string `yaml:"flavor"`
}

// readServerRegistry reads the daemon's list of servers: the file of that
// name beside accessFile (the file this command was let in by), opened
// without following a link, a regular file owned by the account that owns
// accessFile and writable by no one else. It returns the path it read. Why
// the file could not be parsed is not said: the words of a parser can quote
// a line of it, and its lines hold passwords.
func readServerRegistry(accessFile string) ([]exportServer, string, error) {
	acc, err := filepath.Abs(accessFile)
	if err != nil {
		return nil, "", err
	}
	path := filepath.Join(filepath.Dir(acc), serverRegistryFileName)
	accInfo, err := os.Lstat(acc)
	if err != nil {
		return nil, path, err
	}
	owner, ok := fileOwner(accInfo)
	if !ok {
		return nil, path, errors.New("export iceberg cannot check who owns DBTrail's files on this system")
	}
	fh, err := openNoFollow(path)
	if errors.Is(err, fs.ErrPermission) {
		return nil, path, fmt.Errorf("this account may not read %s, the list of servers DBTrail keeps. Run the command with sudo, or as the account DBTrail runs as", path)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil, path, fmt.Errorf("there is no list of servers at %s. Add a server first:  bintrail-console server add --help", path)
	}
	if err != nil {
		// A link in its place among them: said as what it is not.
		why := err
		var pe *fs.PathError
		if errors.As(err, &pe) {
			why = pe.Err
		}
		return nil, path, fmt.Errorf("%s could not be opened as a file DBTrail wrote (%v): it must be a regular file, not a link", path, why)
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return nil, path, err
	}
	if uid, ok := fileOwner(st); !st.Mode().IsRegular() || !ok || uid != owner || st.Mode().Perm()&0o022 != 0 {
		return nil, path, fmt.Errorf("%s is not a file DBTrail wrote: it must be a regular file of the account that owns %s, writable by that account alone", path, acc)
	}
	data, err := io.ReadAll(io.LimitReader(fh, maxServerRegistrySize+1))
	if err != nil {
		var pe *fs.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return nil, path, fmt.Errorf("read %s: %v", path, err)
	}
	if len(data) > maxServerRegistrySize {
		return nil, path, fmt.Errorf("%s is larger than DBTrail writes it", path)
	}
	var file struct {
		Servers []exportServer `yaml:"servers"`
	}
	if err := yaml.Unmarshal(data, &file); err != nil {
		return nil, path, fmt.Errorf("%s could not be read as DBTrail's list of servers", path)
	}
	return file.Servers, path, nil
}

// exportTarget finds the server an export names, by name or id as every
// other command does (findServer), and refuses the ones the export cannot
// read. registry is the file the list came from, for the messages.
func exportTarget(servers []exportServer, target, registry string) (exportServer, error) {
	list := make([]ctlServer, 0, len(servers))
	for _, s := range servers {
		list = append(list, ctlServer{ID: s.ID, Name: s.Name})
	}
	found, err := findServer(list, target)
	if err != nil {
		return exportServer{}, err
	}
	var s exportServer
	for _, e := range servers {
		if e.ID == found.ID && e.Name == found.Name {
			s = e
			break
		}
	}
	if f, err := console.NormalizeFlavor(s.Flavor); err == nil && f == console.FlavorPostgres {
		return exportServer{}, fmt.Errorf("%q is a PostgreSQL server, and the Iceberg export does not read PostgreSQL servers", s.Name)
	}
	if strings.TrimSpace(s.DSN) == "" {
		return exportServer{}, fmt.Errorf("%s names no index for %q, so there is nothing to export from", registry, s.Name)
	}
	return s, nil
}

// exportSnapshotSource is the option that tells the export where s keeps its
// snapshots: its folder on this machine when it holds a complete one, else
// its S3 location. The rule for complete is the one the export itself and
// the daemon apply (baseline.SnapshotComplete over the folders named as a
// snapshot's time): a folder being written, or one whose read failed, is not
// a snapshot to export, and the export would answer it with the commands of
// another program.
func exportSnapshotSource(s exportServer) ([]string, error) {
	dir, s3 := strings.TrimSpace(s.BaselineDir), strings.TrimSpace(s.BaselineS3)
	unfinished := false
	if dir != "" {
		entries, err := os.ReadDir(dir)
		switch {
		case err == nil:
			for _, e := range entries {
				if _, ok := snapshotdir.ParseTime(e.Name()); !ok || !e.IsDir() {
					continue
				}
				if baseline.SnapshotComplete(filepath.Join(dir, e.Name())) {
					return []string{exportDirFlag, dir}, nil
				}
				unfinished = true
			}
		case errors.Is(err, fs.ErrNotExist):
		case s3 == "":
			var pe *fs.PathError
			if errors.As(err, &pe) {
				err = pe.Err
			}
			return nil, fmt.Errorf("the snapshots of %q, in %s, could not be listed: %v", s.Name, dir, err)
		}
	}
	if s3 != "" {
		return []string{exportS3Flag, s3}, nil
	}
	name := shellWord(s.Name)
	if unfinished {
		return nil, fmt.Errorf("%q has no complete snapshot yet, and the export starts from one: its first copy is still being read, or did not finish. See which:  bintrail-console snapshot status %s\nTake it again:  bintrail-console snapshot run %s", s.Name, name, name)
	}
	return nil, fmt.Errorf("%q has no snapshot yet, and the export starts from one. Take it:  bintrail-console snapshot run %s", s.Name, name)
}

// exportOwnFlag returns the first of extra that is one of exportOwnFlags,
// as --name or --name=value.
func exportOwnFlag(extra []string) string {
	for _, a := range extra {
		name, _, _ := strings.Cut(a, "=")
		for _, own := range exportOwnFlags {
			if name == own {
				return own
			}
		}
	}
	return ""
}

// exportEnv is the environment the export runs with: the caller's own,
// where the AWS settings and the catalog's secrets are, without what an env
// file put there (.bintrail.env in the working folder), with the PATH this
// command looks for programs on, and with the server's index.
//
// The export is started in the caller's working folder, so a --warehouse
// given as ./out means what it says, and it loads env files itself. It is
// told not to read the one of that folder (cli.NoWorkdirEnvFileEnv): this
// runs as root, and a .bintrail.env left there by whoever can write to the
// folder would otherwise choose where the tables go (the warehouse, the S3
// endpoint, the catalog's token). Dropping here what this process took from
// that file is not enough, because the export would read it again.
func exportEnv(env []string, fromEnvFile func(string) bool, dsn string) []string {
	out := []string{"PATH=" + clientPATH}
	for _, kv := range env {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || k == "PATH" || k == "BINTRAIL_INDEX_DSN" || k == cli.NoWorkdirEnvFileEnv || fromEnvFile(k) {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "BINTRAIL_INDEX_DSN="+dsn, cli.NoWorkdirEnvFileEnv+"=1")
}

// exportDeps is what export iceberg reaches outside its own files, so tests
// can stand in for it.
type exportDeps struct {
	// program is exportProgramPath.
	program string
	// stat is os.Stat.
	stat func(string) (fs.FileInfo, error)
	// version asks the program at a path for its version (exportProgramVersion).
	version func(path string) (string, error)
	// ownVersion is the version the program must be (exportNeededVersion).
	ownVersion string
	// inContainer: DBTrail's image, which has no export program.
	inContainer func() bool
	environ     func() []string
	// fromEnvFile: cli.FromEnvFile.
	fromEnvFile func(string) bool
	// exec replaces this process with the program. It returns only when
	// the program could not be started.
	exec func(path string, argv, env []string) error
}

func defaultExportDeps() exportDeps {
	return exportDeps{
		program:     exportProgramPath,
		stat:        os.Stat,
		version:     exportProgramVersion,
		ownVersion:  exportNeededVersion(appVersion, debug.ReadBuildInfo),
		inContainer: inContainer,
		environ:     os.Environ,
		fromEnvFile: cli.FromEnvFile,
		exec:        execProgram,
	}
}

// exportProgramVersion asks the program at path for its version: the third
// word of "bintrail version 0.170.0 (commit ..., built ...)". The program is
// not trusted yet when this runs, so it gets none of the caller's
// environment (no index, no secret), is told not to read the env file of its
// working folder, and is started in / in case it is too old to be told.
func exportProgramVersion(path string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), exportVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "--version")
	cmd.Dir = "/"
	cmd.Env = []string{"PATH=" + clientPATH, cli.NoWorkdirEnvFileEnv + "=1", "DO_NOT_TRACK=1"}
	// Without it, Output waits for the pipe as long as any process the
	// program started keeps it open, whatever the time limit says.
	cmd.WaitDelay = exportVersionWaitDelay
	out, err := cmd.Output()
	// The limit passed, or the program ended and something it started kept
	// the pipe open past the delay: either way it gave no answer to wait for.
	if ctx.Err() != nil || errors.Is(err, exec.ErrWaitDelay) {
		return "", errExportVersionTimeout
	}
	if err != nil {
		return "", err
	}
	line, _, _ := strings.Cut(string(out), "\n")
	f := strings.Fields(line)
	if len(f) < 3 || f[0] != exportProgram || f[1] != "version" {
		return "", errors.New("its answer to --version is not a version")
	}
	return f[2], nil
}

// errExportVersionTimeout: the program did not answer --version in time.
var errExportVersionTimeout = errors.New("it did not answer --version in time")

// exportReleases is where the packages of a release are.
const exportReleases = "https://github.com/dbtrail/dbtrail/releases"

// exportProgramCheck refuses a program that is not of the version this
// command needs (exportNeededVersion). An older one would not do what this
// command relies on: it reads .bintrail.env of the working folder whatever
// it is told (cli.NoWorkdirEnvFileEnv), so whoever can write to the folder
// the command is run in would choose where the tables go. Nothing of the
// server's is given to the program before this.
//
// What to do depends on which of the two is behind. install-server.sh
// installs both at one version and never moves bintrail back, so with a
// newer bintrail, running it again changes nothing.
func exportProgramCheck(deps exportDeps) error {
	need := strings.TrimPrefix(deps.ownVersion, "v")
	needs := "version " + need
	if need == exportNoVersion {
		needs = "a build with no version, like itself"
	}
	got, err := deps.version(deps.program)
	if err != nil {
		var ee *exec.ExitError
		switch {
		case errors.Is(err, errExportVersionTimeout):
			err = fmt.Errorf("it did not answer --version within %s", exportVersionTimeout)
		case errors.As(err, &ee):
			err = errors.New("it exited with an error")
		}
		return fmt.Errorf("export iceberg could not tell the version of %s (%v), so it was not started. This command needs %s of the %s program there", deps.program, err, needs, exportProgram)
	}
	got = strings.TrimPrefix(got, "v")
	if got == need {
		return nil
	}
	switch order, ok := versionOrder(got, need); {
	case ok && order < 0:
		return fmt.Errorf("%[1]s is version %[2]s, older than the %[3]s this command needs, so it was not started. Install the %[4]s package of version %[3]s (%[5]s). install-server.sh does that when it is run again",
			deps.program, got, need, exportProgram, exportReleases)
	case ok && order > 0:
		return fmt.Errorf("%[1]s is version %[2]s, newer than the %[3]s this command needs, so it was not started. Running install-server.sh again does not change that: it never moves %[4]s back. Update DBTrail to %[2]s (install-server.sh with DBTRAIL_REF=v%[2]s, or the bintrail-console package of that release), or install the %[4]s package of version %[3]s over the newer one (%[5]s)",
			deps.program, got, need, exportProgram, exportReleases)
	}
	return fmt.Errorf("%s is version %s, and this command needs %s, so it was not started. Put the %s program this command was built with there (%s)",
		deps.program, got, needs, exportProgram, exportReleases)
}

// exportProgramMissing is why there is no program to run, and what to do.
func exportProgramMissing(s exportServer, src []string, inContainer bool, need string) error {
	if !inContainer {
		of := " of version " + strings.TrimPrefix(need, "v")
		if need == exportNoVersion {
			of = ""
		}
		return fmt.Errorf("export iceberg runs %[2]s, the program of the %[1]s package, and it is not on this machine. Install the %[1]s package%[3]s (%[4]s). install-server.sh does that when it is run again", exportProgram, exportProgramPath, of, exportReleases)
	}
	// The stack's own service reads these from its .env file. The index is
	// named without its password.
	var b strings.Builder
	b.WriteString("export iceberg ran inside DBTrail's container, which has no export program. With Docker Compose the export is a service of the stack:\n\n" +
		"  docker compose --profile iceberg-export run --rm iceberg-export\n\n" +
		"It exports the stack's own index and snapshots unless the stack's .env file names others.")
	fmt.Fprintf(&b, " For %q, set there:\n\n", s.Name)
	if src[0] == exportS3Flag {
		fmt.Fprintf(&b, "  BASELINE_S3=%s\n", src[1])
	} else {
		fmt.Fprintf(&b, "  BASELINE_DIR=%s\n", src[1])
	}
	if cfg, err := drivermysql.ParseDSN(s.DSN); err == nil && cfg.DBName != "" {
		fmt.Fprintf(&b, "  INDEX_DSN=<the DSN of the history store, ending in /%s>\n", cfg.DBName)
	} else {
		b.WriteString("  INDEX_DSN=<the DSN of this server's index>\n")
	}
	b.WriteString("\nSee " + exportDocs)
	return errors.New(b.String())
}

// runExportIceberg starts the Iceberg export of the server target names,
// with extra passed to it as they are.
func runExportIceberg(c *ctlClient, target string, extra []string, deps exportDeps) error {
	if !c.local() {
		return fmt.Errorf("export iceberg reads the files of the machine DBTrail runs on, and %s is another one. Run it there", c.base)
	}
	if c.accessFile == "" {
		return errExportNoAccessFile
	}
	if own := exportOwnFlag(extra); own != "" {
		return fmt.Errorf("%s is not given here: the server's name says which index and which snapshots to export. To name them yourself, run %s export iceberg", own, exportProgram)
	}
	servers, registry, err := readServerRegistry(c.accessFile)
	if err != nil {
		return err
	}
	s, err := exportTarget(servers, target, registry)
	if err != nil {
		return err
	}
	src, err := exportSnapshotSource(s)
	if err != nil {
		return err
	}
	path := deps.program
	if st, err := deps.stat(path); err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
		return exportProgramMissing(s, src, deps.inContainer(), deps.ownVersion)
	}
	if err := exportProgramCheck(deps); err != nil {
		return err
	}
	argv := append([]string{exportProgram, "export", "iceberg"}, src...)
	argv = append(argv, extra...)
	if err := deps.exec(path, argv, exportEnv(deps.environ(), deps.fromEnvFile, s.DSN)); err != nil {
		return fmt.Errorf("could not run %s: %v", path, err)
	}
	return nil
}

// errExportServerFirst is what a command line with no server, or with an
// option before it, is told.
var errExportServerFirst = errors.New("name the server first, then the export's options: bintrail-console export iceberg <server> --warehouse <where the tables go>")

func newExportCmd() *cobra.Command {
	export := &cobra.Command{
		Use:   "export",
		Short: "Write a server's tables in a format other tools read",
		Long: `Write the current state of a server's tables in a format other tools read.

  bintrail-console export iceberg shop --warehouse /data/iceberg

DBTrail's own files do not change: an export reads them and writes somewhere
new.`,
	}
	iceberg := &cobra.Command{
		Use:   "iceberg <server> [export options]",
		Short: "Export a server's tables to Apache Iceberg tables, and bring them forward",
		Long: `Export a server's tables to Apache Iceberg tables, for DuckDB, Spark, Trino,
Athena and Snowflake to read:

  bintrail-console export iceberg shop --warehouse /data/iceberg
  bintrail-console export iceberg shop --catalog glue --warehouse s3://my-bucket/iceberg

The first run loads the server's newest snapshot. Every run after it adds
only what changed since. Run it again whenever the tables should be brought
forward (cron, a systemd timer), or add --every 15m and it stays running.

Name the server first. What follows it goes to the export as it is:
--warehouse, --catalog, --tables, --every and the rest. This lists them all:

  bintrail-console export iceberg shop --help

Run it on DBTrail's machine, as root (sudo) on an install without Docker: the
tables written to a folder of this machine belong to the account that ran it.
The command takes the server's index and its snapshots from the list of
servers DBTrail keeps, and starts the bintrail program with them. The index's
password reaches that program in its environment, never on a command line.
install-server.sh installs the program, /usr/bin/bintrail, and only that one
is run, when it is the same version as this command. It is a process of its
own, apart from the service that records changes.

With Docker Compose the export is a service of the stack instead:

  docker compose --profile iceberg-export run --rm iceberg-export

A PostgreSQL server is refused: the export does not read one.

More: ` + exportDocs,
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return errExportServerFirst
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runExportIceberg(c, args[0], args[1:], defaultExportDeps())
		},
	}
	// What follows the server is the export's, --warehouse and --help
	// included. An option before it is not one of this command's.
	iceberg.Flags().SetInterspersed(false)
	iceberg.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return fmt.Errorf("%v. %v", err, errExportServerFirst)
	})
	addCtlFlags(export, &srvURL, &srvAccessFile)
	export.AddCommand(iceberg)
	return export
}

func init() {
	rootCmd.AddCommand(newExportCmd())
}
