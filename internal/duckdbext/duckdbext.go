// Package duckdbext answers where a DuckDB extension file is expected on this
// machine and whether the one there could be loaded, without loading it or
// downloading it. It is plain Go and links no DuckDB: the engine's version
// and platform come in as an Engine, which package duckdbext/engine asks the
// linked engine for, so a package that only prints a Result (status, doctor)
// does not link the engine for it.
//
// The layout is DuckDB's own: <base>/<engine version>/<platform>/<name>.duckdb_extension,
// where <base> is DuckDB's extension_directory setting, or ~/.duckdb/extensions
// when that setting is empty (measured on DuckDB 1.5.6: INSTALL spatial with
// extension_directory=/x wrote /x/v1.5.6/linux_arm64/spatial.duckdb_extension;
// with it empty, ~/.duckdb/extensions/v1.5.6/linux_arm64/). DuckDB reads no
// environment variable for it (DUCKDB_EXTENSION_DIRECTORY and DUCKDB_HOME
// change nothing), so the override here, DirEnv, is dbtrail's own. It names
// the same <base> as extension_directory, so a session that sets
// extension_directory to BaseDir() looks in exactly the folder Dir() reports.
//
// Between the override and the home folder comes SystemDir, on Linux, when
// that folder exists: install-server.sh puts the extension there, root's and
// readable by every account, so the services (user bintrail), root and a
// terminal user all find the same file with nothing to configure. It is
// looked at on every call, never cached, so a process started before the
// installer made it finds it without a restart. When it is there it wins over
// the home folder even if it holds nothing for this engine: the probe then
// says the file is missing from it, which is where the installer would put
// it. A link, or anything but a folder, is not used (the installer refuses
// such a folder too), and the probe says so when the file is then missing
// from the home folder.
//
// For whatever comes to LOAD an extension from here: load the file by its
// full path, as the SQL worker does (LOAD '<Result.Path>'), and never set
// DuckDB's extension_directory to BaseDir() as the session's extension folder. httpfs and the other extensions DuckDB
// installs on its own would then be written to, and looked for in, a folder
// that only root may change.
//
// A SQL worker (internal/sqlsandbox) runs with a scrubbed environment that
// keeps HOME but drops DirEnv, so whatever loads an extension there must
// resolve the folder in the parent process and hand it over in the worker's
// request; it cannot re-read DirEnv in the worker.
package duckdbext

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
)

// DirEnv overrides the base folder (DuckDB's extension_directory). It must be
// an absolute path: a relative one would resolve against whatever folder each
// process starts in, and a service and a terminal start in different ones.
// dbtrail.cnf sets it as duckdb-extension-dir.
const DirEnv = "BINTRAIL_DUCKDB_EXTENSION_DIR"

// FromHome is Result.From when the base folder is $HOME/.duckdb/extensions.
const FromHome = "HOME"

// SystemDir is the shared folder install-server.sh fills with DuckDB's
// spatial extension, in DuckDB's layout, for every DuckDB version a DBTrail
// program on the machine links.
const SystemDir = "/var/lib/dbtrail-duckdb"

// FromSystem starts Result.From when the base folder is the shared one; the
// folder follows it ("the shared folder /var/lib/dbtrail-duckdb").
const FromSystem = "the shared folder"

// systemDir is the shared folder this process looks for: SystemDir on Linux,
// none elsewhere, or what SetSystemDir set.
var systemDir = struct {
	sync.Mutex
	dir string
}{dir: defaultSystemDir()}

func defaultSystemDir() string {
	if runtime.GOOS == "linux" {
		return SystemDir
	}
	return ""
}

// SetSystemDir makes BaseDir look for the shared folder at dir instead of
// SystemDir ("" for none) and returns what it looked at before. It is for
// tests, in this package and others, that must not depend on whether the
// machine running them has a /var/lib/dbtrail-duckdb.
func SetSystemDir(dir string) (previous string) {
	systemDir.Lock()
	defer systemDir.Unlock()
	previous, systemDir.dir = systemDir.dir, dir
	return previous
}

// sharedDir is the shared folder and true when BaseDir uses it: it is a
// folder (not a link to one), or it is there and this user may not look at
// it (the probe then says so, naming the folder that keeps it out).
// Anything else in its place, or nothing, and the home folder is used.
func sharedDir() (string, bool) {
	dir := sharedPath()
	if dir == "" {
		return "", false
	}
	fi, err := os.Lstat(dir)
	switch {
	case err == nil:
		return dir, fi.IsDir()
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return "", false
	}
	return dir, true
}

func sharedPath() string {
	systemDir.Lock()
	defer systemDir.Unlock()
	return systemDir.dir
}

// sharedIgnored says why the shared folder, which is there, was not used:
// "" when it is not there or was used.
func sharedIgnored() string {
	dir := sharedPath()
	if dir == "" {
		return ""
	}
	fi, err := os.Lstat(dir)
	switch {
	case err != nil:
		return ""
	case fi.Mode()&os.ModeSymlink != 0:
		return dir + " is a link, so it was not used"
	case !fi.IsDir():
		return dir + " is not a folder, so it was not used"
	}
	return ""
}

// envOrigin is what a value of DirEnv is said to come from when the caller
// does not know more (Options.DirOrigin).
const envOrigin = "the environment variable " + DirEnv

// footerSize is the trailer DuckDB reads from every extension file: 256 bytes
// of metadata in eight 32-byte fields, then a 256-byte signature. DuckDB
// refuses a shorter file ("Valid DuckDB extensions must be at least 512
// bytes", measured on 1.5.6).
const (
	footerSize = 512
	fieldSize  = 32
)

// Offsets of the metadata fields inside the footer, as the official spatial
// builds for linux_arm64 and linux_amd64 of DuckDB 1.5.6 lay them out
// (testdata/ holds their last 512 bytes). Each field is NUL-padded text;
// DuckDB reads them in reverse order.
const (
	offABI        = 3 * fieldSize // "CPP", "C_STRUCT", "C_STRUCT_UNSTABLE"
	offExtVersion = 4 * fieldSize // the extension's own version, e.g. "04270fe"
	offEngine     = 5 * fieldSize // the DuckDB version it was built for, e.g. "v1.5.6"
	offPlatform   = 6 * fieldSize // e.g. "linux_arm64"
	offMagic      = 7 * fieldSize // "4"
)

// magic is the value DuckDB expects in the last metadata field.
const magic = "4"

// Engine is the linked DuckDB's version ("v1.5.6") and platform
// ("linux_arm64"), or why they could not be read.
type Engine struct {
	Version, Platform string
	Err               error
}

func (e Engine) check() error {
	switch {
	case e.Err != nil:
		return fmt.Errorf("the DuckDB engine could not be asked for its version and platform: %s", firstLine(e.Err))
	case e.Version == "" || e.Platform == "":
		return fmt.Errorf("the DuckDB engine reported an empty version (%q) or platform (%q)", e.Version, e.Platform)
	}
	return nil
}

// Options is what a probe needs from its caller.
type Options struct {
	Engine Engine
	// DirOrigin names where DirEnv's value came from, in words for a
	// sentence ("line 4 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir)",
	// what cli.Origin says). Empty means the environment variable. Passed
	// to BaseDir as it is: a name given for an empty value makes BaseDir
	// refuse it, so it must not be filled in here.
	DirOrigin string
}

// homeMoved records that duckdbutil.LoadHTTPFS pointed HOME at a temporary
// folder because the real one could not be used. That folder is where this
// process lets DuckDB cache what it downloads, not where an extension is
// installed, so BaseDir refuses it instead of reporting it.
var homeMoved struct {
	sync.Mutex
	from, to string
}

// NoteHomeMoved is called by whatever repoints HOME (duckdbutil), before it
// does: from is the HOME it found, to the folder it sets.
func NoteHomeMoved(from, to string) {
	homeMoved.Lock()
	defer homeMoved.Unlock()
	homeMoved.from, homeMoved.to = from, to
}

// movedHome is the HOME this process found before moving it, and true, when
// home is the folder it moved HOME to.
func movedHome(home string) (string, bool) {
	homeMoved.Lock()
	defer homeMoved.Unlock()
	if homeMoved.to == "" || filepath.Clean(home) != filepath.Clean(homeMoved.to) {
		return "", false
	}
	return homeMoved.from, true
}

// setHint ends every refusal: how to name a folder instead.
const setHint = "set " + DirEnv + " (duckdb-extension-dir in dbtrail.cnf) to an absolute folder"

// BaseDir is the folder DuckDB's extension_directory would name: DirEnv when
// it is set, else the shared folder (SystemDir) when it exists, else
// $HOME/.duckdb/extensions. from is Result.From: dirOrigin for DirEnv (empty:
// "the environment variable ..."), FromSystem and the folder for the shared
// one, FromHome otherwise.
// An empty DirEnv counts as unset, as every variable here does (compose
// passes ${NAME:-}), unless dirOrigin names where it came from: a caller
// names an origin for an empty value only when something wrote it on
// purpose (a "duckdb-extension-dir =" line of dbtrail.cnf, see
// cli.OptionFileOrigin), and that is refused, naming the line. It
// fails rather than guess: with no usable home folder DuckDB itself looks
// under /.duckdb, and a process whose HOME duckdbutil.LoadHTTPFS moved to a
// temporary folder would look there; neither is a place anything installs an
// extension to.
func BaseDir(dirOrigin string) (dir, from string, err error) {
	named := dirOrigin != ""
	if !named {
		dirOrigin = envOrigin
	}
	if raw, ok := os.LookupEnv(DirEnv); ok && (raw != "" || named) {
		d, err := cleanOverride(raw, dirOrigin)
		return d, dirOrigin, err
	}
	if d, ok := sharedDir(); ok {
		return d, FromSystem + " " + d, nil
	}
	home := os.Getenv("HOME")
	if strings.TrimSpace(home) == "" {
		return "", FromHome, errors.New("HOME is not set, so there is no default folder; " + setHint)
	}
	if was, ok := movedHome(home); ok {
		why := fmt.Sprintf("%q could not be used", was)
		if was == "" {
			why = "HOME was not set"
		}
		return "", FromHome, fmt.Errorf("HOME was moved by this process to the temporary folder %s because %s, and extensions are not installed there; %s", home, why, setHint)
	}
	fi, err := os.Stat(home)
	switch {
	case err != nil:
		return "", FromHome, fmt.Errorf("the home folder %s cannot be used (%s); %s", home, cause(err), setHint)
	case !fi.IsDir():
		return "", FromHome, fmt.Errorf("the home folder %s is not a folder; %s", home, setHint)
	}
	return filepath.Join(home, ".duckdb", "extensions"), FromHome, nil
}

func cleanOverride(raw, origin string) (string, error) {
	d := strings.TrimSpace(raw)
	switch {
	case raw == "":
		return "", fmt.Errorf("%s is empty; give an absolute folder, or remove the line to use the home folder", origin)
	case d == "":
		return "", fmt.Errorf("%s holds only spaces; give an absolute folder, or leave it unset to use the home folder", origin)
	case strings.ContainsAny(d, "\r\n"):
		return "", fmt.Errorf("%s holds more than one line; it must be one absolute folder", origin)
	case strings.HasPrefix(d, "~"):
		return "", fmt.Errorf("%s is %q: ~ is not expanded there; write the full path", origin, d)
	case !filepath.IsAbs(d):
		return "", fmt.Errorf("%s is %q, a relative path; it must be absolute, because a service and a terminal start in different folders", origin, d)
	}
	return filepath.Clean(d), nil
}

// Dir is the folder this build's engine looks in for extension files:
// BaseDir()/<version>/<platform>.
func Dir(o Options) (string, error) {
	l, err := locate(o)
	return l.dir, err
}

// Path is the full path of extension name's file, e.g.
// Dir()/spatial.duckdb_extension. name is an extension name as DuckDB spells
// it on disk: lowercase letters, digits and underscores; anything else
// (empty, uppercase, a space, a slash) is refused rather than folded.
func Path(name string, o Options) (string, error) {
	if err := checkName(name); err != nil {
		return "", err
	}
	l, err := locate(o)
	if err != nil {
		return "", err
	}
	return filepath.Join(l.dir, name+".duckdb_extension"), nil
}

func checkName(name string) error {
	if name == "" {
		return errors.New("empty extension name")
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_') {
			return fmt.Errorf("%q is not an extension name: use lowercase letters, digits and underscores", name)
		}
	}
	return nil
}

type location struct {
	base, dir, from string
	engine          Engine
}

func locate(o Options) (location, error) {
	base, from, err := BaseDir(o.DirOrigin)
	if err != nil {
		return location{from: from}, err
	}
	if err := o.Engine.check(); err != nil {
		return location{from: from}, err
	}
	return location{base: base, dir: filepath.Join(base, o.Engine.Version, o.Engine.Platform), from: from, engine: o.Engine}, nil
}

// State is what Probe found.
type State string

const (
	// StateFound: a readable file whose footer names this build's platform
	// and, where DuckDB requires it, its engine version. Its signature is not
	// checked, so this says the file is the right one, not that LOAD will
	// accept it.
	StateFound State = "found"
	// StateMissing: nothing at the path, or a link to nothing.
	StateMissing State = "missing"
	// StateUnreadable: something is there and could not be read.
	StateUnreadable State = "unreadable"
	// StateUnusable: something is there that DuckDB would refuse: a folder,
	// a file under a path part that is a file, a file too short or without
	// the footer, or one built for another platform or engine version.
	StateUnusable State = "unusable"
	// StateUnknown: where to look could not be decided (see Reason).
	StateUnknown State = "unknown"
)

// Result is one extension's probe.
type Result struct {
	Name  string `json:"name"`
	State State  `json:"state"`
	// Path is the file looked for; empty when State is StateUnknown.
	Path string `json:"path,omitempty"`
	// From names what decided the base folder: HOME, or where the
	// duckdb-extension-dir value came from.
	From string `json:"from,omitempty"`
	// Platform and EngineVersion are what the file's footer says it was
	// built for, when a footer was read.
	Platform      string `json:"platform,omitempty"`
	EngineVersion string `json:"duckdb_version,omitempty"`
	// Reason says why the state is not StateFound, or what was not compared.
	Reason string `json:"reason,omitempty"`
}

// Probe looks for extension name's file and reads its footer (the last 512
// bytes, never the whole file). It never downloads, loads or writes
// anything, and every failure is a State, not an error.
func Probe(name string, o Options) Result {
	r := Result{Name: name}
	if err := checkName(name); err != nil {
		r.State, r.Reason = StateUnknown, err.Error()
		return r
	}
	l, err := locate(o)
	r.From = l.from
	if err != nil {
		r.State, r.Reason = StateUnknown, firstLine(err)
		return r
	}
	r.Path = filepath.Join(l.dir, name+".duckdb_extension")
	probeFile(&r, l)
	return r
}

func probeFile(r *Result, l location) {
	fi, err := os.Stat(r.Path)
	switch {
	case errors.Is(err, syscall.ENOTDIR):
		r.State, r.Reason = StateUnusable, "a part of this path is a file, not a folder"
		if part := fileOnTheWay(r.Path); part != "" {
			r.Reason += ": " + part
		}
		return
	case errors.Is(err, fs.ErrNotExist):
		r.State = StateMissing
		r.Reason = missingReason(r.Path, l)
		return
	case errors.Is(err, fs.ErrPermission):
		r.State, r.Reason = StateUnreadable, deniedReason(r.Path)
		return
	case err != nil:
		r.State, r.Reason = StateUnreadable, cause(err)
		return
	case fi.IsDir():
		r.State, r.Reason = StateUnusable, "it is a folder, not a file"
		return
	case fi.Size() < footerSize:
		r.State, r.Reason = StateUnusable, fmt.Sprintf("it is %d bytes; a DuckDB extension is at least %d", fi.Size(), footerSize)
		return
	}
	f, err := os.Open(r.Path)
	if err != nil {
		r.State, r.Reason = StateUnreadable, cause(err)
		if errors.Is(err, fs.ErrPermission) {
			r.Reason = "this user may not read the file (" + cause(err) + ")"
		}
		return
	}
	defer f.Close()
	footer := make([]byte, footerSize)
	if _, err := f.ReadAt(footer, fi.Size()-footerSize); err != nil {
		r.State, r.Reason = StateUnreadable, cause(err)
		return
	}
	judgeFooter(r, footer, l.engine)
}

// judgeFooter grades a footer against the engine, as DuckDB's LOAD does
// before it checks the signature.
func judgeFooter(r *Result, footer []byte, e Engine) {
	field := func(off int) string {
		b := footer[off : off+fieldSize]
		if i := strings.IndexByte(string(b), 0); i >= 0 {
			b = b[:i]
		}
		return printable(string(b))
	}
	if field(offMagic) != magic {
		r.State, r.Reason = StateUnusable, "it has no DuckDB extension footer"
		return
	}
	r.Platform, r.EngineVersion = field(offPlatform), field(offEngine)
	abi := field(offABI)
	if r.Platform != e.Platform {
		r.State, r.Reason = StateUnusable, fmt.Sprintf("it was built for %s and this build is %s", r.Platform, e.Platform)
		return
	}
	switch abi {
	case "", "CPP", "C_STRUCT_UNSTABLE":
		// A C++ extension, and one on the unstable C API, load only into
		// the exact DuckDB version they were built for. An empty type is
		// how files from before the field existed read.
		if r.EngineVersion != e.Version {
			r.State, r.Reason = StateUnusable, fmt.Sprintf("it was built for DuckDB %s and this build runs %s", r.EngineVersion, e.Version)
			return
		}
		r.State = StateFound
	case "C_STRUCT":
		// The stable C API: the field holds the C API version, which DuckDB
		// compares by its own rules; not repeated here.
		r.State, r.Reason = StateFound, fmt.Sprintf("a C_STRUCT extension: its DuckDB version (%s) was not compared", r.EngineVersion)
	default:
		r.State, r.Reason = StateUnusable, fmt.Sprintf("its footer names an extension type DuckDB does not know (%q)", abi)
	}
}

// printable replaces control and non-ASCII bytes, so a footer field never
// prints as anything but one line of text.
func printable(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c < 0x20 || c > 0x7e {
			b[i] = '?'
		}
	}
	return string(b)
}

// missingReason says more than "not there" when there is more to say: a
// link to nothing, or a folder of the caller's own that does not exist.
func missingReason(path string, l location) string {
	if li, err := os.Lstat(path); err == nil && li.Mode()&os.ModeSymlink != 0 {
		target, err := os.Readlink(path)
		if err != nil {
			return "it is a link that could not be read (" + cause(err) + ")"
		}
		return "it is a link to " + target + ", which does not exist"
	}
	if strings.HasPrefix(l.from, FromSystem+" ") {
		// Three things fill this folder, and this process cannot tell which
		// one it runs under, so the sentence names them all. Without Docker,
		// install-server.sh adds the file only for the programs its packages
		// put in /usr/bin, and only for a DuckDB version it has the SHA-256
		// of, so "run the installer again" is said only where its step said
		// so itself (no network, a full disk). With Docker Compose, the
		// folder is the dbtrail-duckdb volume, which the duckdb-spatial
		// service fills for its image (docker-compose.yml), and its log says
		// how its last run ended; it runs on every start, so a file it is
		// still downloading reads as missing. DBTRAIL_SKIP_SPATIAL=1 stops
		// both. With the Helm chart it is a folder of the state volume, which
		// an init container fills before the console starts (#3714).
		return fmt.Sprintf("DBTrail puts the build for DuckDB %s on %s in this folder only when it knows that DuckDB version, and not with DBTRAIL_SKIP_SPATIAL=1. Without Docker, its installer does, for the programs of its packages, in /usr/bin; if its step \"Adding DuckDB's spatial extension\" said to run the installer again (no network, a full disk), doing that adds the file. With Docker Compose, the stack's duckdb-spatial service does, for its image, each time the stack starts, and it may still be downloading: docker compose logs duckdb-spatial says how its last run ended, and docker compose up duckdb-spatial runs it again. On Kubernetes, the Helm chart's duckdb-spatial step does, each time the pod with the web interface starts: kubectl logs dbtrail-0 -c duckdb-spatial says how it ended (dbtrail is the release's name; add -n and its namespace). With duckdbSpatial.download set to false that step does not exist, and the file is put there by hand: docs/kubernetes.md, DuckDB's spatial extension, has the commands", l.engine.Version, l.engine.Platform)
	}
	if l.from == FromHome {
		return sharedIgnored()
	}
	if l.from != FromHome {
		if li, err := os.Lstat(l.base); err == nil && li.Mode()&os.ModeSymlink != 0 {
			if _, err := os.Stat(l.base); errors.Is(err, fs.ErrNotExist) {
				target, err := os.Readlink(l.base)
				if err != nil {
					return "the folder " + l.base + " is a link that could not be read (" + cause(err) + ")"
				}
				return "the folder " + l.base + " is a link to " + target + ", which does not exist"
			}
		}
		if _, err := os.Stat(l.base); errors.Is(err, fs.ErrNotExist) {
			return "the folder " + l.base + " does not exist"
		}
	}
	return ""
}

// fileOnTheWay is the first part of path, from the top, that exists and is
// not a folder; "" when none is found.
func fileOnTheWay(path string) string {
	for _, p := range prefixes(path) {
		fi, err := os.Stat(p)
		if err != nil {
			return ""
		}
		if !fi.IsDir() {
			return p
		}
	}
	return ""
}

// deniedReason names the folder that keeps this user out of path: the parent
// of the first part, from the top, that cannot be looked at.
func deniedReason(path string) string {
	for _, p := range prefixes(path) {
		if _, err := os.Stat(p); errors.Is(err, fs.ErrPermission) {
			return "the folder " + filepath.Dir(p) + " does not let this user in (permission denied)"
		}
	}
	return "permission denied"
}

// prefixes is every path from the first folder under the root down to path.
func prefixes(path string) []string {
	var out []string
	for p := filepath.Clean(path); ; p = filepath.Dir(p) {
		if filepath.Dir(p) == p {
			break
		}
		out = append([]string{p}, out...)
	}
	return out
}

// Summary is the one-line account doctor and status print, e.g. "found at
// /home/u/.duckdb/extensions/v1.5.6/linux_arm64/spatial.duckdb_extension;
// folder from HOME".
func (r Result) Summary() string {
	var s string
	switch r.State {
	case StateFound:
		s = "found at " + r.Path
	case StateMissing:
		s = "not installed: looked for " + r.Path
	case StateUnreadable:
		s = r.Path + " cannot be read"
	case StateUnusable:
		s = r.Path + " cannot be loaded"
	default:
		return "not checked: " + r.Reason
	}
	if r.Reason != "" {
		sep := "; "
		if r.State == StateUnreadable || r.State == StateUnusable {
			sep = ": "
		}
		s += sep + r.Reason
	}
	return s + "; folder from " + r.From
}

// cause is an error without the path a *fs.PathError repeats: the summary
// names the path already.
func cause(err error) string {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return firstLine(pe.Err)
	}
	return firstLine(err)
}

func firstLine(err error) string {
	s, _, _ := strings.Cut(err.Error(), "\n")
	return s
}
