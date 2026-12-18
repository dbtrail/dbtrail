// Package duckdbext answers where a DuckDB extension file is expected on this
// machine and whether the one there could be loaded, without loading it,
// downloading it, or opening anything but a throwaway in-memory engine to ask
// its version and platform.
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
// A SQL worker (internal/sqlsandbox) runs with a scrubbed environment that
// keeps HOME but drops DirEnv, so whatever loads an extension there must
// resolve the folder in the parent process and hand it over; it cannot
// re-read DirEnv in the worker.
package duckdbext

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	_ "github.com/duckdb/duckdb-go/v2" // the engine whose version and platform the folder is named after
)

// DirEnv overrides the base folder (DuckDB's extension_directory). It must be
// an absolute path: a relative one would resolve against whatever folder each
// process starts in, and a service and a terminal start in different ones.
const DirEnv = "BINTRAIL_DUCKDB_EXTENSION_DIR"

// Where the base folder came from, as Result.From reports it.
const (
	FromEnv  = DirEnv
	FromHome = "HOME"
)

// footerSize is the trailer DuckDB reads from every extension file: 256 bytes
// of metadata in eight 32-byte fields, then a 256-byte signature. DuckDB
// refuses a shorter file ("Valid DuckDB extensions must be at least 512
// bytes", measured on 1.5.6).
const (
	footerSize = 512
	fieldSize  = 32
)

// Offsets of the metadata fields inside the footer, measured on the official
// spatial builds for linux_arm64 and linux_amd64 of DuckDB 1.5.6. Each field
// is NUL-padded text; DuckDB reads them in reverse order.
const (
	offABI        = 3 * fieldSize // "CPP", "C_STRUCT", ...
	offExtVersion = 4 * fieldSize // the extension's own version, e.g. "04270fe"
	offEngine     = 5 * fieldSize // the DuckDB version it was built for, e.g. "v1.5.6"
	offPlatform   = 6 * fieldSize // e.g. "linux_arm64"
	offMagic      = 7 * fieldSize // "4"
)

// magic is the value DuckDB expects in the last metadata field.
const magic = "4"

// engineIdentity asks the linked engine for its version and platform. A test
// replaces it to stand for another build.
var engineIdentity = queryEngine

func queryEngine() (version, platform string, err error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return "", "", fmt.Errorf("open an in-memory DuckDB: %w", err)
	}
	defer db.Close()
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		return "", "", fmt.Errorf("read the DuckDB version: %w", err)
	}
	if err := db.QueryRow("PRAGMA platform").Scan(&platform); err != nil {
		return "", "", fmt.Errorf("read the DuckDB platform: %w", err)
	}
	if version == "" || platform == "" {
		return "", "", fmt.Errorf("DuckDB answered an empty version (%q) or platform (%q)", version, platform)
	}
	return version, platform, nil
}

// Platform is the platform DuckDB names its extension folders and files
// after on this build (linux_amd64, linux_arm64, osx_arm64, ...), as the
// linked engine reports it. A file built for another platform is refused by
// DuckDB at LOAD.
func Platform() (string, error) {
	_, p, err := engineIdentity()
	return p, err
}

// Version is the DuckDB version of the linked engine ("v1.5.6"), the folder
// name between the base folder and the platform.
func Version() (string, error) {
	v, _, err := engineIdentity()
	return v, err
}

// BaseDir is the folder DuckDB's extension_directory would name: DirEnv when
// it is set, else $HOME/.duckdb/extensions. from says which (FromEnv or
// FromHome). It fails rather than guess: with no usable home folder DuckDB
// itself looks under /.duckdb, and a process that has called
// duckdbutil.LoadHTTPFS has moved HOME to a temporary folder, neither of
// which is a place anything installs an extension to.
func BaseDir() (dir, from string, err error) {
	if raw, ok := os.LookupEnv(DirEnv); ok && strings.TrimSpace(raw) != "" {
		d, err := cleanOverride(raw)
		return d, FromEnv, err
	}
	home := os.Getenv("HOME")
	if strings.TrimSpace(home) == "" {
		return "", FromHome, fmt.Errorf("HOME is not set, so there is no default folder; set %s to an absolute folder", DirEnv)
	}
	fi, err := os.Stat(home)
	switch {
	case err != nil:
		return "", FromHome, fmt.Errorf("the home folder %s cannot be used (%s); set %s to an absolute folder", home, firstLine(err), DirEnv)
	case !fi.IsDir():
		return "", FromHome, fmt.Errorf("the home folder %s is not a folder; set %s to an absolute folder", home, DirEnv)
	}
	return filepath.Join(home, ".duckdb", "extensions"), FromHome, nil
}

func cleanOverride(raw string) (string, error) {
	d := strings.TrimSpace(raw)
	switch {
	case strings.ContainsAny(d, "\r\n"):
		return "", fmt.Errorf("%s holds more than one line; it must be one absolute folder", DirEnv)
	case strings.HasPrefix(d, "~"):
		return "", fmt.Errorf("%s is %q: ~ is not expanded there; write the full path", DirEnv, d)
	case !filepath.IsAbs(d):
		return "", fmt.Errorf("%s is %q, a relative path; it must be absolute, because a service and a terminal start in different folders", DirEnv, d)
	}
	return filepath.Clean(d), nil
}

// Dir is the folder this build's engine looks in for extension files:
// BaseDir()/<version>/<platform>.
func Dir() (string, error) {
	l, err := locate()
	return l.dir, err
}

// Path is the full path of extension name's file, e.g.
// Dir()/spatial.duckdb_extension. name is an extension name as DuckDB spells
// it on disk: lowercase letters, digits and underscores; anything else
// (empty, uppercase, a space, a slash) is refused rather than folded.
func Path(name string) (string, error) {
	if err := checkName(name); err != nil {
		return "", err
	}
	l, err := locate()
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
	dir, from, version, platform string
}

func locate() (location, error) {
	base, from, err := BaseDir()
	if err != nil {
		return location{from: from}, err
	}
	version, platform, err := engineIdentity()
	if err != nil {
		return location{from: from}, err
	}
	return location{dir: filepath.Join(base, version, platform), from: from, version: version, platform: platform}, nil
}

// State is what Probe found.
type State string

const (
	// StateFound: a readable file whose footer names this build's platform
	// and engine version. Its signature is not checked, so this says the file
	// is the right one, not that LOAD will accept it.
	StateFound State = "found"
	// StateMissing: nothing at the path, or a link to nothing.
	StateMissing State = "missing"
	// StateUnreadable: something is there and could not be read.
	StateUnreadable State = "unreadable"
	// StateUnusable: something is there that DuckDB would refuse: a folder, a
	// file too short or without the footer, or one built for another platform
	// or engine version.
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
	// From names what decided the base folder: DirEnv or HOME.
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
func Probe(name string) Result {
	r := Result{Name: name}
	if err := checkName(name); err != nil {
		r.State, r.Reason = StateUnknown, err.Error()
		return r
	}
	l, err := locate()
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
	case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
		r.State = StateMissing
		if li, lerr := os.Lstat(r.Path); lerr == nil && li.Mode()&os.ModeSymlink != 0 {
			target, _ := os.Readlink(r.Path)
			r.Reason = "it is a link to " + target + ", which does not exist"
		}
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
		return
	}
	defer f.Close()
	footer := make([]byte, footerSize)
	if _, err := f.ReadAt(footer, fi.Size()-footerSize); err != nil {
		r.State, r.Reason = StateUnreadable, cause(err)
		return
	}
	field := func(off int) string {
		b := footer[off : off+fieldSize]
		if i := bytes.IndexByte(b, 0); i >= 0 {
			b = b[:i]
		}
		return string(b)
	}
	if field(offMagic) != magic {
		r.State, r.Reason = StateUnusable, "it has no DuckDB extension footer"
		return
	}
	r.Platform, r.EngineVersion = field(offPlatform), field(offEngine)
	abi := field(offABI)
	switch {
	case r.Platform != l.platform:
		r.State, r.Reason = StateUnusable, fmt.Sprintf("it was built for %s and this build is %s", r.Platform, l.platform)
	case (abi == "" || abi == "CPP") && r.EngineVersion != l.version:
		r.State, r.Reason = StateUnusable, fmt.Sprintf("it was built for DuckDB %s and this build runs %s", r.EngineVersion, l.version)
	case abi != "" && abi != "CPP":
		// A C API extension carries the C API version there, which DuckDB
		// compares by its own rules; not repeated here.
		r.State, r.Reason = StateFound, fmt.Sprintf("a %s extension: its DuckDB version (%s) was not compared", abi, r.EngineVersion)
	default:
		r.State = StateFound
	}
}

// Summary is the one-line account doctor and status print, e.g. "found at
// /home/u/.duckdb/extensions/v1.5.6/linux_arm64/spatial.duckdb_extension
// (folder from HOME)".
func (r Result) Summary() string {
	from := ""
	if r.From != "" {
		from = " (folder from " + r.From + ")"
	}
	switch r.State {
	case StateFound:
		s := "found at " + r.Path + from
		if r.Reason != "" {
			s += "; " + r.Reason
		}
		return s
	case StateMissing:
		s := "not installed: looked for " + r.Path + from
		if r.Reason != "" {
			s += "; " + r.Reason
		}
		return s
	case StateUnreadable:
		return r.Path + from + " cannot be read: " + r.Reason
	case StateUnusable:
		return r.Path + from + " cannot be loaded: " + r.Reason
	default:
		return "not checked: " + r.Reason
	}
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
