package cli

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/spf13/cobra"
)

// EnvBinding maps a CLI flag name to its BINTRAIL_ environment variable.
type EnvBinding struct {
	Flag   string
	EnvVar string
}

// EnvBindings defines all flag-to-env-var mappings. Used by BindCommandEnv
// to apply environment variables to Cobra flags. The corresponding
// envSections variable in cmd/bintrail/config.go defines the same env vars
// grouped by category for template generation (a config_test cross-checks the
// two stay in sync).
var EnvBindings = []EnvBinding{
	{"index-dsn", "BINTRAIL_INDEX_DSN"},
	{"source-dsn", "BINTRAIL_SOURCE_DSN"},
	{"source-flavor", "BINTRAIL_SOURCE_FLAVOR"},
	{"schemas", "BINTRAIL_SCHEMAS"},
	{"tables", "BINTRAIL_TABLES"},
	{"bintrail-id", "BINTRAIL_ID"},
	{"archive-dir", "BINTRAIL_ARCHIVE_DIR"},
	{"archive-s3", "BINTRAIL_ARCHIVE_S3"},
	{"archive-s3-region", "BINTRAIL_ARCHIVE_S3_REGION"},
	{"server-id", "BINTRAIL_SERVER_ID"},
	{"server-uuid", "BINTRAIL_SERVER_UUID"},
	{"batch-size", "BINTRAIL_BATCH_SIZE"},
	{"s3-bucket", "BINTRAIL_S3_BUCKET"},
	{"s3-region", "BINTRAIL_S3_REGION"},
	{"s3-arn", "BINTRAIL_S3_ARN"},
	{"metrics-addr", "BINTRAIL_METRICS_ADDR"},
	{"metrics-scrape-interval", "BINTRAIL_METRICS_SCRAPE_INTERVAL"},
	{"ssl-mode", "BINTRAIL_SSL_MODE"},
	{"ssl-ca", "BINTRAIL_SSL_CA"},
	{"ssl-cert", "BINTRAIL_SSL_CERT"},
	{"ssl-key", "BINTRAIL_SSL_KEY"},
	{"api-key", "BINTRAIL_API_KEY"},
	{"endpoint", "BINTRAIL_AGENT_ENDPOINT"},
	{"buffer-retain", "BINTRAIL_BUFFER_RETAIN"},
	{"buffer-max-events", "BINTRAIL_BUFFER_MAX_EVENTS"},
	{"buffer-max-bytes", "BINTRAIL_BUFFER_MAX_BYTES"},
	{"start-gtid", "BINTRAIL_START_GTID"},
	{"s3-prefix", "BINTRAIL_S3_PREFIX"},
	{"flush-interval", "BINTRAIL_FLUSH_INTERVAL"},
	{"gap-timeout", "BINTRAIL_STREAM_GAP_TIMEOUT"},
	{"max-reconnect-attempts", "BINTRAIL_AGENT_MAX_RECONNECT_ATTEMPTS"},
	{"column-eq", "BINTRAIL_COLUMN_EQ"},
	{"auth-method", "BINTRAIL_AUTH_METHOD"},
	{"query-timeout", "BINTRAIL_SHIM_QUERY_TIMEOUT"},
	{"max-connections", "BINTRAIL_SHIM_MAX_CONNECTIONS"},
	{"max-fulltable-queries", "BINTRAIL_SHIM_MAX_FULLTABLE_QUERIES"},
	{"rotate-retain", "BINTRAIL_ROTATE_RETAIN"},
	{"rotate-interval", "BINTRAIL_ROTATE_INTERVAL"},
	{"rotate-add-future", "BINTRAIL_ROTATE_ADD_FUTURE"},
	{"baseline-retain", "BINTRAIL_BASELINE_RETAIN"},
	{"warehouse", "BINTRAIL_ICEBERG_WAREHOUSE"},
	{"ultrafast", "BINTRAIL_ULTRAFAST"},
	{"duckdb-threads", "BINTRAIL_DUCKDB_THREADS"},
	{"duckdb-memory-limit", "BINTRAIL_DUCKDB_MEMORY_LIMIT"},
	{"max-script-bytes", "BINTRAIL_RECOVER_MAX_BYTES"},
	{"warn-event-threshold", "BINTRAIL_RECONSTRUCT_WARN_EVENTS"},
	{"fetch-batch-size", "BINTRAIL_RECONSTRUCT_FETCH_BATCH"},
}

var envOnce sync.Once

// envFileUsed is the path of the env file that was read, when one was. See
// EnvFileUsed.
var envFileUsed atomic.Value

// EnvFileUsed is the path of the env file this process read when it started
// (.bintrail.env in the folder it was started in, or config.env), or "" when
// it read none, for `dbtrail config show` to say where a value came from.
func EnvFileUsed() string {
	p, _ := envFileUsed.Load().(string)
	return p
}

// envFromFile holds the variables an env file put into the environment, as
// opposed to the ones the process was started with. See FromEnvFile.
var envFromFile sync.Map

// FromEnvFile reports whether key is in the environment because an env file
// set it (.bintrail.env in the working directory, or config.env), and not
// because the process was started with it.
//
// The env file is loaded when the program starts, for every command, and the
// first one looked for is in the working directory: whoever prepared the
// folder a command is run in chooses its values. That is a convenience for
// where an index lives. It is not acceptable for what decides where a
// command sends a password, and such a command asks here first.
func FromEnvFile(key string) bool {
	_, ok := envFromFile.Load(key)
	return ok
}

// TestEnvFilePath is the env file a test's ApplyEnvFileForTest is said to
// have come from (EnvFileUsed).
const TestEnvFilePath = "/test/.bintrail.env"

// ApplyEnvFileForTest applies data as an env file would be, and returns the
// function that takes it back. The real load happens once, before any test
// runs, so a test about a variable that came from a file has no other way to
// make one.
func ApplyEnvFileForTest(data string) (undo func()) {
	before := map[any]bool{}
	envFromFile.Range(func(k, _ any) bool { before[k] = true; return true })
	parseAndSetEnv(data)
	usedBefore := EnvFileUsed()
	envFileUsed.Store(TestEnvFilePath)
	return func() {
		envFileUsed.Store(usedBefore)
		envFromFile.Range(func(k, _ any) bool {
			if !before[k] {
				os.Unsetenv(k.(string))
				envFromFile.Delete(k)
			}
			return true
		})
	}
}

// LoadEnvFile loads the env file once per process. It is the whole API other
// binaries in this module need (#963): bintrail-console used to carry a
// byte-for-byte copy of loadEnvFile/parseAndSetEnv plus its own sync.Once, so
// any change to env-file semantics landed in one binary and silently not the
// other — the skew #529's extraction was meant to prevent.
//
// Sharing the Once is not just tidier, it is more correct: consoleapp imports
// this package, so two Onces in one process meant the file could be read
// twice.
func LoadEnvFile() { envOnce.Do(loadEnvFile) }

// loadEnvFile reads the first found env file and loads its key=value pairs
// into the process environment without overwriting already-set variables.
// Locations tried in order:
//  1. .bintrail.env in the current directory
//  2. ~/.config/bintrail/config.env
//
// Then it reads the option file (/etc/dbtrail/dbtrail.cnf), for what is
// still unset.
func loadEnvFile() {
	loadEnvFiles()
	loadOptionFile()
}

// NoWorkdirEnvFileEnv, set to 1 in the environment a program is started
// with, makes it skip .bintrail.env in the working folder (#3606). A command
// that starts another of these programs on someone's behalf sets it:
// `dbtrail export iceberg`, run as root, starts bintrail in whatever folder
// the caller stood in, and whoever can write there would otherwise choose
// that program's settings (where it writes, which S3 endpoint it talks to)
// with a file of theirs. config.env in the home folder and the option file
// are still read: they are the caller's own and the administrator's.
const NoWorkdirEnvFileEnv = "BINTRAIL_NO_WORKDIR_ENV_FILE"

// loadEnvFiles reads the first env file found, as loadEnvFile describes.
func loadEnvFiles() {
	var paths []string
	if os.Getenv(NoWorkdirEnvFileEnv) != "1" {
		paths = append(paths, ".bintrail.env")
	}
	if home, err := os.UserHomeDir(); err == nil {
		paths = append(paths, filepath.Join(home, ".config", "bintrail", "config.env"))
	}
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				fmt.Fprintf(os.Stderr, "warning: found %s but could not read it: %v\n", p, err)
			}
			continue
		}
		parseAndSetEnv(string(data))
		// The folder the program was started in is part of which file
		// that is: said in full.
		if abs, err := filepath.Abs(p); err == nil {
			p = abs
		}
		envFileUsed.Store(p)
		break // use first found
	}
}

// parseAndSetEnv parses key=value lines from data and sets them as
// environment variables. Blank lines and lines whose first non-whitespace
// character is # are skipped. Lines without an = sign produce a warning.
// Values may be surrounded by single or double quotes (stripped).
// Variables already set in the environment are not overwritten.
func parseAndSetEnv(data string) {
	scanner := bufio.NewScanner(strings.NewReader(data))
	// Allow long values (base64 keys, DSN lists): the default 64KiB token
	// limit would abort the scan silently. See scanner.Err() check below.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			fmt.Fprintf(os.Stderr, "warning: skipping malformed line in env file (no '='): %s\n", line)
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)

		// Strip surrounding quotes.
		if len(val) >= 2 {
			if (val[0] == '"' && val[len(val)-1] == '"') ||
				(val[0] == '\'' && val[len(val)-1] == '\'') {
				val = val[1 : len(val)-1]
			}
		}

		// Don't overwrite already-set env vars.
		if _, exists := os.LookupEnv(key); !exists {
			os.Setenv(key, val)
			envFromFile.Store(key, true)
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "warning: stopped reading env file (%v): variables after this point were NOT loaded\n", err)
	}
}

// BindCommandEnv loads the env file (once) and applies BINTRAIL_*
// environment variables to any matching flags on cmd. Only flags that
// exist on the command are affected. The flag is marked as Changed so
// that MarkFlagRequired is satisfied.
//
// Call this in each command's init() after defining flags:
//
//	func init() {
//	    myCmd.Flags().StringVar(&myFlag, "index-dsn", "", "...")
//	    cli.BindCommandEnv(myCmd)
//	    rootCmd.AddCommand(myCmd)
//	}
func BindCommandEnv(cmd *cobra.Command) {
	envOnce.Do(loadEnvFile)
	for _, b := range EnvBindings {
		v := os.Getenv(b.EnvVar)
		if v == "" {
			continue
		}
		// Try local flags first, then persistent flags.
		if f := cmd.Flags().Lookup(b.Flag); f != nil {
			if err := cmd.Flags().Set(b.Flag, v); err != nil {
				fmt.Fprintf(os.Stderr, "warning: cannot set --%s from %s: %v\n", b.Flag, b.EnvVar, err)
			}
			continue
		}
		if cmd.PersistentFlags().Lookup(b.Flag) != nil {
			if err := cmd.PersistentFlags().Set(b.Flag, v); err != nil {
				fmt.Fprintf(os.Stderr, "warning: cannot set --%s from %s: %v\n", b.Flag, b.EnvVar, err)
			}
		}
	}
}
