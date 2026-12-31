// Package settings is the one list of the settings DBTrail's programs read
// from the environment (#2671): every BINTRAIL_* name any of them reads, what
// kind of name it is, and whether its value is a secret.
//
// It is the ground a later option file (dbtrail.cnf) stands on: the file will
// accept an option only when this list has it as a Setting, and `dbtrail
// config show` will hide the value of every Secret. Until then the list reads
// nothing and changes nothing; a test keeps it equal to the names the code
// reads, in both directions, so it cannot drift.
//
// It has no dependencies, so every program can use it, bintrail-mcp
// included.
package settings

import (
	"slices"
	"strings"
	"sync"
)

// Kind says what a name is for.
type Kind int

const (
	// Setting is an operator's setting.
	Setting Kind = iota
	// Internal is set by DBTrail itself, or by its own compose file or
	// wrapper, for another of its processes. An operator never sets it, and
	// an option file must never be able to.
	Internal
	// Retired is read only to say it no longer does anything.
	Retired
	// Test is read by the test harness only.
	Test
)

func (k Kind) String() string {
	switch k {
	case Setting:
		return "setting"
	case Internal:
		return "internal"
	case Retired:
		return "retired"
	case Test:
		return "test"
	}
	return "unknown"
}

// Entry is one name.
type Entry struct {
	// Env is the environment variable, BINTRAIL_ included.
	Env  string
	Kind Kind
	// Secret: the value holds a password, a token, a key, or a URL or DSN
	// that carries one. It is never shown.
	Secret bool
}

// Option is the entry's name in an option file: the variable without
// BINTRAIL_, in lower case, with dashes, as MySQL writes its options
// (BINTRAIL_STATUS_LOG_INTERVAL is status-log-interval).
func (e Entry) Option() string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(e.Env, "BINTRAIL_")), "_", "-")
}

var (
	mu    sync.Mutex
	added []Entry
)

// Register adds names a program built on this repository reads of its own.
// It is for a build that embeds these programs and adds features; nothing in
// this repository calls it. A name already listed is ignored.
func Register(entries ...Entry) {
	mu.Lock()
	defer mu.Unlock()
	for _, e := range entries {
		if _, ok := lookupLocked(e.Env); !ok {
			added = append(added, e)
		}
	}
}

// All is every name, sorted by variable.
func All() []Entry {
	mu.Lock()
	defer mu.Unlock()
	out := append(slices.Clone(table), added...)
	slices.SortFunc(out, func(a, b Entry) int { return strings.Compare(a.Env, b.Env) })
	return out
}

// Lookup finds a name by its variable.
func Lookup(env string) (Entry, bool) {
	mu.Lock()
	defer mu.Unlock()
	return lookupLocked(env)
}

// ByOption finds a name by how an option file writes it (see Entry.Option).
// The name is matched in lower case with every _ read as -.
func ByOption(option string) (Entry, bool) {
	option = strings.ToLower(strings.ReplaceAll(option, "_", "-"))
	if option == "" {
		return Entry{}, false
	}
	for _, e := range All() {
		if e.Option() == option {
			return e, true
		}
	}
	return Entry{}, false
}

// Nearest is the operator setting whose option name is closest to option,
// for a "did you mean" after a typo, or "" when none is close. A name written
// the way the environment writes it (BINTRAIL_COMMIT_WITHIN) is matched
// without its prefix.
func Nearest(option string) string {
	option = strings.ToLower(strings.ReplaceAll(option, "_", "-"))
	option = strings.TrimPrefix(option, "bintrail-")
	if option == "" {
		return ""
	}
	best, bestDist := "", 0
	for _, e := range All() {
		if e.Kind != Setting {
			continue
		}
		name := e.Option()
		d := distance(option, name)
		// A typo is a few letters; past a third of the name it is another word.
		if d > max(1, len(name)/3) {
			continue
		}
		if best == "" || d < bestDist || (d == bestDist && name < best) {
			best, bestDist = name, d
		}
	}
	return best
}

// EditDistance is distance, for a caller that suggests other names.
func EditDistance(a, b string) int { return distance(a, b) }

// distance is the number of single-letter insertions, deletions and
// replacements that turn a into b.
func distance(a, b string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

func lookupLocked(env string) (Entry, bool) {
	for _, list := range [][]Entry{table, added} {
		for _, e := range list {
			if e.Env == env {
				return e, true
			}
		}
	}
	return Entry{}, false
}

// table is every BINTRAIL_* name this repository's programs read, kept equal
// to the code by TestTableIsWhatTheCodeReads.
var table = []Entry{
	// Capture, the index and their connections.
	{Env: "BINTRAIL_INDEX_DSN", Secret: true},
	{Env: "BINTRAIL_SOURCE_DSN", Secret: true},
	{Env: "BINTRAIL_SOURCE_FLAVOR"},
	{Env: "BINTRAIL_SCHEMAS"},
	{Env: "BINTRAIL_TABLES"},
	{Env: "BINTRAIL_ID"},
	{Env: "BINTRAIL_SERVER_ID"},
	{Env: "BINTRAIL_SERVER_UUID"},
	{Env: "BINTRAIL_BATCH_SIZE"},
	{Env: "BINTRAIL_COMMIT_WITHIN"},
	{Env: "BINTRAIL_START_GTID"},
	{Env: "BINTRAIL_STREAM_GAP_TIMEOUT"},
	{Env: "BINTRAIL_SSL_MODE"},
	{Env: "BINTRAIL_SSL_CA"},
	{Env: "BINTRAIL_SSL_CERT"},
	{Env: "BINTRAIL_SSL_KEY"},
	{Env: "BINTRAIL_METRICS_ADDR"},
	{Env: "BINTRAIL_METRICS_SCRAPE_INTERVAL"},
	{Env: "BINTRAIL_DEBUG_PPROF"},
	{Env: "BINTRAIL_ROTATE_RETAIN"},
	{Env: "BINTRAIL_ROTATE_INTERVAL"},
	{Env: "BINTRAIL_ROTATE_ADD_FUTURE"},
	{Env: "BINTRAIL_ROTATE_EARLY_ARCHIVE"},
	{Env: "BINTRAIL_STATUS_LOG_INTERVAL"},
	{Env: "BINTRAIL_COLUMN_EQ"},

	// Archives, snapshots and S3.
	{Env: "BINTRAIL_ARCHIVE_DIR"},
	{Env: "BINTRAIL_ARCHIVE_S3"},
	{Env: "BINTRAIL_ARCHIVE_S3_REGION"},
	{Env: "BINTRAIL_BASELINE_DIR"},
	{Env: "BINTRAIL_BASELINE_S3"},
	{Env: "BINTRAIL_BASELINE_RETAIN"},
	{Env: "BINTRAIL_BASELINE_REFRESH_INTERVAL"},
	{Env: "BINTRAIL_BASELINE_TABLE_DELTAS"},
	{Env: "BINTRAIL_BASELINE_KEEP_DELETED_ROWS"},
	{Env: "BINTRAIL_BASELINE_REWRITE_JOB"},
	{Env: "BINTRAIL_BASELINE_CARRY_FORWARD_UNCHANGED"},
	// How an unchanged file is carried into the next snapshot: see carrystore.Env.
	{Env: "BINTRAIL_BASELINE_CARRY_FORWARD_LINKS"},
	{Env: "BINTRAIL_BASELINE_REREAD_REFUSED_TABLES"},
	{Env: "BINTRAIL_BASELINE_REREAD_STORED_VALUES"},
	{Env: "BINTRAIL_KEY_INDEX"},
	// How many goroutines parse a dump's text: see baseline.TableWorkersEnv.
	{Env: "BINTRAIL_BASELINE_TABLE_WORKERS"},
	// PostgreSQL only, on by default: see reconstruct.PGTableDeltaEnv.
	{Env: "BINTRAIL_PG_TABLE_DELTAS"},
	// PostgreSQL only, on by default: see baseline.PGTypedDisableEnv.
	{Env: "BINTRAIL_PG_TYPED_COPY"},
	// PostgreSQL only, off by default: see reconstruct.PGSortedCopyEnv.
	{Env: "BINTRAIL_PG_SORTED_COPY"},
	{Env: "BINTRAIL_S3_BUCKET"},
	{Env: "BINTRAIL_S3_REGION"},
	{Env: "BINTRAIL_S3_ARN"},
	{Env: "BINTRAIL_S3_PREFIX"},
	{Env: "BINTRAIL_S3_ENDPOINT"},
	{Env: "BINTRAIL_S3_PATH_STYLE"},
	{Env: "BINTRAIL_ICEBERG_WAREHOUSE"},
	{Env: "BINTRAIL_ICEBERG_CATALOG_CREDENTIAL", Secret: true},
	{Env: "BINTRAIL_ICEBERG_CATALOG_TOKEN", Secret: true},

	// Queries, recovery and DuckDB.
	{Env: "BINTRAIL_ULTRAFAST"},
	{Env: "BINTRAIL_DUCKDB_THREADS"},
	{Env: "BINTRAIL_DUCKDB_MEMORY_LIMIT"},
	{Env: "BINTRAIL_DUCKDB_NO_AWS_EXT"},
	{Env: "BINTRAIL_DUCKDB_EXTENSION_DIR"},
	{Env: "BINTRAIL_RECOVER_MAX_BYTES"},
	{Env: "BINTRAIL_RECONSTRUCT_WARN_EVENTS"},
	{Env: "BINTRAIL_RECONSTRUCT_FETCH_BATCH"},
	{Env: "BINTRAIL_MCP_QUERY_MAX_LIMIT"},

	// The agent and its buffer.
	{Env: "BINTRAIL_API_KEY", Secret: true},
	{Env: "BINTRAIL_AGENT_ENDPOINT"},
	{Env: "BINTRAIL_AGENT_MAX_RECONNECT_ATTEMPTS"},
	{Env: "BINTRAIL_BUFFER_RETAIN"},
	{Env: "BINTRAIL_BUFFER_MAX_EVENTS"},
	{Env: "BINTRAIL_BUFFER_MAX_BYTES"},
	{Env: "BINTRAIL_FLUSH_INTERVAL"},

	// The time-travel shim.
	{Env: "BINTRAIL_AUTH_METHOD"},
	{Env: "BINTRAIL_SHIM_QUERY_TIMEOUT"},
	{Env: "BINTRAIL_SHIM_MAX_CONNECTIONS"},
	{Env: "BINTRAIL_SHIM_MAX_FULLTABLE_QUERIES"},

	// The console daemon (serve, watch).
	{Env: "BINTRAIL_CONSOLE_LISTEN"},
	{Env: "BINTRAIL_CONSOLE_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_MONITORING_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_HISTORY_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_REGISTRATION_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_URL"},
	{Env: "BINTRAIL_CONSOLE_SERVERS"},
	{Env: "BINTRAIL_CONSOLE_AUTH"},
	{Env: "BINTRAIL_CONSOLE_MCP_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_TLS_CERT"},
	{Env: "BINTRAIL_CONSOLE_TLS_KEY"},
	{Env: "BINTRAIL_CONSOLE_ALLOWED_HOSTS"},
	{Env: "BINTRAIL_CONSOLE_ALLOW_SETUP"},
	{Env: "BINTRAIL_CONSOLE_FAMILY"},
	{Env: "BINTRAIL_CONSOLE_STARTUP_PAGE"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_DIR"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_S3"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_RETAIN"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_STAGING"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_TRIGGER"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_LOCK_MODE"},
	{Env: "BINTRAIL_CONSOLE_BASELINE_COMPRESS"},
	// On by default: see consoleapp/early_convert_3822.go.
	{Env: "BINTRAIL_CONSOLE_BASELINE_EARLY_CONVERT"},
	{Env: "BINTRAIL_CONSOLE_ARCHIVE_STAGING"},
	{Env: "BINTRAIL_CONSOLE_VERIFY_TRIGGER"},
	{Env: "BINTRAIL_CONSOLE_VERIFY_INTERVAL"},
	{Env: "BINTRAIL_CONSOLE_VERIFY_TABLES"},
	{Env: "BINTRAIL_CONSOLE_NOTIFY_WEBHOOK", Secret: true},
	{Env: "BINTRAIL_CONSOLE_SQL_MEMORY"},
	{Env: "BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT"},
	{Env: "BINTRAIL_CONSOLE_ROUTER_URL"},
	{Env: "BINTRAIL_CONSOLE_ROUTER_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_PG_ROUTER_URL"},
	{Env: "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_FLASHBACK_LISTEN"},
	{Env: "BINTRAIL_MEMORY_SHARE"},

	// The router: the MySQL port.
	{Env: "BINTRAIL_ROUTER_LISTEN"},
	{Env: "BINTRAIL_ROUTER_METRICS_ADDR"},
	{Env: "BINTRAIL_ROUTER_STATUS_TOKEN", Secret: true},
	{Env: "BINTRAIL_ROUTER_STATUS_TOKEN_FILE"},
	{Env: "BINTRAIL_ROUTER_CONSOLE_URL"},
	{Env: "BINTRAIL_ROUTER_CONCURRENCY"},
	{Env: "BINTRAIL_ROUTER_MAX_CONNECTIONS"},
	{Env: "BINTRAIL_ROUTER_MAX_WAIT"},
	{Env: "BINTRAIL_ROUTER_DRAIN_TIMEOUT"},
	{Env: "BINTRAIL_ROUTER_STATEMENT_TABLE"},
	{Env: "BINTRAIL_ROUTER_TLS_CERT"},
	{Env: "BINTRAIL_ROUTER_TLS_KEY"},
	// A router on another machine, with a copy of its own (#3888): the
	// listener watch serves, and the follow command that asks it.
	{Env: "BINTRAIL_CONSOLE_FOLLOW_LISTEN"},
	{Env: "BINTRAIL_CONSOLE_FOLLOW_TOKEN", Secret: true},
	{Env: "BINTRAIL_CONSOLE_FOLLOW_TOKEN_FILE"},
	{Env: "BINTRAIL_CONSOLE_FOLLOW_TLS_CERT"},
	{Env: "BINTRAIL_CONSOLE_FOLLOW_TLS_KEY"},
	{Env: "BINTRAIL_FOLLOW_FROM"},
	{Env: "BINTRAIL_FOLLOW_CA"},
	{Env: "BINTRAIL_FOLLOW_EVERY"},
	{Env: "BINTRAIL_FOLLOW_TOKEN", Secret: true},
	{Env: "BINTRAIL_FOLLOW_TOKEN_FILE"},
	// A second watch that waits to take the first one's place (#3888).
	{Env: "BINTRAIL_CONSOLE_STANDBY"},
	// A history store of two servers kept by watch (#3888).
	{Env: "BINTRAIL_INDEX_PAIR"},
	{Env: "BINTRAIL_INDEX_PAIR_TAKEOVER_AFTER"},
	// The PostgreSQL router: a process of its own (pg-router).
	{Env: "BINTRAIL_PG_ROUTER_LISTEN"},
	{Env: "BINTRAIL_PG_ROUTER_TLS_CERT"},
	{Env: "BINTRAIL_PG_ROUTER_TLS_KEY"},
	{Env: "BINTRAIL_PG_ROUTER_WORKERS"},
	{Env: "BINTRAIL_PG_ROUTER_THREADS"},
	{Env: "BINTRAIL_PG_ROUTER_MAX_CONNECTIONS"},
	{Env: "BINTRAIL_PG_ROUTER_MAX_SOURCE_CONNECTIONS"},
	{Env: "BINTRAIL_PG_ROUTER_COST_THRESHOLD"},
	{Env: "BINTRAIL_PG_ROUTER_SCAN_ROWS"},
	{Env: "BINTRAIL_PG_ROUTER_MAX_WAIT"},
	{Env: "BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT"},
	{Env: "BINTRAIL_PG_ROUTER_MEMORY_WAIT"},
	{Env: "BINTRAIL_PG_ROUTER_STATUS_ADDR"},
	{Env: "BINTRAIL_PG_ROUTER_STATUS_STATEMENTS"},
	{Env: "BINTRAIL_PG_ROUTER_CONSOLE_URL"},
	{Env: "BINTRAIL_PG_ROUTER_STATUS_TOKEN", Secret: true},
	{Env: "BINTRAIL_PG_ROUTER_STATUS_TOKEN_FILE"},
	// Which ROUTER_AWS_* the compose file was given (#2690), never values.
	{Env: "BINTRAIL_ROUTER_OWN_AWS_KEYS", Kind: Internal},
	// The same for PG_ROUTER_AWS_* and the pg-router service (#3142).
	{Env: "BINTRAIL_PG_ROUTER_OWN_AWS_KEYS", Kind: Internal},
	{Env: "BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS"},
	{Env: "BINTRAIL_CONSOLE_ROUTE_READ_ONLY"},
	{Env: "BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD"},
	{Env: "BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS"},
	{Env: "BINTRAIL_SQL_TAILS"},
	{Env: "BINTRAIL_SQL_WORKER_NICE"},
	{Env: "BINTRAIL_SQL_WORKER_MEMORY_LOG"},
	{Env: "BINTRAIL_SQL_FRESH_WAIT"},
	{Env: "BINTRAIL_SQL_TAIL_MAX_KEYS"},
	{Env: "BINTRAIL_SQL_TAIL_MAX_BYTES"},

	// MongoDB sources (bintrail-mongo, experimental).
	{Env: "BINTRAIL_MONGO_PORT_PASSWORD", Secret: true},
	{Env: "BINTRAIL_MONGO_URI", Secret: true},

	// PostgreSQL sources (bintrail-pg).
	{Env: "BINTRAIL_PG_REPL_DSN", Secret: true},
	{Env: "BINTRAIL_PG_QUERY_DSN", Secret: true},
	{Env: "BINTRAIL_PG_SLOT"},
	{Env: "BINTRAIL_PG_PUBLICATION"},
	{Env: "BINTRAIL_PG_START_LSN"},
	{Env: "BINTRAIL_PG_FLASHBACK_LISTEN"},
	{Env: "BINTRAIL_PG_FLASHBACK_TLS_CERT"},
	{Env: "BINTRAIL_PG_FLASHBACK_TLS_KEY"},
	{Env: "BINTRAIL_PG_SHIM_CONFIG"},
	{Env: "BINTRAIL_PG_BASELINE_DIR"},
	{Env: "BINTRAIL_PG_BASELINE_S3"},

	// Usage telemetry.
	{Env: "BINTRAIL_TELEMETRY"},
	{Env: "BINTRAIL_TELEMETRY_DIR"},
	{Env: "BINTRAIL_TELEMETRY_DEBUG"},

	// Set by DBTrail for another of its processes, never by an operator.
	// The compose file passes these three: the file's own version, where
	// its index volume is mounted read-only, and where the baseline
	// profile's wait-quiet step writes mydumper's session option file (#2733).
	{Env: "BINTRAIL_COMPOSE_VERSION", Kind: Internal},
	{Env: "BINTRAIL_INDEX_DATADIR_RO", Kind: Internal},
	{Env: "BINTRAIL_MYDUMPER_SESSION_FILE", Kind: Internal},
	// A process starting a SQL worker or a verify child marks it with these.
	{Env: "BINTRAIL_SQL_SANDBOX_WORKER", Kind: Internal},
	{Env: "BINTRAIL_VERIFY_CHILD_LOG_LEVEL", Kind: Internal},
	// `dbtrail export iceberg` starts bintrail with this, so it does not read
	// .bintrail.env of the folder the caller stood in (#3606).
	{Env: "BINTRAIL_NO_WORKDIR_ENV_FILE", Kind: Internal},
	// The Helm charts tell the console container its namespace and the
	// port's Service, for the client pod line the dbtrail commands print (#3556).
	{Env: "BINTRAIL_K8S_NAMESPACE", Kind: Internal},
	{Env: "BINTRAIL_K8S_PORT_HOST", Kind: Internal},

	// Read only to say they no longer do anything.
	{Env: "BINTRAIL_CONSOLE_SQL_PANEL", Kind: Retired},
	{Env: "BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE", Kind: Retired},

	// The test harness (internal/testutil, internal/oracle).
	{Env: "BINTRAIL_TEST_DSN", Kind: Test, Secret: true},
	{Env: "BINTRAIL_TEST_MARIADB_DSN", Kind: Test, Secret: true},
	{Env: "BINTRAIL_TEST_GTID_SOURCE_DSN", Kind: Test, Secret: true},
	{Env: "BINTRAIL_TEST_PG_DSN", Kind: Test, Secret: true},
	{Env: "BINTRAIL_REQUIRE_MYSQL", Kind: Test},
	{Env: "BINTRAIL_REQUIRE_MARIADB", Kind: Test},
	{Env: "BINTRAIL_REQUIRE_GTID_SOURCE", Kind: Test},
	{Env: "BINTRAIL_REQUIRE_POSTGRES", Kind: Test},
	{Env: "BINTRAIL_REQUIRE_PGEXT", Kind: Test},
	{Env: "BINTRAIL_ORACLE_SEED", Kind: Test},
	{Env: "BINTRAIL_ORACLE_STEPS", Kind: Test},
}
