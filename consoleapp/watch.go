package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/installid"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/rotation"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/streamdeps"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

var watchCmd = &cobra.Command{
	Use:   "watch",
	Short: "Watch one or more MySQL servers: stream + web interface + control plane in one daemon",
	Long: `Runs the combined capture-and-observe daemon (the standalone successor to
'bintrail up --console'): preflight checks, index initialization, the live
replication stream, AND the read-only web interface with its control plane,
all in one process sharing one SIGINT/SIGTERM lifecycle.

--source-dsn is optional: without it the daemon starts source-less (the
zero-config install) serving the web interface + control plane only, and sources
are added from the UI ("+ Add server" runs the preflight, provisions a
per-source index database, and starts streaming).

If --server-id is not provided, a deterministic ID is derived from
host:user:dbname of the source DSN, mapped into a high range to reduce
collision odds with existing replicas.

Examples:

  bintrail-console watch --index-dsn "$IDX"
  bintrail-console watch --source-dsn "$SRC" --index-dsn "$IDX"
  bintrail-console watch --source-dsn "$SRC" --index-dsn "$IDX" --schemas mydb`,
	RunE: runWatch,
}

var (
	upSourceDSN             string
	upSourceFlavor          string
	upIndexDSN              string
	upServerID              uint32
	upSchemas               string
	upTables                string
	upBatchSize             int
	upCheckpoint            int
	upSSLMode               string
	upSSLCA                 string
	upSSLCert               string
	upSSLKey                string
	upMetricsAddr           string
	upMetricsScrapeInterval int
	upPartitions            int
	upSkipDoctor            bool
	upFormat                string

	upConsoleListen         string
	upConsoleToken          string
	upMonitoringToken       string // BINTRAIL_CONSOLE_MONITORING_TOKEN(_FILE); no flag
	upMonTokenProblem       string // why a set monitoring token is off
	upMonTokenSource        string // where the monitoring token was read from
	upHistoryToken          string // BINTRAIL_CONSOLE_HISTORY_TOKEN(_FILE); no flag
	upHistTokenProblem      string // why a set history token is off
	upHistTokenSource       string // where the history token was read from
	upRegToken              string // BINTRAIL_CONSOLE_REGISTRATION_TOKEN(_FILE); no flag
	upRegTokenProblem       string // why a set registration token is off
	upRegTokenSource        string // where the registration token was read from
	upConsoleBaselineDir    string
	upConsoleBaselineS3     string
	upConsoleBaselineRetain string
	upBaselineRefreshEvery  string
	upBaselineCarryForward  bool
	upBaselineTableDeltas   bool
	upBaselineKeepDeleted   bool
	upBaselineRewriteJob    bool
	upBaselineRereadRefused bool
	upBaselineRereadStored  string
	upConsoleServersFile    string
	upConsoleAuthFile       string
	upConsoleMCPTokenFile   string
	upConsoleTLSCert        string
	upConsoleTLSKey         string
	upConsoleAllowedHost    []string
	upConsoleAllowSetup     bool
	// upConsoleFamily is the family this installation was made for
	// (console.FamilySettingEnv), read by resolveConsoleFamily.
	upConsoleFamily string
	// upConsoleFlashbackListen opts into the embedded MySQL-protocol time-travel
	// port (#996): _flashback/_snapshot/_diff for every monitored server, routed
	// by the connection username, with no separate `bintrail shim` container.
	// Empty (default) = off. Requires a console token (MySQL-protocol auth can't
	// use the bcrypt password store). Env BINTRAIL_CONSOLE_FLASHBACK_LISTEN.
	upConsoleFlashbackListen string
	// upSQLMaxInFlight caps how many SQL-on-the-copy statements run at once
	// (#2030): the SQL card and the embedded port together, each a worker
	// with its own threads and memory beside capture. Env
	// BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT; below 1 refuses to start.
	upSQLMaxInFlight = sqlsandbox.DefaultMaxInFlight
	// upSQLMemory is --sql-memory as given (#2210); upSQLMemoryLimit is what
	// resolveSQLMemory made of it for DuckDB, "" for the sandbox default.
	upSQLMemory, upSQLMemoryLimit string
	// upSQLPortMaxRows is --sql-port-max-rows: the most rows one statement
	// returns on the --flashback-listen port.
	upSQLPortMaxRows = console.DefaultSQLPortMaxRows
	// upRouterURL is --router-url: where a router serves its status
	// document, resolved by resolveRouterURL (#2318).
	upRouterURL string
	// upRouterURLError is why --router-url could not be used, if so.
	upRouterURLError string
	// upRouterToken is BINTRAIL_CONSOLE_ROUTER_TOKEN (or _FILE), sent to
	// every MySQL router's /status (#3637).
	upRouterToken string
	// upPGRouterURL is --pg-router-url, resolved the same way;
	// upPGRouterURLError is why it could not be used.
	upPGRouterURL, upPGRouterURLError string
	// upPGRouterToken is BINTRAIL_CONSOLE_PG_ROUTER_TOKEN (or _FILE), sent
	// to the PostgreSQL router's /status (#3585).
	upPGRouterToken string
	// upRouteMaxCopyAge turns read routing on the port on (#2038): MySQL
	// answers by default, the copy takes expensive SELECTs while its snapshot
	// is at most this old, and past that the ones over tables unchanged since
	// their snapshot (#2085). Zero (default) = copy-only port, as before.
	// Env BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE.
	upRouteMaxCopyAge time.Duration
	// upRouteCostThreshold / upRouteScanRows are the EXPLAIN thresholds read
	// routing decides on (readrouter.Policy). Env
	// BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD / BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS.
	upRouteCostThreshold float64
	upRouteScanRows      int64
	// upRouteReadOnly makes the routed port read-only (#2079): a statement
	// that is not a read is refused and never sent to the source. Only
	// meaningful with read routing on. Env BINTRAIL_CONSOLE_ROUTE_READ_ONLY.
	upRouteReadOnly   bool
	upArchiveStageDir string
	// upConsoleBaselineTrigger opts into in-process baseline creation from the
	// console (#613). Env-only (BINTRAIL_CONSOLE_BASELINE_TRIGGER=1) — off by
	// default because it needs mydumper in the image and reaches the source DB.
	upConsoleBaselineTrigger bool
	// upBaselineStageDir is the local staging base for S3-destined baselines
	// (BINTRAIL_CONSOLE_BASELINE_STAGING); default a temp subdir.
	upBaselineStageDir string
	// upConsoleBaselineLockMode selects how a console-triggered MySQL/MariaDB
	// baseline synchronizes mydumper's threads onto one instant (#800, #1377).
	// Defaults to baseline.DefaultLockMode (FTWRL, point-consistent): a
	// baseline is the seed state reconstruct merges deltas onto, so a snapshot
	// that can be torn is not a backup, and that must not be something an
	// operator has to opt IN to. Env-only
	// (BINTRAIL_CONSOLE_BASELINE_LOCK_MODE); has no effect unless
	// baseline-trigger is also on.
	upConsoleBaselineLockMode = baseline.DefaultLockMode
	// upConsoleBaselineLockModeSet says the variable set a valid mode: an
	// operator's choice, which every dump uses as is. Unset, the mode is
	// automatic (#1986): lock-all for an RDS/Aurora host, ftwrl elsewhere,
	// with one retry in lock-all when ftwrl is refused.
	upConsoleBaselineLockModeSet bool
	// upConsoleBaselineLockModeErr holds an invalid BINTRAIL_CONSOLE_BASELINE_LOCK_MODE
	// so the baseline supervisor can refuse with it. Startup is NOT failed:
	// see the parse site in resolveUpConsoleEnv.
	upConsoleBaselineLockModeErr error
	// upConsoleBaselineCompress asks the source to compress what a
	// MySQL/MariaDB dump reads (mydumper --compress-protocol). Off by default
	// (#3521): the compression runs on the source's processors, and on a
	// 4-vCPU source it filled all four and slowed the application by 27% for
	// the whole read, against 10% for a read six times shorter without it.
	// Env-only (BINTRAIL_CONSOLE_BASELINE_COMPRESS), for a slow link.
	upConsoleBaselineCompress bool
	// upConsoleVerifyTrigger opts into in-process bintrail verify runs from the
	// console (#677). Env-only (BINTRAIL_CONSOLE_VERIFY_TRIGGER=1) — off by
	// default for a bare `watch` invocation; unlike baseline-trigger it starts
	// no subprocess and reads no live source in its default (baseline-anchored)
	// mode, so the bundled compose stack defaults it ON (see docker-compose.yml).
	upConsoleVerifyTrigger bool
	// upVerifyInterval enables the scheduled verification loop (#1191): every
	// interval, each registry server is verified in-process — baseline-anchored
	// when a baseline location is configured, the index-only recover-inputs
	// check otherwise — and the outcome lands in the persisted history.
	// Empty = off; setting it implies the verify supervisor (no separate
	// BINTRAIL_CONSOLE_VERIFY_TRIGGER needed).
	upVerifyInterval string
	// upVerifyTables optionally narrows scheduled verification to a
	// comma-separated schema.table list.
	upVerifyTables string
	// upNotifyWebhook (#1192) enables the outbound notification channel: a
	// generic JSON POST to this URL on continuity gap_lost, verify problems,
	// and rotation making no progress — edge-triggered with recovery events.
	// Empty = off.
	upNotifyWebhook string

	upRotateRetain    string
	upRotateInterval  string
	upRotateAddFuture int
	// upRotateEarlyArchive: copy each closed hour to a server's archive
	// destination while it is still in the index (#3748).
	upRotateEarlyArchive bool

	// upRotationCfg holds the parsed built-in-rotation settings from runWatch's
	// validation, read at the phase-3 start sites (the cobra-accumulator
	// pattern; the parsing and the loop itself live in internal/rotation).
	upRotationCfg rotation.Settings

	// upBaselineRewriteJobAsked: the flag or BINTRAIL_BASELINE_REWRITE_JOB
	// was set, rather than the job being on by default (rewriteJobBootLine).
	upBaselineRewriteJobAsked bool
)

// watchEnvBindings maps watch's flags to their BINTRAIL_ environment
// variables — the subset of the core CLI's cli.EnvBindings (internal/cli/
// env.go) that exists on this command. Applied by bindWatchEnv with the
// same semantics: an env-set flag is marked Changed, which both satisfies
// MarkFlagRequired and keeps rotation.ParseSettings' explicit-retention
// detection working for env-configured daemons (the compose path).
var watchEnvBindings = []struct {
	Flag   string
	EnvVar string
}{
	{"index-dsn", "BINTRAIL_INDEX_DSN"},
	{"source-dsn", "BINTRAIL_SOURCE_DSN"},
	{"source-flavor", "BINTRAIL_SOURCE_FLAVOR"},
	{"schemas", "BINTRAIL_SCHEMAS"},
	{"tables", "BINTRAIL_TABLES"},
	{"server-id", "BINTRAIL_SERVER_ID"},
	{"batch-size", "BINTRAIL_BATCH_SIZE"},
	{"ssl-mode", "BINTRAIL_SSL_MODE"},
	{"ssl-ca", "BINTRAIL_SSL_CA"},
	{"ssl-cert", "BINTRAIL_SSL_CERT"},
	{"ssl-key", "BINTRAIL_SSL_KEY"},
	{"metrics-addr", "BINTRAIL_METRICS_ADDR"},
	{"metrics-scrape-interval", "BINTRAIL_METRICS_SCRAPE_INTERVAL"},
	{"rotate-retain", "BINTRAIL_ROTATE_RETAIN"},
	{"rotate-interval", "BINTRAIL_ROTATE_INTERVAL"},
	{"rotate-add-future", "BINTRAIL_ROTATE_ADD_FUTURE"},
	{"rotate-early-archive", "BINTRAIL_ROTATE_EARLY_ARCHIVE"},
}

// bindWatchEnv loads the env file (once) and applies BINTRAIL_* environment
// variables to watch's flags, mirroring the core CLI's bindCommandEnv. The
// console-specific BINTRAIL_CONSOLE_* vars are NOT bound here — they are read
// directly in resolveUpConsoleEnv, because --baseline-dir/--baseline-s3 also
// exist on core commands and the direct read keeps the precedence dance in
// one auditable place.
func bindWatchEnv(cmd *cobra.Command) {
	cli.LoadEnvFile()
	for _, b := range watchEnvBindings {
		v := os.Getenv(b.EnvVar)
		if v == "" {
			continue
		}
		if cmd.Flags().Lookup(b.Flag) == nil {
			continue
		}
		if err := cmd.Flags().Set(b.Flag, v); err != nil {
			fmt.Fprintf(os.Stderr, "warning: cannot set --%s from %s: %v\n", b.Flag, b.EnvVar, err)
		}
	}
}

func init() {
	watchCmd.Flags().StringVar(&upSourceDSN, "source-dsn", "", "DSN for the source MySQL server (omit to start source-less and add servers from the UI)")
	watchCmd.Flags().StringVar(&upSourceFlavor, "source-flavor", "", "Flavor of the --source-dsn server: mysql or mariadb. Empty (default) detects it from the server; a value the server contradicts refuses to start")
	watchCmd.Flags().StringVar(&upIndexDSN, "index-dsn", "", "DSN for the index MySQL database (required)")
	watchCmd.Flags().Uint32Var(&upServerID, "server-id", 0, "MySQL replica server ID (default: hash of source host:user:dbname)")
	watchCmd.Flags().StringVar(&upSchemas, "schemas", "", "Comma-separated schemas to index (default: all user schemas)")
	watchCmd.Flags().StringVar(&upTables, "tables", "", "Comma-separated tables to index (default: all)")
	watchCmd.Flags().IntVar(&upBatchSize, "batch-size", 1000, indexer.BatchSizeHelp())
	watchCmd.Flags().DurationVar(&indexer.WriteTimeout, "write-timeout", indexer.DefaultWriteTimeout, "Deadline for each index write (batch INSERT, checkpoint, digest lookup). A mid-statement network stall surfaces as an error within this window instead of freezing the daemon on kernel TCP retransmission (~13-16 min). Raise for very large batches over a slow link")
	watchCmd.Flags().DurationVar(&streamrun.ResumeCleanupWait, "cleanup-wait-timeout", streamrun.DefaultResumeCleanupWait, "How long, in total, a start waits for writes a previous run left executing on the index (its resume cleanup, a batch INSERT or a checkpoint write), before it reads the saved checkpoint and before its own cleanup; past it the start fails and names the connection. 0 starts without looking, which also turns off the protection against rows indexed twice or lost when such a write lands late")
	watchCmd.Flags().IntVar(&upCheckpoint, "checkpoint", 10, "Checkpoint interval in seconds")
	watchCmd.Flags().StringVar(&upSSLMode, "ssl-mode", "preferred", "TLS mode for the source AND index connections: disabled, preferred, required, verify-ca, verify-identity")
	watchCmd.Flags().StringVar(&upSSLCA, "ssl-ca", "", "Path to CA certificate file for source TLS verification (omit to use system CAs)")
	watchCmd.Flags().StringVar(&upSSLCert, "ssl-cert", "", "Path to client certificate file for mutual TLS to the source")
	watchCmd.Flags().StringVar(&upSSLKey, "ssl-key", "", "Path to client private key file for mutual TLS to the source")
	watchCmd.Flags().StringVar(&upMetricsAddr, "metrics-addr", "", "Address to expose Prometheus metrics (e.g. :9090); empty = disabled")
	watchCmd.Flags().IntVar(&upMetricsScrapeInterval, "metrics-scrape-interval", 60, "How often (seconds) to refresh the bintrail_index_* gauges from a status snapshot")
	watchCmd.Flags().IntVar(&upPartitions, "partitions", 48, "Hourly partitions to create on first init")
	watchCmd.Flags().BoolVar(&upSkipDoctor, "skip-doctor", false, "Skip the preflight checks (useful when you've already verified with `bintrail doctor`)")
	watchCmd.Flags().StringVar(&upFormat, "format", "text", "Output format: text or json")
	watchCmd.Flags().StringVar(&upConsoleListen, "console-listen", "127.0.0.1:8090", "Bind address for the web interface")
	watchCmd.Flags().StringVar(&upConsoleToken, "console-token", "", "Opt-in static token for API automation (never generated; humans use the password)")
	watchCmd.Flags().StringVar(&upConsoleBaselineDir, "baseline-dir", "", "Local directory of baseline Parquet snapshots; enables the web interface's point-in-time Reconstruct surface")
	watchCmd.Flags().StringVar(&upConsoleBaselineS3, "baseline-s3", "", "S3 prefix of baseline Parquet snapshots (s3://bucket/prefix/); enables Reconstruct")
	watchCmd.Flags().BoolVar(&upBaselineCarryForward, "baseline-carry-forward-unchanged", true,
		"When a refresh finds a table had no changes, publish its previous Parquet file instead of rewriting "+
			"it (hard link where possible). On by default since #1681: the rows are identical either way, and "+
			"reuse never publishes a table it should not — a destructive DDL or a stale schema snapshot refuses "+
			"the snapshot before it, a known capture gap makes the table ineligible so it is folded as usual, and a "+
			"failed _MANIFEST check fails the run. It links two snapshots to one file, so disk-usage and prune figures then "+
			"count space they will not reclaim while the newer snapshot references it. The web interface no "+
			"longer asks. --baseline-carry-forward-unchanged=false turns off THIS path; with "+
			"--baseline-table-deltas on (the default) a table that did not change is still published by linking "+
			"its previous file, so writing every table again needs both turned off.")
	watchCmd.Flags().BoolVar(&upBaselineTableDeltas, "baseline-table-deltas", true,
		"On by default (--baseline-table-deltas=false or BINTRAIL_BASELINE_TABLE_DELTAS=false turns it off). A refresh does not rewrite a table that changed: it keeps the previous Parquet file and writes that refresh's changed rows as one numbered "+
			"pair of small files beside it (<table>.000001.posdel, <table>.000001.upserts, then 000002, ...), linking the earlier pairs forward, and writes the table again in full when the chain's files together pass half of its size, the chain is a "+
			"day old, or the chain's start comes close to the oldest events the index keeps. The generated DuckDB views read the chain; every other reader uses the table file and the index, as before. A snapshot written this way "+
			"must not be read by a bintrail older than this one. Turning it off needs nothing else: the next refresh writes every table in full. A DuckDB view that follows the newest snapshot keeps working when a pair appears or goes away, except over a table whose schema it could not read, or when another table in the same schema is named after it plus a dot (orders and orders.old): the generated file names those, and they refuse once a pair appears, until the views are generated again.")
	watchCmd.Flags().BoolVar(&upBaselineKeepDeleted, keepDeletedFlag, false,
		"Off by default (BINTRAIL_BASELINE_KEEP_DELETED_ROWS=true turns it on too). For a MySQL or MariaDB server whose snapshots go to S3, each refresh also keeps every row its window deleted, as it was when it was deleted, "+
			"beside the snapshots (<snapshots>/_kept/<schema>/<table>/, one row per primary key) and in the bucket under the same names. SQL on the copy (the SQL page, MCP, the MySQL port) and the DuckDB views that bintrail views generates then have a table macro "+
			"<table>_since(moment): the table as it was at that moment plus everything since, with no delete applied. The tables themselves are published as always. A server with no S3 destination keeps nothing: "+
			"its local snapshots are removed by age, and the rows a purge deleted are wanted for longer than that. A row whose PRIMARY KEY was changed is not kept under its old key, and the deletes of a window that ends in a full read of the table are not kept.")
	watchCmd.Flags().BoolVar(&upBaselineRewriteJob, rewriteJobFlag, true,
		"On by default (=false, or BINTRAIL_BASELINE_REWRITE_JOB=false, turns it off). With table deltas on, a table whose changes grew to half of the "+
			"line at which a refresh writes it again in full is written again in the background instead, between refreshes, and the next "+
			"refresh takes that file as the table's base, so the refresh does not stop for the rewrite. It needs free disk beside the "+
			"snapshots of about twice the largest table, and does nothing with table deltas off.")
	watchCmd.Flags().StringVar(&upBaselineRereadStored, reconstruct.RereadStoredValuesOption, "",
		"Comma-separated tables (schema.table) that a scheduled snapshot update may read again from the source, each alone, when their copy "+
			"may hold a value of an added column as the index stores it (base64 text for TEXT and BLOB, a number for ENUM and SET), written by "+
			"an update of version 0.169.0 to 0.175.0. Empty by default: such a table is updated as usual and the update's report and the log name it "+
			"and say what to put here. Needs --baseline-reread-refused-tables on, which it is by default. Take the table out once it was read.")
	watchCmd.Flags().BoolVar(&upBaselineRereadRefused, "baseline-reread-refused-tables", true,
		"On by default (=false, or the environment variable set to false, turns it off). When a scheduled "+
			"snapshot update is refused for tables changed by a statement that leaves no row changes to apply (a TRUNCATE, a table dropped and "+
			"created again, a change of its columns), only those tables are read again from the source, and every table of the server is "+
			"brought to one point with the others updated from the recorded changes, instead of a full read of the whole server. A table "+
			"refused again before an update goes through, and a read that ends without a snapshot, take the full read as before, at most once a day; "+
			"a read that runs out of disk in the working folder takes none, since a full read needs that space too, and the slot says so. "+
			"Off, every such refusal takes the full read.")
	watchCmd.Flags().StringVar(&upBaselineRefreshEvery, "baseline-refresh-interval", "", "Periodically refresh each server's newest baseline snapshot from the index (Nm/Nh/Nd; default: off). Runs with the conservative DuckDB budget, folds at most 2 tables at a time, and never publishes over a known capture gap.")
	watchCmd.Flags().StringVar(&upConsoleBaselineRetain, snapshotRetainFlag, "", "The old way to bound local snapshots, still honored: prune those older than this (Nd/Nh) once a durable copy exists in S3 (never the only copy or the newest snapshot per table). Each server's own count, Keep by count"+console.OnPage(console.PageSnapshots)+", is the control now")
	watchCmd.Flags().StringVar(&upConsoleServersFile, "console-servers-file", "", "Path to the server registry YAML managed by the web interface (default ~/.config/bintrail/console-servers.yaml)")
	watchCmd.Flags().StringVar(&upConsoleAuthFile, "console-auth-file", "", "Path to the web interface auth file enabling password login (default ~/.config/bintrail/console-auth.yaml; created with `bintrail-console user set-password`)")
	watchCmd.Flags().StringVar(&upConsoleMCPTokenFile, "console-mcp-token-file", "", "Path to the managed MCP token file written by Settings → MCP Server (default ~/.config/bintrail/console-mcp-token.yaml). Point it at persistent storage when the daemon runs in a container.")
	watchCmd.Flags().StringVar(&upConsoleTLSCert, "console-tls-cert", "", "TLS certificate file (PEM); serve the web interface over HTTPS (requires --console-tls-key)")
	watchCmd.Flags().StringVar(&upConsoleTLSKey, "console-tls-key", "", "TLS private key file (PEM; requires --console-tls-cert)")
	watchCmd.Flags().StringSliceVar(&upConsoleAllowedHost, "console-allowed-hosts", nil, "Extra hostnames allowed in the Host header (for a TLS-terminating reverse proxy); IP literals and localhost are always allowed")
	watchCmd.Flags().BoolVar(&upConsoleAllowSetup, "console-allow-setup", false, "Allow browser first-run password setup on a non-loopback bind (assert the bind is access-controlled, e.g. published only on the host loopback)")
	watchCmd.Flags().IntVar(&upSQLMaxInFlight, "sql-max-in-flight", sqlsandbox.DefaultMaxInFlight, "How many SQL-on-the-copy statements run at once, on the SQL card of the web interface (the MySQL port is served by the router, which sizes its own); one more waits up to 30 s for a free slot, then is refused. Each runs as its own process with 2 threads and up to --sql-memory, on the host that captures, and every result is held in this process while it is sent, so raise it only with cores and memory to spare. Env BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT.")
	watchCmd.Flags().IntVar(&upSQLPortMaxRows, "sql-port-max-rows", console.DefaultSQLPortMaxRows, "No longer acts in this process: the MySQL port is served by the router (bintrail-console router), which takes its own --sql-port-max-rows, or BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS. Given on this command line, it only prints a warning at startup. The SQL page of the web interface shows 1,000 rows whatever this is.")
	watchCmd.Flags().StringVar(&upRouterURL, "router-url", "", "Address a router (bintrail-console router) serves its metrics on, e.g. http://127.0.0.1:9091. Given it, the web interface shows the router's numbers on its "+console.PageMySQLClients+" page: who answered each server's statements, the copy's age, the pool. Several routers: a comma-separated list, or dns+http://<name>:<port>, whose name is looked up at every read (a Kubernetes headless Service); their numbers are added up and each router is listed as ready, not ready or not answering. A router whose status is served beyond its own machine asks for a token: BINTRAIL_CONSOLE_ROUTER_TOKEN (or _FILE). This process asks the router; the router never asks this one. Empty = the page shows nothing about a router. Env BINTRAIL_CONSOLE_ROUTER_URL.")
	watchCmd.Flags().StringVar(&upPGRouterURL, "pg-router-url", "", "Address the PostgreSQL router (bintrail-console pg-router) serves its status on (its --status-addr), e.g. http://127.0.0.1:9092. Given it, a PostgreSQL server's "+console.PageSnapshots+" page says which mode, fresh or fast, that router answers it in. Several routers: a comma-separated list, or dns+http://<name>:<port>, looked up at every read. A router whose status is served beyond its own machine asks for a token: BINTRAIL_CONSOLE_PG_ROUTER_TOKEN (or _FILE). Empty = the page says it cannot be shown. Env BINTRAIL_CONSOLE_PG_ROUTER_URL.")
	watchCmd.Flags().StringVar(&upSQLMemory, "sql-memory", "", "Memory each SQL-on-the-copy statement may use (the SQL card; the MySQL port is served by the router, which takes its own --sql-memory), e.g. 4GB; default 2GB, at least 512MB. It runs on the host that captures, times --sql-max-in-flight at once. A table with more changes not yet merged than this memory can merge (384 MB at 2 GB, in proportion) is answered from an earlier copy, or refused with a pointer to your own DuckDB when none fits. Past its memory a statement spills to a temporary folder, up to four times it. Env BINTRAIL_CONSOLE_SQL_MEMORY. Unset, the web interface can set it (Settings, MySQL clients); set, it wins there.")
	watchCmd.Flags().StringVar(&upConsoleFlashbackListen, "flashback-listen", "", "No longer opens a port in this process: the MySQL port is served by the router (bintrail-console router, port 3309 unless set) and is turned on and off in the web interface (Settings, MySQL clients, Connect a SQL client). Given, it has one effect, once: a port that has no saved setting yet is saved as on, so an installation that opened it with this setting keeps it. Remove it. Env BINTRAIL_CONSOLE_FLASHBACK_LISTEN.")
	watchCmd.Flags().DurationVar(&upRouteMaxCopyAge, "route-max-copy-age", 0, "No longer turns Engine Routing on: Engine Routing is a switch in the web interface (Settings, MySQL clients, Connect a SQL client), off until turned on there, and it sets no maximum copy age any more (a server can have a lag limit of its own: max_behind_source_seconds). Given, it only prints a warning at startup. Remove it. Env BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE.")
	watchCmd.Flags().BoolVar(&upRouteReadOnly, "route-read-only", false, "No longer acts in this process: the router (bintrail-console router) refuses every statement that is not a read unless it is started with --route-read-only=false or BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0. Given on this command line, it only prints a warning at startup.")
	watchCmd.Flags().Float64Var(&upRouteCostThreshold, "route-cost-threshold", readrouter.DefaultPolicy().CostThreshold, "No longer acts in this process: the router (bintrail-console router) takes its own --route-cost-threshold, or BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD. Given on this command line, it only prints a warning at startup.")
	watchCmd.Flags().Int64Var(&upRouteScanRows, "route-scan-rows", readrouter.DefaultPolicy().ScanRows, "No longer acts in this process: the router (bintrail-console router) takes its own --route-scan-rows, or BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS. Given on this command line, it only prints a warning at startup.")
	watchCmd.Flags().StringVar(&upArchiveStageDir, "archive-staging-dir", "", "Local staging directory for S3 archive uploads (default: OS temp dir). Rotated Parquet is written here, uploaded to a source's configured Archive S3 bucket, then pruned.")
	watchCmd.Flags().StringVar(&upRotateRetain, "rotate-retain", indexer.DefaultRotateRetain, "Built-in rotation: drop index partitions older than this (Nd/Nh; \"off\" disables)")
	watchCmd.Flags().StringVar(&upRotateInterval, "rotate-interval", "1h", "Built-in rotation: how often to run a rotation cycle")
	watchCmd.Flags().StringVar(&upVerifyInterval, "verify-interval", "", "Scheduled verification: how often to verify every registry server (e.g. 24h, 7d); empty disables")
	watchCmd.Flags().StringVar(&upVerifyTables, "verify-tables", "", "Scheduled verification: comma-separated schema.table filter (default: all tables)")
	watchCmd.Flags().StringVar(&upNotifyWebhook, "notify-webhook", "", "Webhook URL for JSON notifications on stopped capture, lost capture continuity, verify problems, unhealthy rotation, and snapshots too old to restore from; empty disables")
	watchCmd.Flags().IntVar(&upRotateAddFuture, "rotate-add-future", 3, "Built-in rotation: keep at least N future hourly partitions ready")
	watchCmd.Flags().BoolVar(&upRotateEarlyArchive, "rotate-early-archive", true, "Built-in rotation, for a server with an archive destination in S3: copy each hour there soon after it closes, so that losing the index does not lose the hours still inside the retention. The hours stay in the index; restore-index reads the copies. --rotate-early-archive=false turns it off.")
	// --source-dsn is deliberately NOT required: the daemon may start
	// source-less (zero-config install) and sources are added from the UI.
	// --index-dsn is required, but checked in runWatch rather than with
	// MarkFlagRequired: cobra's refusal names only the flag, and most installs
	// set it through BINTRAIL_INDEX_DSN.
	bindWatchEnv(watchCmd)
	rootCmd.AddCommand(watchCmd)
}

func runWatch(cmd *cobra.Command, args []string) (retErr error) {
	watchReached.Store(true)
	// The index DSN first: everything after it needs the index, and a
	// malformed one must not wait out the reachability retries below.
	if err := checkIndexDSN(upIndexDSN); err != nil {
		return err
	}
	// bindWatchEnv already loaded the env file in init(), so the variable is
	// visible here whichever way it was set. Here rather than in init() so the
	// binary warns once, for the command actually being run.
	warnSQLPanelRetired()
	// The refusals up to the index wait are all settings the operator typed,
	// which no restart fixes: configRefusal gets them the startup page. Each
	// names the values its message repeats, so the page hides one that is not
	// plainly a setting.
	if !cliutil.IsValidOutputFormat(upFormat) {
		return configRefusal(fmt.Errorf("invalid --format %q; must be text or json", upFormat), upFormat)
	}
	// Validate the built-in rotation settings up front so a typo fails fast,
	// before any phase runs. The loop itself starts with phase 3. The Changed
	// check covers flag and env alike (bindWatchEnv marks env-set flags
	// Changed); an explicitly-chosen retention disables the upgrade guard.
	if _, err := metadata.NormalizeDeclaredFlavor(upSourceFlavor); err != nil {
		return configRefusal(fmt.Errorf("--source-flavor: %w", err), upSourceFlavor)
	}
	var err error
	upRotationCfg, err = rotation.ParseSettings(upRotateRetain, upRotateInterval, upRotateAddFuture,
		cmd.Flags().Changed("rotate-retain"))
	if err != nil {
		return configRefusal(err, upRotateRetain, upRotateInterval)
	}

	if err := resolveSQLMemory(cmd); err != nil {
		return configRefusal(err, upSQLMemory, os.Getenv("BINTRAIL_CONSOLE_SQL_MEMORY"))
	}
	if err := resolveSQLMaxInFlight(cmd); err != nil {
		return configRefusal(err, strconv.Itoa(upSQLMaxInFlight), os.Getenv("BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT"))
	}
	resolveRouterURL(cmd, os.Stderr)
	resolvePGRouterURL(cmd, os.Stderr)
	// The port's flags, checked here, before the first connection: a
	// read-only flag that cannot apply, or an environment value that does
	// not parse, must not wait for the index to answer.
	if err := resolveRouteFlags(cmd); err != nil {
		return err
	}

	// A history store of two servers (#3888): kept from here on, before the
	// first connection through the one address, which answers only once
	// one of the two is the writable server.
	pair, err := startIndexPair(cmd, upIndexDSN)
	if err != nil {
		return err
	}
	defer func() {
		if err := pair.stop(); err != nil && (retErr == nil || errors.Is(retErr, context.Canceled)) {
			retErr = err
		}
	}()

	// Containerized installs start the daemon and the index MySQL together,
	// and the official mysql image briefly accepts-then-drops connections
	// during its first initialization — a single connect attempt turns first
	// boot into a restart loop (regenerating the console token each time).
	// Wait for the index instead of dying.
	if err := waitForIndexMySQL(cmd.Context(), upIndexDSN, 90*time.Second); err != nil {
		return fmt.Errorf("the history store did not become reachable: %w", err)
	}

	// Taking turns with another DBTrail (#3888): nothing below runs, and
	// nothing is written to the history store or to this folder by the
	// daemon, until this process has the turn.
	turnLost, releaseTurn, err := takeWatchTurn(cmd.Context(), cmd, upIndexDSN)
	if errors.Is(err, errStoppedWaitingForTurn) {
		return nil
	}
	if err != nil {
		return err
	}
	defer releaseTurn()
	// From here this process holds what was made on the writable history
	// server of this moment: if another one takes its place, it stops.
	pair.arm()
	if turnLost != nil {
		ctx, stop := context.WithCancelCause(cmd.Context())
		defer stop(nil)
		cmd.SetContext(ctx)
		go func() {
			select {
			case <-turnLost:
				slog.Error("standby: this DBTrail lost the turn (its session on the history store ended); it stops, and waits for the turn when it is started again")
				stop(errWatchTurnLost)
				// The orderly stop waits for what the daemon had in hand, and
				// with the history store out of reach that can be a write that
				// never returns (measured: still waiting 3 minutes later). The
				// other DBTrail has the turn by now; this one must not stay
				// half alive, holding its address and its folder.
				time.AfterFunc(watchTurnLostGrace, func() {
					slog.Error("standby: this DBTrail lost the turn and did not finish stopping in time; exiting now", "waited", watchTurnLostGrace.String())
					watchTurnLostExit(1)
				})
			case <-ctx.Done():
			}
		}()
		defer func() {
			if chanClosed(turnLost) && retErr == nil {
				retErr = errWatchTurnLost
			}
		}()
	}

	// ── Phase 1: Preflight ──────────────────────────────────────────────────
	if upSourceDSN == "" {
		fmt.Fprintln(os.Stderr, "=== Phase 1/3: Preflight checks ===")
		fmt.Fprintln(os.Stderr, "No source configured yet; the preflight runs when you add a server from the web interface.")
		fmt.Fprintln(os.Stderr)
	} else if !upSkipDoctor {
		fmt.Fprintln(os.Stderr, "=== Phase 1/3: Preflight checks ===")
		// The capacity projection uses the daemon's actual rotation window (0
		// when built-in rotation is disabled → it reports unbounded growth).
		// Its FAIL is ADVISORY here: blocking the stream over a disk forecast
		// would manufacture the very forensic gap it warns about (an
		// unattended reboot would crash-loop instead of capturing while
		// there is still room). Standalone `bintrail doctor` keeps full FAIL
		// semantics for CI.
		preflight := watchPreflight(cmd.Context())
		if err := preflight.Write(os.Stderr, "text"); err != nil {
			return fmt.Errorf("write preflight report: %w", err)
		}
		fatal, warnCapacity := upPreflightOutcome(preflight)
		if fatal != nil {
			return doctor.BootRefusal(fatal)
		}
		if warnCapacity {
			fmt.Fprintln(os.Stderr, "WARNING: the index disk capacity check FAILED: starting anyway (capturing beats not capturing), but act on its remediation before the volume fills.")
		}
		fmt.Fprintln(os.Stderr)
	}

	// ── Phase 2: Init ───────────────────────────────────────────────────────
	fmt.Fprintln(os.Stderr, "=== Phase 2/3: Initializing index database ===")
	if err := watchInit(cmd.Context()); err != nil {
		return fmt.Errorf("init failed: %w", err)
	}
	fmt.Fprintln(os.Stderr)

	// ── Phase 3: Stream + console (or console-only daemon when no source) ───
	if upSourceDSN == "" {
		fmt.Fprintln(os.Stderr, "=== Phase 3/3: Web interface + control plane ===")
		return runUpConsoleOnly(cmd)
	}
	fmt.Fprintln(os.Stderr, "=== Phase 3/3: Streaming ===")
	return runUpStreamWithConsole(cmd, args)
}

// watchPreflight runs the boot preflight. The capacity window is the one the
// loop will drop THIS index on (#2328): a retention saved in the web interface
// or given at startup applies to every index; with neither, an existing index
// keeps the window it records, and may be held back by the upgrade guard.
func watchPreflight(ctx context.Context) *doctor.Report {
	w := rotation.ResolveWindowDSN(ctx, upIndexDSN, preflightRotationSettings())
	return doctor.Build(ctx, upSourceDSN, upIndexDSN, upSchemas, w.Retain,
		doctor.WithSourceSSL(bootSourceSSL()), doctor.WithRotationWindow(w.Note, w.Guard.Blocked, w.Guard.Oldest))
}

// preflightRotationSettings is what the rotation loop will read on its first
// cycle, known before the daemon loads its registry: the policy saved in the
// web interface when there is a valid one, else the --rotate-* flags. The
// file is read the way a process that does not own it reads it
// (LoadRegistryFollower: nothing is written, the baseline migration is
// skipped), because the daemon's own load comes later and must stay the first
// writer. A file that cannot be read answers the flags, as the preflight did
// before it looked.
func preflightRotationSettings() rotation.Settings {
	path := upConsoleServersFile
	if path == "" {
		path = console.DefaultRegistryPath()
	}
	reg, err := console.LoadRegistryFollower(path)
	if err != nil {
		slog.Debug("preflight: could not read the web interface's saved settings; using the --rotate-* flags", "error", err)
		return upRotationCfg
	}
	return rotationSettingsProvider(reg)()
}

// checksRotationSettings is what the Checks report grades an index over: the
// loop's own live settings, as long as a loop is running. StartLoop decides
// that ONCE, from the settings in force when the daemon starts; a daemon
// started with rotation off runs none, and a retention saved afterwards
// drops nothing until a restart. Reporting it as a window in force would show
// a bounded projection over an index that only grows.
func checksRotationSettings(reg *console.Registry) func() rotation.Settings {
	provider := rotationSettingsProvider(reg)
	loopRuns := rotationLoopRuns(reg)
	return func() rotation.Settings {
		if !loopRuns {
			return rotation.Settings{}
		}
		return provider()
	}
}

// rotationLoopRuns says whether this daemon runs a rotation loop, the way
// rotation.StartLoop decides it: ONCE, from the settings in force at start —
// the policy saved in the web interface when there is a valid one, else the
// --rotate-* flags. So a daemon started with --rotate-retain off DOES rotate
// when a retention was already saved (what the web interface promises: "take
// effect only after DBTrail restarts"), and every surface that says whether
// rotation is on must read this, not the flag alone: the web interface used
// to say "rotation is turned off" over a loop that was dropping partitions
// (#2334). Called at startup, like StartLoop; a retention saved later does
// not start a loop.
func rotationLoopRuns(reg *console.Registry) bool {
	if reg == nil {
		return upRotationCfg.Enabled
	}
	return rotationSettingsProvider(reg)().Enabled
}

// upPreflightOutcome maps the preflight report to the daemon's boot decision:
// fatal is non-nil for any non-advisory failure (boot refused); warnCapacity
// is true when the capacity projection was the ONLY failure — boot proceeds,
// but the operator must hear about it (the caller prints the WARNING).
// Duplicated from cmd/bintrail/up.go (6 lines, the PR-C replication
// precedent): the advisory semantics are up-policy shared by both daemons.
//
// A missing primary key or a table not on InnoDB is fatal here as in core
// `up`: it FAILS only while the index's first snapshot is pending AND no table
// in scope is left to capture (#3369), and then the main stream's own snapshot
// refuses a moment later, which ends this daemon too (only a write-deadline
// error restarts it). Refusing at the preflight says why, with the fix. With
// any table left, it is a warning: the first snapshot leaves the others out
// and capture starts.
func upPreflightOutcome(r *doctor.Report) (fatal error, warnCapacity bool) {
	if err := r.ErrExcluding(doctor.CapacityCheckName); err != nil {
		return err, false
	}
	return nil, r.Err() != nil
}

// watchInit provisions the boot index database directly via the indexer's
// provisioning API (the same triple the control-plane supervisor runs for
// per-source databases): CREATE DATABASE, the index table set, and the
// schema migration for a pre-existing legacy index. Idempotent — re-running
// `watch` skips work that's already done.
func watchInit(ctx context.Context) error {
	cfg, err := mysql.ParseDSN(upIndexDSN)
	if err != nil {
		return fmt.Errorf("invalid --index-dsn: %w", err)
	}
	if cfg.DBName == "" {
		return fmt.Errorf("--index-dsn must include a database name (e.g. user:pass@tcp(host:3306)/binlog_index)")
	}
	if err := indexer.EnsureDatabase(cfg, cfg.DBName, func(s string) { fmt.Fprintln(os.Stderr, s) }); err != nil {
		return err
	}
	db, err := config.Connect(upIndexDSN)
	if err != nil {
		return fmt.Errorf("connect index database: %w", err)
	}
	defer db.Close()
	if err := indexer.CreateIndexTables(ctx, db, upPartitions, false, func(name string) {
		fmt.Fprintf(os.Stderr, "  ✓ %s\n", name)
	}); err != nil {
		return err
	}
	return indexer.EnsureSchema(db)
}

// waitForIndexMySQL retries a server-level connection (database name
// stripped — init may not have created it yet) until the index MySQL accepts
// connections or the timeout elapses. Progress is logged so a compose
// first-boot reads as "waiting for MySQL", not as a crash loop.
func waitForIndexMySQL(ctx context.Context, dsn string, timeout time.Duration) error {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return fmt.Errorf("invalid --index-dsn: %w", err)
	}
	cfg.DBName = ""
	serverDSN := cfg.FormatDSN()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for attempt := 0; ; attempt++ {
		db, err := config.Connect(serverDSN)
		if err == nil {
			db.Close()
			return nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return lastErr
		}
		if attempt%5 == 0 {
			fmt.Fprintf(os.Stderr, "Waiting for the history store at %s…\n", cfg.Addr)
		}
		select {
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// runUpConsoleOnly is the zero-config daemon: no initial source, just the
// index, the console, and the control-plane supervisor. Every source is added
// (and resumed at boot, via Reconcile) from the UI. Mirrors
// runUpStreamWithConsole minus the main stream.
func runUpConsoleOnly(cmd *cobra.Command) error {
	if err := resolveUpConsoleEnv(cmd); err != nil {
		return err
	}

	db, err := config.Connect(upIndexDSN)
	if err != nil {
		return fmt.Errorf("console: connect index database: %w", err)
	}
	defer db.Close()
	if err := indexer.EnsureSchema(db); err != nil {
		return fmt.Errorf("console: schema migration: %w", err)
	}

	serversPath := upConsoleServersFile
	if serversPath == "" {
		serversPath = console.DefaultRegistryPath()
	}
	registry, err := loadConsoleRegistry(serversPath, upIndexDSN != "" && upBaselineRefreshEvery != "", true, upConsoleBaselineDir, upConsoleBaselineS3)
	if err != nil {
		return fmt.Errorf("console: %w", err)
	}

	cfg, err := upConsoleConfig(db, upIndexDSN, upConsoleOpts(), registry)
	if err != nil {
		return err
	}
	cfg.Registry = registry
	// Source-less daemon: nothing ever streams into the boot index (each
	// "+ Add server" source gets its own per-source database), so hide it
	// from the UI entirely — a fresh install must list no servers. The
	// console serves header-less requests from it underneath until the
	// first server is added.
	cfg.HideBoot = true

	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Usage telemetry for a months-lived process: Init's drain runs once, so
	// without this loop a daemon's beacons would spool and age out undelivered.
	go tel.Client().RunDaemon(ctx, cmd.Name())

	supervisor := newMonitorSupervisor(ctx, upIndexDSN, registry, checksRotationSettings(registry))
	cfg.MonitorCtrl = supervisor
	// Refreshing a source's schema snapshot needs no opt-in of its own (#1296):
	// unlike the baseline trigger it starts no dump and copies no row data — it
	// re-reads information_schema and restarts that server's stream onto the
	// result. It is wired wherever the control plane is, because the remedy for
	// a degraded capture has to be reachable from the console that reports it.
	cfg.SchemaSnapshotCtrl = newSchemaSnapshotSupervisor(ctx, reloadStreamSchema(supervisor, registry))
	// One supervisor, TWO independently opt-in features: the manual dump-based
	// baseline trigger (#613, needs mydumper and BINTRAIL_CONSOLE_BASELINE_TRIGGER=1)
	// and the periodic refresh (#1171, needs neither — it exists precisely so a
	// fresher baseline does not require a dump). Build it when EITHER is asked
	// for, but wire the two Config fields separately: assigning cfg.BaselineCtrl
	// un-gates the Create-baseline button, so deriving one from the other would
	// either refuse to start a refresh-only daemon or silently switch on a
	// feature the operator did not enable.
	// The sweep runs regardless of the supervisor decision below: with both
	// baseline features off, no supervisor would ever remove a previous
	// process's staged dump.
	sweepWorkingFoldersAtBoot(registry, time.Now())
	warnPGPortNotServedAtBoot(registry, nil)
	go runUnusedDefaultSweep(ctx, registry, 0)
	var baselineSup *baselineSupervisor
	if upConsoleBaselineTrigger || upBaselineRefreshEvery != "" {
		baselineSup = newBaselineSupervisorFromConfig(ctx, baselineStagingDirFor(registry), registry)
		resendSnapshotFn = baselineSup.resendLacking
		s3PruneBusyFn = baselineSup.readsS3Now
		// The retention the #1689 gate bounds a skipped cycle against. Wired
		// here rather than taken as a constructor argument because it is the
		// same provider rotation reads, and because a supervisor without one
		// still works: no policy cap, the observed partitions as the only
		// bound.
		// Before StartLoop below, which followRotation depends on: nothing
		// can save a policy in between, the console is not serving yet.
		baselineSup.followRotation(rotationSettingsProvider(registry))
	}
	if upConsoleBaselineTrigger {
		cfg.BaselineCtrl = baselineSup
	}
	if upBaselineRefreshEvery != "" {
		cfg.BaselineRefresh = baselineSup
	}
	wireBaselineExtras(&cfg, baselineSup, serversPath)
	// The per-server backup schedule (#1442) needs only the supervisor: the
	// chooser checks the creation opt-in per slot whenever a full backup is
	// the producer it picks.
	// The helper returns a true nil interface for a nil supervisor; assigning
	// a nil *backupScheduler here directly would advertise a loop that does
	// not exist.
	var backupSched *backupScheduler
	cfg.BackupSchedules, backupSched = newBackupScheduleReporter(baselineSup, registry, upConsoleBaselineTrigger, upBaselineCarryForward)
	// The Snapshots page grades "aging" on the line the updates of each server
	// draw (#3083): the updates this daemon actually runs for it.
	cfg.RefreshLine = newRefreshLineSource(baselineSup, backupSched, registry, upIndexDSN, upConsoleBaselineDir, refreshEveryOrZero(upBaselineRefreshEvery))
	notifier, err := newWatchNotifierFromFlags(ctx)
	if err != nil {
		return err
	}
	if err := wireVerify(ctx, &cfg, registry, serversPath, notifier); err != nil {
		return err
	}
	// The continuity watch serves two channels: webhook events (notifier) and
	// the Prometheus gauge (#1203). Either one being enabled starts it; with
	// neither, nothing runs.
	if notifier != nil || upMetricsAddr != "" {
		startContinuityWatch(ctx, notifier, registry, upIndexDSN)
	}
	// Baseline staleness (#1193) is webhook-only: status/console carry the
	// full verdict; the channel gets the broken transition.
	if notifier != nil {
		startStalenessWatch(ctx, notifier, registry, upIndexDSN, upConsoleBaselineDir, upConsoleBaselineS3)
	}
	// Stopped capture (#2635) is webhook-only too: the console shows each
	// source's state, the channel gets the outage that outlasts the window.
	startCaptureWatch(ctx, notifier, registry, supervisor)

	// Built-in rotation covers the boot index plus every per-source database
	// the control plane provisions — the unattended quickstart's real data
	// lives in the latter. Settings are a live provider so the console can
	// retune retain/interval/add-future without a restart.
	rotation.StartLoop(ctx, rotationSettingsProvider(registry), func() []rotation.RotateTarget {
		// No source streams into the boot index here (#1715).
		return rotateTargets(upIndexDSN, bootIdle, supervisor, registry, archiveStagingDir())
	}, rotationCycleHooks(notifier)...)

	// Reclaim local baseline snapshots that already have a durable S3 copy (#616):
	// the global --baseline-dir plus every registry server's per-server dir.
	if err := startBaselinePruneLoop(ctx, registry, upConsoleBaselineDir, upConsoleBaselineS3, upConsoleBaselineRetain, upRotationCfg.Interval); err != nil {
		return err
	}

	// Keep a local mirror of the newest snapshots this process only reads
	// from S3 (the command-line server with no --baseline-dir, a registry
	// entry left with no folder), so SQL on the copy can read them (#2302).
	startCopyMirrorLoop(ctx, registry, upConsoleBaselineDir, upConsoleBaselineS3)

	// Serve the saved files and the snapshots to routers on other machines,
	// when asked to (#3888).
	startFollowExport(ctx, registry)

	// Keep each server's newest snapshot moving forward from the index alone
	// (#1171). Opt-in, and refused at startup when nothing can be refreshed.
	if err := startBaselineRefreshLoop(ctx, registry, baselineSup, upIndexDSN, upConsoleBaselineDir, upBaselineRefreshEvery, upBaselineCarryForward); err != nil {
		return err
	}
	// Per-server backup schedules from the Snapshots page (#1442). No flag:
	// the registry decides what runs, the loop only looks at the clock.
	startBackupScheduleLoop(ctx, backupSched)

	// Wire the live telemetry client so the console's opt-out toggle stops this
	// running daemon's beacons immediately, not just on the next start.
	cfg.Telemetry = tel.Client()
	cfg.TelemetryFrom = cli.PreciseOrigin("BINTRAIL_TELEMETRY")
	srv, err := console.New(cfg)
	if err != nil {
		return err
	}
	// One line a minute of what capture did (statuslog.go).
	supervisor.startCaptureStatusLog(ctx, srv.ServerName)
	wireSQLChainLine(baselineSup, srv)
	ln, err := srv.Listen()
	if err != nil {
		return fmt.Errorf("console: cannot bind %s: %w", upConsoleListen, err)
	}
	watchListening.Store(true)

	// One daemon-level /metrics endpoint for ALL supervised streams — the
	// Prometheus registry is process-global and every stream metric carries
	// a "source" label (the entry ID), so per-stream servers are unnecessary
	// (and would fight over the bind). Synchronous bind: fails fast, like
	// the console bind.
	if upMetricsAddr != "" {
		stopMetrics, err := streamrun.StartMetricsServer(upMetricsAddr)
		if err != nil {
			return err
		}
		defer stopMetrics()
	}

	startSQLPortSettings(srv)
	printConsoleBanner(srv, "The DBTrail web interface is running: open it and add the servers to watch:")
	go supervisor.Reconcile(registry)

	serveErr := srv.Serve(ctx, ln)
	stop()
	supervisor.Shutdown() // final checkpoints for every monitored stream
	return serveErr
}

// resolveRouteFlags applies the environment to the two startup settings
// that used to act on the MySQL-protocol port in this process. It opens
// nothing and starts nothing.
func resolveRouteFlags(cmd *cobra.Command) error {
	// The MySQL port is served by the router (#2341), which reads the
	// --route-* settings from its own flags and the same environment. Here
	// only the two that used to turn something on are read, to say what
	// became of them (sqlPortStartupLines); a value that does not parse is
	// the router's to refuse, not a reason to stop capture.
	if !cmd.Flags().Changed("flashback-listen") {
		if v := os.Getenv("BINTRAIL_CONSOLE_FLASHBACK_LISTEN"); v != "" {
			upConsoleFlashbackListen = v
		}
	}
	if !cmd.Flags().Changed("route-max-copy-age") {
		// A value that does not parse was asked for too, and is said too:
		// before, it stopped the start.
		if v := strings.TrimSpace(os.Getenv("BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE")); v != "" {
			if d, err := time.ParseDuration(v); err == nil {
				upRouteMaxCopyAge = d
			} else {
				upRouteMaxCopyAge = time.Nanosecond
			}
		}
	}
	routeFlagsGiven = nil
	for _, name := range []string{"route-read-only", "route-cost-threshold", "route-scan-rows", "sql-port-max-rows"} {
		if f := cmd.Flags().Lookup(name); f != nil && f.Changed {
			routeFlagsGiven = append(routeFlagsGiven, "--"+name)
		}
	}
	return nil
}

// savedPortControl is the MySQL port's controller in the capture process
// since the port is served by the router (#2341): it opens nothing. The web
// interface's routes save the switch and the password, which the router
// follows; this only remembers the address they were saved with, which is
// what those routes report back.
type savedPortControl struct {
	mu   sync.Mutex
	addr string
}

func (c *savedPortControl) Apply(listen string) error {
	c.mu.Lock()
	c.addr = listen
	c.mu.Unlock()
	return nil
}

func (c *savedPortControl) Listening() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.addr
}

// startSQLPortSettings hands the web interface the MySQL port's saved
// setting to manage, and says what became of the startup settings that used
// to open the port in this process. It binds nothing and cannot fail: the
// router serves the port.
func startSQLPortSettings(srv *console.Server) {
	srv.ManageFlashback(&savedPortControl{})
	migrated := ""
	if upConsoleFlashbackListen != "" {
		// The port used to be opened here by this setting, always on. It
		// is saved as on, so that an installation that had it keeps it.
		// Once: a setting that exists is the web interface's, on or off.
		migrated = sqlPortMigratedWords(srv.EnsureFlashbackOn())
	}
	fmt.Fprint(os.Stderr, sqlPortStartupLines(upConsoleFlashbackListen, migrated, upRouteMaxCopyAge, srv.Token() != "", routeFlagsGiven))
	mysqlServers, pgServers := srv.SQLPortFamilies()
	fmt.Fprint(os.Stderr, sqlPortServedElsewhereLine(srv.FlashbackSwitchOn(), mysqlServers, pgServers, os.Getenv("BINTRAIL_COMPOSE_VERSION")))
}

// sqlPortServedElsewhereLine says, when the port for SQL clients is turned
// on, who answers it, since it is not this process. mysql and pg are the
// families of the servers this console reads (console.SQLPortFamilies): a
// PostgreSQL-only installation is told about the PostgreSQL router alone and
// never reads "MySQL" (#3611). Under a docker-compose.yml from before the
// router served the MySQL port (composeVersion, the number the file passes,
// below 4) nobody answers that one, and that is a warning with the way out:
// an image updated under an old file is the one upgrade that takes the port
// away. A file that passes no number says nothing about its age, so it gets
// the plain line. Empty while the port is off.
func sqlPortServedElsewhereLine(on, mysql, pg bool, composeVersion string) string {
	if !on {
		return ""
	}
	const pgLine = "The PostgreSQL router answers it for PostgreSQL clients (bintrail-console pg-router, port 5433 unless set), not this process: if nothing answers there, the PostgreSQL router is not running.\n"
	if pg && !mysql {
		return "The port for SQL clients is turned on. " + pgLine
	}
	var out string
	if notice := sqlPortOldComposeNotice(composeVersion); notice != "" {
		out = "WARNING: the MySQL port is turned on and " + notice + "\n"
	} else {
		out = "The MySQL port is turned on. The router answers it (bintrail-console router, port 3309 unless set), not this process: if nothing answers there, the router is not running.\n"
	}
	if pg {
		out += pgLine
	}
	return out
}

// sqlPortOldComposeNotice is what to say, at startup and in the web
// interface, while the port is on under a docker-compose.yml from before the
// router served it (composeVersion below 4): nobody answers. Empty for any
// other file, and for one that passes no number.
func sqlPortOldComposeNotice(composeVersion string) string {
	v, err := strconv.Atoi(strings.TrimSpace(composeVersion))
	if err != nil || v >= 4 {
		return ""
	}
	return fmt.Sprintf("NOTHING ANSWERS ON IT (port 3309). This version serves it from the router service, which the docker-compose.yml running this stack (version %d) does not start on that port. MySQL clients that connected to 3309 are refused until the file is replaced: %s", v, composeDownload())
}

// sqlPortMigratedWords says what became of the port of an installation that
// opened it with --flashback-listen (EnsureFlashbackOn's answer), as the end
// of the sentence "The port ...".
func sqlPortMigratedWords(created, on bool, err error) string {
	switch {
	case err != nil:
		return "could not be saved as on (" + err.Error() + "): once that is fixed, turn it on in the web interface"
	case created:
		return "was saved as on, with a new password you can replace in the web interface"
	case on:
		return "is saved as on, and the password created for it in the web interface is accepted (New password there replaces it)"
	default:
		return "is saved as OFF in the web interface, and stays off: turn it on there"
	}
}

// sqlPortStartupLines says, at startup, what a setting that used to act in
// this process does now. Empty when none was given.
func sqlPortStartupLines(flashbackListen, migrated string, maxCopyAge time.Duration, token bool, routeFlags []string) string {
	var b strings.Builder
	if flashbackListen != "" {
		fmt.Fprintf(&b, "WARNING: --flashback-listen (BINTRAIL_CONSOLE_FLASHBACK_LISTEN=%s) no longer opens a port in this process. The MySQL port is served by the router (bintrail-console router), on the address the router is started with (127.0.0.1:3309, this machine only, unless BINTRAIL_ROUTER_LISTEN or its --listen says otherwise): the address given here (%s) is not used. The port %s (Settings, MySQL clients, Connect a SQL client).", flashbackListen, flashbackListen, migrated)
		if token {
			b.WriteString(" The access token is accepted as its password only if the router is started with it too (BINTRAIL_CONSOLE_TOKEN or its --token).")
		}
		b.WriteString(" Remove the setting.\n")
	}
	if maxCopyAge > 0 {
		b.WriteString("WARNING: --route-max-copy-age (BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE) no longer turns Engine Routing on. Engine Routing is a switch in the web interface now, and it is OFF: the copy answers every statement until it is turned on there (Settings, MySQL clients, Connect a SQL client). It sets no maximum copy age any more: an expensive read goes to the copy whatever the age of its snapshot, unless the server has a lag limit of its own (max_behind_source_seconds, PUT /api/servers/{id}/sql-mode). Remove the setting.\n")
	}
	if len(routeFlags) > 0 {
		fmt.Fprintf(&b, "WARNING: %s given to this process no longer applies: the router reads these settings, from its own command line or from the environment both processes share. A value given only here is NOT in force on the port. The router refuses writes unless it is told otherwise (BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0); its startup lines say what it runs with.\n", strings.Join(routeFlags, ", "))
	}
	return b.String()
}

// routeFlagsGiven names the --route-* flags given on this process's command
// line, which the router does not see (resolveRouteFlags).
var routeFlagsGiven []string

// runUpStreamWithConsole serves the read-only web console in this same process,
// alongside the live stream. Both share one SIGINT/SIGTERM lifecycle: the signal
// cancels the context the console runs on, and the main stream runs on the same
// context, so a single Ctrl-C drains both. The console gets its own index DB
// connection (the stream owns its own).
func runUpStreamWithConsole(cmd *cobra.Command, args []string) error {
	// The status line's word on the main source, which is no supervisor job:
	// set before the status log and the main stream start (mainsourceline.go).
	mainSourceStatus = &mainSourceLine{}
	serverID := upServerID
	if serverID == 0 {
		id, err := autoServerID(cmd.Context(), os.Stderr)
		if err != nil {
			return err
		}
		serverID = id
	}

	if err := resolveUpConsoleEnv(cmd); err != nil {
		return err
	}

	db, err := config.ConnectKillingAbandoned(upIndexDSN)
	if err != nil {
		return fmt.Errorf("console: connect index database: %w", err)
	}
	defer db.Close()

	// Bring the index schema up to date before serving — streamrun.One also
	// does this, but it runs after the console goroutine starts, so a legacy
	// index DB missing newer columns (e.g. connection_id) could fail early
	// /api/events requests in the startup window.
	if err := indexer.EnsureSchema(db); err != nil {
		return fmt.Errorf("console: schema migration: %w", err)
	}

	// The server registry gives `watch` the same UI-managed switcher as the
	// standalone console; the stream's own index is the ephemeral default.
	// A corrupt file fails loud — silently starting without the operator's
	// saved servers would look like data loss.
	serversPath := upConsoleServersFile
	if serversPath == "" {
		serversPath = console.DefaultRegistryPath()
	}
	registry, err := loadConsoleRegistry(serversPath, upIndexDSN != "" && upBaselineRefreshEvery != "", true, upConsoleBaselineDir, upConsoleBaselineS3)
	if err != nil {
		return fmt.Errorf("console: %w", err)
	}

	// The flavor the main stream runs as, for the console's boot entry.
	mainFlavor := newSourceFlavorCell(upSourceFlavor)
	cfg, err := upConsoleConfigFor(db, upIndexDSN, upConsoleOpts(), registry, mainFlavor)
	if err != nil {
		return err
	}
	cfg.Registry = registry

	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// See runUpConsoleOnly: the daemon telemetry loop, off the stream path.
	go tel.Client().RunDaemon(ctx, cmd.Name())

	// The control-plane supervisor: "+ Add server" in the console starts real
	// monitoring through it. Streams live on the daemon context (ctx), not on
	// the HTTP requests that start them.
	supervisor := newMonitorSupervisor(ctx, upIndexDSN, registry, checksRotationSettings(registry))
	cfg.MonitorCtrl = supervisor
	// Refreshing a source's schema snapshot needs no opt-in of its own (#1296):
	// unlike the baseline trigger it starts no dump and copies no row data — it
	// re-reads information_schema and restarts that server's stream onto the
	// result. It is wired wherever the control plane is, because the remedy for
	// a degraded capture has to be reachable from the console that reports it.
	cfg.SchemaSnapshotCtrl = newSchemaSnapshotSupervisor(ctx, reloadStreamSchema(supervisor, registry))
	// One supervisor, TWO independently opt-in features: the manual dump-based
	// baseline trigger (#613, needs mydumper and BINTRAIL_CONSOLE_BASELINE_TRIGGER=1)
	// and the periodic refresh (#1171, needs neither — it exists precisely so a
	// fresher baseline does not require a dump). Build it when EITHER is asked
	// for, but wire the two Config fields separately: assigning cfg.BaselineCtrl
	// un-gates the Create-baseline button, so deriving one from the other would
	// either refuse to start a refresh-only daemon or silently switch on a
	// feature the operator did not enable.
	// The sweep runs regardless of the supervisor decision below: with both
	// baseline features off, no supervisor would ever remove a previous
	// process's staged dump.
	sweepWorkingFoldersAtBoot(registry, time.Now())
	warnPGPortNotServedAtBoot(registry, nil)
	go runUnusedDefaultSweep(ctx, registry, 0)
	var baselineSup *baselineSupervisor
	if upConsoleBaselineTrigger || upBaselineRefreshEvery != "" {
		baselineSup = newBaselineSupervisorFromConfig(ctx, baselineStagingDirFor(registry), registry)
		resendSnapshotFn = baselineSup.resendLacking
		s3PruneBusyFn = baselineSup.readsS3Now
		// The retention the #1689 gate bounds a skipped cycle against. Wired
		// here rather than taken as a constructor argument because it is the
		// same provider rotation reads, and because a supervisor without one
		// still works: no policy cap, the observed partitions as the only
		// bound.
		// Before StartLoop below, which followRotation depends on: nothing
		// can save a policy in between, the console is not serving yet.
		baselineSup.followRotation(rotationSettingsProvider(registry))
	}
	if upConsoleBaselineTrigger {
		cfg.BaselineCtrl = baselineSup
	}
	if upBaselineRefreshEvery != "" {
		cfg.BaselineRefresh = baselineSup
	}
	wireBaselineExtras(&cfg, baselineSup, serversPath)
	// The per-server backup schedule (#1442) needs only the supervisor: the
	// chooser checks the creation opt-in per slot whenever a full backup is
	// the producer it picks.
	// The helper returns a true nil interface for a nil supervisor; assigning
	// a nil *backupScheduler here directly would advertise a loop that does
	// not exist.
	var backupSched *backupScheduler
	cfg.BackupSchedules, backupSched = newBackupScheduleReporter(baselineSup, registry, upConsoleBaselineTrigger, upBaselineCarryForward)
	// The Snapshots page grades "aging" on the line the updates of each server
	// draw (#3083): the updates this daemon actually runs for it.
	cfg.RefreshLine = newRefreshLineSource(baselineSup, backupSched, registry, upIndexDSN, upConsoleBaselineDir, refreshEveryOrZero(upBaselineRefreshEvery))
	notifier, err := newWatchNotifierFromFlags(ctx)
	if err != nil {
		return err
	}
	if err := wireVerify(ctx, &cfg, registry, serversPath, notifier); err != nil {
		return err
	}
	// The continuity watch serves two channels: webhook events (notifier) and
	// the Prometheus gauge (#1203). Either one being enabled starts it; with
	// neither, nothing runs.
	if notifier != nil || upMetricsAddr != "" {
		startContinuityWatch(ctx, notifier, registry, upIndexDSN)
	}
	// Baseline staleness (#1193) is webhook-only: status/console carry the
	// full verdict; the channel gets the broken transition.
	if notifier != nil {
		startStalenessWatch(ctx, notifier, registry, upIndexDSN, upConsoleBaselineDir, upConsoleBaselineS3)
	}
	// Stopped capture (#2635) is webhook-only too: the console shows each
	// source's state, the channel gets the outage that outlasts the window.
	startCaptureWatch(ctx, notifier, registry, supervisor)

	// Built-in rotation: boot index + every per-source database the control
	// plane provisions, on the daemon lifecycle. Live settings provider so the
	// console can retune retain/interval/add-future without a restart.
	rotation.StartLoop(ctx, rotationSettingsProvider(registry), func() []rotation.RotateTarget {
		// The main stream writes the boot index.
		return rotateTargets(upIndexDSN, bootStreamed, supervisor, registry, archiveStagingDir())
	}, rotationCycleHooks(notifier)...)

	// Reclaim local baseline snapshots that already have a durable S3 copy (#616):
	// the global --baseline-dir plus every registry server's per-server dir.
	if err := startBaselinePruneLoop(ctx, registry, upConsoleBaselineDir, upConsoleBaselineS3, upConsoleBaselineRetain, upRotationCfg.Interval); err != nil {
		return err
	}

	// Keep a local mirror of the newest snapshots this process only reads
	// from S3 (the command-line server with no --baseline-dir, a registry
	// entry left with no folder), so SQL on the copy can read them (#2302).
	startCopyMirrorLoop(ctx, registry, upConsoleBaselineDir, upConsoleBaselineS3)

	// Serve the saved files and the snapshots to routers on other machines,
	// when asked to (#3888).
	startFollowExport(ctx, registry)

	// Keep each server's newest snapshot moving forward from the index alone
	// (#1171). Opt-in, and refused at startup when nothing can be refreshed.
	if err := startBaselineRefreshLoop(ctx, registry, baselineSup, upIndexDSN, upConsoleBaselineDir, upBaselineRefreshEvery, upBaselineCarryForward); err != nil {
		return err
	}
	// Per-server backup schedules from the Snapshots page (#1442). No flag:
	// the registry decides what runs, the loop only looks at the clock.
	startBackupScheduleLoop(ctx, backupSched)

	// With the console comes the multi-stream control plane, so /metrics is
	// served once at the daemon level (per-source "source" labels keep the
	// series apart). The main stream's config keeps MetricsAddr empty so it
	// never double-binds the same address inside streamrun.One. Synchronous
	// bind: fails fast, like the console bind below.
	if upMetricsAddr != "" {
		stopMetrics, err := streamrun.StartMetricsServer(upMetricsAddr)
		if err != nil {
			return err
		}
		defer stopMetrics()
	}

	// Wire the live telemetry client so the console's opt-out toggle reaches
	// this running daemon (see the other console.New site).
	cfg.Telemetry = tel.Client()
	cfg.TelemetryFrom = cli.PreciseOrigin("BINTRAIL_TELEMETRY")
	srv, err := console.New(cfg)
	if err != nil {
		return err
	}
	// One line a minute of what capture did (statuslog.go).
	supervisor.startCaptureStatusLog(ctx, srv.ServerName)
	wireSQLChainLine(baselineSup, srv)

	// Bind synchronously so a port conflict fails `watch` fast — otherwise the
	// console would report "running" while the stream blocks for hours over a
	// server that never bound.
	ln, err := srv.Listen()
	if err != nil {
		return fmt.Errorf("console: cannot bind %s: %w", upConsoleListen, err)
	}
	watchListening.Store(true)
	// Bind the flashback port BEFORE starting the console goroutine: its error
	// (missing token, port conflict) must return before any goroutine touches
	// the shared index db, so the deferred db.Close can never race an in-flight
	// console request on a failed startup (runUpConsoleOnly binds it before its
	// synchronous Serve for the same reason).
	startSQLPortSettings(srv)

	// The console is the secondary job: log a mid-run crash when it happens (not
	// only at shutdown), but NEVER let it take down the stream, which is the
	// primary data-capture job.
	consoleDone := make(chan struct{}, 1)
	go func() {
		if err := srv.Serve(ctx, ln); err != nil {
			slog.Warn("console server exited with error", "error", err)
		}
		consoleDone <- struct{}{}
	}()
	printConsoleBanner(srv, "The DBTrail web interface (read-only) is running. Open:")

	// Resume whatever the operator had monitoring before the restart —
	// desired state lives in the registry, positions in each per-source
	// stream_state checkpoint.
	go supervisor.Reconcile(registry)

	// Extension source jobs (ext.RegisterSourceJob) for the daemon's MAIN source
	// run alongside its stream — the same secondary, never-fatal contract as
	// `bintrail up` (cliapp/up.go). The supervised registry sources get their
	// own jobs from the monitor supervisor (consoleapp/monitor.go); this covers
	// only the single main source `watch --source-dsn` streams. They start once
	// the stream has asked the source what it is, with the flavor capture runs
	// as; FlavorOnce keeps a write-deadline restart from starting them again.
	// Every resolution also updates the flavor the console shows for the boot
	// entry. No-op in the stock binary.
	//
	// Only while this process holds the index database's capture lock: a
	// second daemon with the same source and index waits instead of capturing
	// beside this one (#2105). The jobs are bound to one tenure of that lock
	// (the ctx the closure receives), not to the daemon: a process that lost
	// the lock must stop them too, or they keep writing beside the process
	// that holds it now. A new tenure starts them again.
	baseStreamCfg := watchStreamConfig(serverID)
	streamErr := runMainStreamHoldingLock(ctx, upIndexDSN, func(ctx context.Context) error {
		streamCfg := baseStreamCfg
		streamCfg.Hooks = &streamrun.Hooks{OnFlavorResolved: mainStreamFlavorHook(mainFlavor, func(flavor string) {
			ext.RunSourceJobs(ctx, mainSourceJobInfo(upSourceDSN, upIndexDSN, flavor))
		})}
		return runMainStreamWithWriteDeadlineRetry(ctx, streamCfg)
	})
	stop()                // drain the console even if the stream returned without a signal
	<-consoleDone         // order the console goroutine's exit before the deferred db.Close()
	supervisor.Shutdown() // final checkpoints for every monitored stream
	return streamErr
}

// watchStreamConfig snapshots watch's flag values into the main stream's
// streamrun.Config. The pinned values (StartPos 4, GapTimeout 30, …)
// replicate what core `up` produced via its populateStreamFlags →
// streamConfigFromFlags fan-out: `watch`, like `up`, deliberately exposes only
// the quickstart subset of stream's flags. The source TLS settings ARE
// configurable (--ssl-mode/--ssl-ca/--ssl-cert/--ssl-key or BINTRAIL_SSL_*,
// #879); SSLMode defaults to "preferred" only when left unset, so the previous
// behavior is unchanged. MetricsAddr stays empty on purpose — the daemon serves
// ONE /metrics endpoint for all streams (see runUpStreamWithConsole).
func watchStreamConfig(serverID uint32) streamrun.Config {
	return streamrun.Config{
		IndexDSN:   upIndexDSN,
		SourceDSN:  upSourceDSN,
		Flavor:     upSourceFlavor,
		ServerID:   serverID,
		StartFile:  "",
		StartPos:   4,
		StartGTID:  "",
		BatchSize:  upBatchSize,
		Schemas:    upSchemas,
		Tables:     upTables,
		Checkpoint: upCheckpoint,
		SSLMode:    upSSLMode,
		SSLCA:      upSSLCA,
		SSLCert:    upSSLCert,
		SSLKey:     upSSLKey,
		Format:     upFormat,
		GapTimeout: 30,
		// The daemon serves /metrics centrally, so the primary stream sets
		// neither MetricsAddr nor MetricsSource — IndexMetrics turns the
		// bintrail_index_* scraper on for it when the daemon exposes metrics.
		IndexMetrics:          upMetricsAddr != "",
		MetricsScrapeInterval: upMetricsScrapeInterval,
		Deps:                  streamdeps.Default(),
	}
}

// mainSourceJobInfo builds the ext.SourceJobInfo for `watch`'s main (non-registry)
// source. flavor is the one the main stream resolved (OnFlavorResolved), never
// the declared --source-flavor, which is empty when detection decides.
// Its SourceTLS is the TLS the main capture connects with (bootSourceSSL,
// from --ssl-*), so a job opens the source the way capture does.
func mainSourceJobInfo(sourceDSN, indexDSN, flavor string) ext.SourceJobInfo {
	return ext.SourceJobInfo{SourceDSN: sourceDSN, IndexDSN: indexDSN, Flavor: flavor, SourceTLS: ext.SourceTLS(bootSourceSSL())}
}

// entrySourceJobInfo builds the ext.SourceJobInfo for a supervised registry
// source: the entry's DSNs and its source TLS (SourceSSL), with the flavor
// capture runs as.
func entrySourceJobInfo(e console.ServerEntry, flavor string) ext.SourceJobInfo {
	return ext.SourceJobInfo{SourceDSN: e.SourceDSN, IndexDSN: e.DSN, Flavor: flavor, SourceTLS: ext.SourceTLS(e.SourceSSL())}
}

// resolveUpConsoleEnv applies the console-specific env vars to the upConsole*
// globals with flag > env > default precedence (mirrors runServe). These are
// read directly rather than bound in watchEnvBindings: BINTRAIL_CONSOLE_* are
// console-only vars whose flags (--baseline-dir/--baseline-s3) also exist on
// core bintrail commands, and the direct read keeps the precedence dance in
// one unit-testable place.
// newBaselineSupervisorFromConfig builds the supervisor from the resolved
// console configuration. It exists so the two watch entry points cannot drift
// on the one wiring that matters: carrying an invalid-lock-mode error into the
// supervisor. Dropping that assignment is invisible at either call site — the
// daemon still boots and baselines still run, in a mode the operator did not
// ask for — so it is asserted here rather than duplicated there.
func newBaselineSupervisorFromConfig(ctx context.Context, stagingDir string, reg *console.Registry) *baselineSupervisor {
	sup := newBaselineSupervisor(ctx, stagingDir, upConsoleBaselineLockMode)
	sup.configErr = upConsoleBaselineLockModeErr
	sup.lockModeChosen = upConsoleBaselineLockModeSet
	// The settings store the lock mode is re-read from per job (#1682).
	sup.reg = reg
	sup.tableDeltas = upBaselineTableDeltas
	sup.keepDeleted = upBaselineKeepDeleted
	sup.keptS3CommandLine = strings.TrimSpace(upConsoleBaselineS3)
	if upBaselineKeepDeleted {
		slog.Info("snapshot refresh: rows deleted at the source are kept, for MySQL and MariaDB servers whose snapshots go to S3", "option", keepDeletedFlag)
	}
	sup.rewriteJob = upBaselineRewriteJob
	sup.rewriteJobAsked = upBaselineRewriteJobAsked
	if line := rewriteJobBootLine(upBaselineRewriteJob && upBaselineRewriteJobAsked, upBaselineTableDeltas); line != "" {
		slog.Warn(line)
	}
	sup.rereadRefused = upBaselineRereadRefused
	sup.rereadStoredValues = tableNameList(upBaselineRereadStored)
	// The key index switch (BINTRAIL_KEY_INDEX, #2496) says its state once
	// per process, the first time it is read. Read here, because every
	// daemon that refreshes builds this supervisor, whether the refresh is
	// scheduled from the console (the compose stack) or by
	// --baseline-refresh-interval (whose own startup line carries the value
	// too): the line is at boot, beside the other configuration lines, and
	// not at the first refresh with table deltas hours later.
	keyIndexSwitch()
	if upBaselineTableDeltas {
		// Once per boot, because the failure it prevents is silent: a DuckDB
		// view generated before this was on reads a table's file alone, and
		// from the first refresh that file is the table as it was when its
		// chain of deltas started.
		slog.Warn("table deltas are ON: a refresh keeps a changed table's file and writes its changes beside it. " +
			"DuckDB views generated before this was turned on must be generated again, or they show tables as of the last full rewrite. " +
			"The views.sql inside each snapshot, the download in the web interface and the SQL panel are generated per snapshot and need nothing.")
	}
	// Only the creation opt-in runs mydumper; a refresh-only daemon never does,
	// and a lock-mode typo already has its own refusal (configErr).
	// Not on an installation made for PostgreSQL servers (#3870): they are
	// not read with mydumper, which install-server.sh does not install for
	// them, so this line would warn about MySQL at every start. A MySQL
	// server added to one anyway still gets the verdict from each run.
	if upConsoleBaselineTrigger && upConsoleBaselineLockModeErr == nil && upConsoleFamily != console.FamilyPostgres {
		src := lockModeAutomatic
		if upConsoleBaselineLockModeSet {
			src = lockModeFromEnv
		}
		if msg := mydumperBootWarning(upConsoleBaselineLockMode, src); msg != "" {
			slog.Warn("console: " + msg)
		}
	}
	// The download TTL for staged .sql builds (#1448) needs a clock nobody
	// is polling: the Snapshots page expires lazily only while it is open.
	go sup.runSQLExportReaper()
	return sup
}

// keyIndexSwitch is reconstruct.KeyIndexEnabled, the once-per-process read
// of BINTRAIL_KEY_INDEX that logs its state; a seam so a test can pin that
// building the supervisor reads it (the real switch reads once per process,
// so its line cannot be observed from a second construction).
var keyIndexSwitch = reconstruct.KeyIndexEnabled

// envBoolOr reads a boolean environment variable, keeping fallback when the
// variable is unset or does not parse.
//
// strconv.ParseBool rather than a hand-written value list, because the repo
// already had two conventions for this (pflag's ParseBool behind
// BINTRAIL_ULTRAFAST, any-non-empty behind BINTRAIL_DUCKDB_NO_AWS_EXT) and a
// third one written inline would be the one nobody can predict. ParseBool is
// the same set pflag accepts: 1/t/T/TRUE/true/True and their false twins.
//
// An unparseable value keeps the fallback rather than erroring, and that is the
// conservative direction for every current caller: with no flag passed the
// fallback is the safe default, so a typo can only fail to turn something on.
func envBoolOr(name string, fallback bool) bool {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		slog.Warn("environment variable is not a true/false value, so it was ignored",
			"variable", name, "value", raw, "using", fallback)
		return fallback
	}
	return v
}

func resolveUpConsoleEnv(cmd *cobra.Command) error {
	if !cmd.Flags().Changed("console-listen") {
		if v := os.Getenv("BINTRAIL_CONSOLE_LISTEN"); v != "" {
			upConsoleListen = v
		}
	}
	if !cmd.Flags().Changed("console-token") {
		if v := os.Getenv("BINTRAIL_CONSOLE_TOKEN"); v != "" {
			upConsoleToken = v
		}
	}
	// The read-only monitoring token: environment or file only, no flag. A
	// value that cannot be used is warned about and left off; this process
	// captures, and must not stop over it (readMonitoringToken).
	upMonitoringToken, upMonTokenSource, upMonTokenProblem = resolveMonitoringToken()
	// The history token, the same way: environment or file only, and a value
	// that cannot be used leaves it off without stopping capture.
	upHistoryToken, upHistTokenSource, upHistTokenProblem = resolveHistoryToken()
	// The registration token, the same way.
	upRegToken, upRegTokenSource, upRegTokenProblem = resolveRegistrationToken()
	if !cmd.Flags().Changed("baseline-dir") {
		if v := os.Getenv("BINTRAIL_CONSOLE_BASELINE_DIR"); v != "" {
			upConsoleBaselineDir = v
		}
	}
	if !cmd.Flags().Changed("baseline-s3") {
		if v := os.Getenv("BINTRAIL_CONSOLE_BASELINE_S3"); v != "" {
			upConsoleBaselineS3 = v
		}
	}
	if !cmd.Flags().Changed(snapshotRetainFlag) {
		if v := os.Getenv("BINTRAIL_CONSOLE_BASELINE_RETAIN"); v != "" {
			upConsoleBaselineRetain = v
		}
	}
	if !cmd.Flags().Changed("baseline-refresh-interval") {
		if v := os.Getenv("BINTRAIL_BASELINE_REFRESH_INTERVAL"); v != "" {
			upBaselineRefreshEvery = v
		}
	}
	if !cmd.Flags().Changed("baseline-table-deltas") {
		upBaselineTableDeltas = envBoolOr("BINTRAIL_BASELINE_TABLE_DELTAS", upBaselineTableDeltas)
	}
	if !cmd.Flags().Changed(keepDeletedFlag) {
		upBaselineKeepDeleted = envBoolOr("BINTRAIL_BASELINE_KEEP_DELETED_ROWS", upBaselineKeepDeleted)
	}
	upBaselineRewriteJobAsked = cmd.Flags().Changed(rewriteJobFlag)
	if !upBaselineRewriteJobAsked {
		upBaselineRewriteJobAsked = strings.TrimSpace(os.Getenv("BINTRAIL_BASELINE_REWRITE_JOB")) != ""
		upBaselineRewriteJob = envBoolOr("BINTRAIL_BASELINE_REWRITE_JOB", upBaselineRewriteJob)
	}
	if !cmd.Flags().Changed("baseline-reread-refused-tables") {
		upBaselineRereadRefused = envBoolOr("BINTRAIL_BASELINE_REREAD_REFUSED_TABLES", upBaselineRereadRefused)
	}
	if !cmd.Flags().Changed(reconstruct.RereadStoredValuesOption) {
		if v := os.Getenv(reconstruct.RereadStoredValuesEnv); v != "" {
			upBaselineRereadStored = v
		}
	}
	if !cmd.Flags().Changed("baseline-carry-forward-unchanged") {
		upBaselineCarryForward = envBoolOr("BINTRAIL_BASELINE_CARRY_FORWARD_UNCHANGED", upBaselineCarryForward)
	}
	if !cmd.Flags().Changed("console-servers-file") {
		if v := os.Getenv("BINTRAIL_CONSOLE_SERVERS"); v != "" {
			upConsoleServersFile = v
		}
	}
	if !cmd.Flags().Changed("console-auth-file") {
		if v := os.Getenv("BINTRAIL_CONSOLE_AUTH"); v != "" {
			upConsoleAuthFile = v
		}
	}
	if !cmd.Flags().Changed("console-mcp-token-file") {
		if v := os.Getenv("BINTRAIL_CONSOLE_MCP_TOKEN_FILE"); v != "" {
			upConsoleMCPTokenFile = v
		}
	}
	if !cmd.Flags().Changed("console-tls-cert") {
		if v := os.Getenv("BINTRAIL_CONSOLE_TLS_CERT"); v != "" {
			upConsoleTLSCert = v
		}
	}
	if !cmd.Flags().Changed("console-tls-key") {
		if v := os.Getenv("BINTRAIL_CONSOLE_TLS_KEY"); v != "" {
			upConsoleTLSKey = v
		}
	}
	if !cmd.Flags().Changed("console-allowed-hosts") {
		if v := os.Getenv("BINTRAIL_CONSOLE_ALLOWED_HOSTS"); v != "" {
			upConsoleAllowedHost = strings.Split(v, ",")
		}
	}
	if !cmd.Flags().Changed("console-allow-setup") {
		if v := os.Getenv("BINTRAIL_CONSOLE_ALLOW_SETUP"); v == "1" || v == "true" {
			upConsoleAllowSetup = true
		}
	}
	upConsoleFamily = resolveConsoleFamily(os.Getenv(console.FamilySettingEnv), os.Stderr)
	if err := resolveRouteFlags(cmd); err != nil {
		return err
	}
	if !cmd.Flags().Changed("archive-staging-dir") {
		if v := os.Getenv("BINTRAIL_CONSOLE_ARCHIVE_STAGING"); v != "" {
			upArchiveStageDir = v
		}
	}
	// Baseline trigger is env-only (no flag): opt-in plus an optional staging dir.
	if v := os.Getenv("BINTRAIL_CONSOLE_BASELINE_TRIGGER"); v == "1" || v == "true" {
		upConsoleBaselineTrigger = true
	}
	if v := os.Getenv("BINTRAIL_CONSOLE_BASELINE_STAGING"); v != "" {
		upBaselineStageDir = v
	}
	resolveBaselineLockModeEnv()
	upConsoleBaselineCompress = baselineCompressFromEnv()
	upConsoleBaselineEarlyConvert = baselineEarlyConvertFromEnv()
	// Verify trigger is env-only (no flag), same shape as baseline trigger.
	if v := os.Getenv("BINTRAIL_CONSOLE_VERIFY_TRIGGER"); v == "1" || v == "true" {
		upConsoleVerifyTrigger = true
	}
	if !cmd.Flags().Changed("verify-interval") {
		if v := os.Getenv("BINTRAIL_CONSOLE_VERIFY_INTERVAL"); v != "" {
			upVerifyInterval = v
		}
	}
	if !cmd.Flags().Changed("verify-tables") {
		if v := os.Getenv("BINTRAIL_CONSOLE_VERIFY_TABLES"); v != "" {
			upVerifyTables = v
		}
	}
	if !cmd.Flags().Changed("notify-webhook") {
		if v := os.Getenv("BINTRAIL_CONSOLE_NOTIFY_WEBHOOK"); v != "" {
			upNotifyWebhook = v
		}
	}
	return nil
}

// baselineStagingDirFor resolves the working folder (#1682, #2255): a folder
// saved in the web interface wins, then BINTRAIL_CONSOLE_BASELINE_STAGING,
// and with neither set the default beside the servers file
// (defaultWorkingFolder, which keeps the temp folder where that one cannot
// hold a dump).
//
// Resolved at BOOT rather than per job on purpose: the directory is swept
// once at startup for what a previous process left behind, so a switch while
// running would leave those files with nothing looking at them again. The row
// on the page says "restart to change" for that reason, and saying it per row
// is what keeps the page honest about the difference.
func baselineStagingDirFor(reg *console.Registry) string {
	if set := effectiveStagingDir(reg, upBaselineStageDir); set != "" {
		return set
	}
	return defaultWorkingFolderOnce(reg.Path()).Dir
}

// bootWorkingFolderDefault is the default working folder for the page, and
// the startup line that says so when it is the temp folder. Empty when a
// folder is set: the default is then not in use, and working it out would
// create a folder nothing writes to.
func bootWorkingFolderDefault(reg *console.Registry) workingFolderDefault {
	if effectiveStagingDir(reg, upBaselineStageDir) != "" {
		return workingFolderDefault{}
	}
	d := defaultWorkingFolderOnce(reg.Path())
	const fix = "set " + stagingSetWith + ", to a folder on a disk with room, and restart"
	switch {
	case d.InMemory:
		slog.Warn("working folder: no folder is set, and full reads will write their dump into memory: the system temp folder is RAM on this host",
			"folder", d.Dir, "why", d.Why, "fix", fix)
	case d.Unusable:
		slog.Warn("working folder: no folder is set, and the folder beside DBTrail's data cannot be used, so full reads write under the system temp folder",
			"folder", d.Dir, "why", d.Why, "fix", fix)
	case d.Why != "":
		slog.Info("working folder: no folder is set, and full reads write under the system temp folder",
			"folder", d.Dir, "why", d.Why, "to_change", fix)
	default:
		slog.Info("working folder: no folder is set, so full reads write beside DBTrail's data", "folder", d.Dir)
	}
	return d
}

// wireVerify wires the in-process verify supervisor and, when
// --verify-interval is set, the scheduled verification loop (#1191). The
// supervisor (and with it the manual trigger endpoints) is enabled by either
// opt-in — BINTRAIL_CONSOLE_VERIFY_TRIGGER=1 or a schedule: scheduling verify
// implies wanting verify.
func wireVerify(ctx context.Context, cfg *console.Config, registry *console.Registry, serversPath string, notifier *watchNotifier) error {
	var interval time.Duration
	if upVerifyInterval != "" {
		var err error
		interval, err = cliutil.ParseRetain(upVerifyInterval)
		if err != nil {
			return fmt.Errorf("--verify-interval: %w", err)
		}
	}
	if !upConsoleVerifyTrigger && interval == 0 {
		return nil
	}
	history, err := console.OpenVerifyHistory(console.DefaultVerifyHistoryPath(serversPath))
	if err != nil {
		// Run without history rather than refusing to start the daemon — the
		// file is an observability aid, and NOT opening a store means nothing
		// ever overwrites the unreadable file it might still describe.
		slog.Error("verify history unavailable; runs will NOT be recorded and the history endpoint will refuse — fix or move the file and restart", "error", err)
		history = nil
	}
	sup := newVerifySupervisor(ctx, history, verifyFinishObservers(notifier))
	seedVerifyGauges(registry, history)
	cfg.VerifyCtrl = sup
	cfg.VerifyHistory = history
	if interval > 0 {
		startVerifyLoop(ctx, sup, registry, history, interval, func() []string { return effectiveVerifyTables(registry, upVerifyTables) })
	}
	return nil
}

// verifyFinishObservers composes the supervisor's finish hook: the health
// gauges always (#1203), the webhook notifier when configured. Both observe
// the same record history gets.
func verifyFinishObservers(notifier *watchNotifier) func(console.VerifyRunRecord) {
	return func(rec console.VerifyRunRecord) {
		setVerifyGauges(rec, rec.ServerName)
		if notifier != nil {
			notifier.VerifyFinished(rec)
		}
	}
}

// verifyRunPublishable reports whether a record carries a verdict the gauges
// may publish. Only a succeeded run that verified at least one table
// conclusively counts — a failed run, a zero-table run ("only one baseline
// yet"), or an all-inconclusive run must NOT overwrite the last real verdict:
// zeroed counts would auto-resolve a live mismatch alert, and a refreshed
// timestamp would keep the staleness alert quiet while verification is in
// fact broken. It recognizes the same degenerate-run shapes as the webhook's
// clean/problem split (watchNotifier.VerifyFinished) and Report.ExitError,
// but the VERDICTS differ by design: the webhook still notifies on
// failed/all-inconclusive runs, and the gauges publish mismatch runs (the
// alert must fire) — do not extract one shared predicate.
func verifyRunPublishable(rec console.VerifyRunRecord) bool {
	s := rec.Summary
	// A run whose only findings are differences over a snapshot read with no
	// locks (#1380) is all-inconclusive and still publishes: a difference was
	// found, and the alert must see it.
	return rec.State == "succeeded" && s.Total > 0 && (s.Inconclusive < s.Total || s.InconclusiveDiffers > 0)
}

// setVerifyGauges publishes one finished run under the given server label
// (the CURRENT display name — the seed path must not resurrect a pre-rename
// name from an old record).
func setVerifyGauges(rec console.VerifyRunRecord, server string) {
	if !verifyRunPublishable(rec) {
		return
	}
	finished, err := time.Parse(time.RFC3339, rec.FinishedAt)
	if err != nil {
		return
	}
	s := rec.Summary
	// The tables that differ from a snapshot read with no locks count in the
	// mismatch series too (#1380), so a rule on mismatch does not read zero
	// while one stands; "differs" carries them on their own.
	observe.SetVerifyOutcome(server, finished, s.Match, s.Mismatch+s.InconclusiveDiffers, s.Inconclusive, s.Error)
	observe.SetVerifyDiffers(server, s.InconclusiveDiffers)
}

// seedVerifyGauges republishes each registry server's newest publishable run
// at startup (#1203) — the pull path survives restarts, reading the same
// history the console panel reads (the panel additionally shows failed runs;
// the gauges only carry conclusive verdicts).
func seedVerifyGauges(registry *console.Registry, history *console.VerifyHistory) {
	if registry == nil || history == nil {
		return
	}
	for _, e := range registry.List() {
		for _, rec := range history.List(e.ID) {
			if !verifyRunPublishable(rec) {
				continue
			}
			setVerifyGauges(rec, e.Name)
			break
		}
	}
}

// splitVerifyTables parses the comma-separated --verify-tables list; empty
// entries are dropped, an empty flag means no filter (nil).
func splitVerifyTables(raw string) []string { return console.SplitVerifyTables(raw) }

// startVerifyLoop runs one scheduled verification cycle per interval (#1191):
// every registry server, sequentially — one verify (one DuckDB budget) at a
// time. Mirrors startBaselinePruneLoop's shape: recover-guarded, first cycle
// shortly after startup, stops with the daemon context.
func startVerifyLoop(ctx context.Context, sup *verifySupervisor, registry *console.Registry, history *console.VerifyHistory, interval time.Duration, tables func() []string) {
	slog.Info("scheduled verification enabled", "interval", interval)
	go func() {
		if ctx.Err() == nil {
			runScheduledVerifyCycle(ctx, sup, registry, history, tables())
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				runScheduledVerifyCycle(ctx, sup, registry, history, tables())
			}
		}
	}()
}

// runScheduledVerifyCycle is one pass of the scheduled verification loop —
// package-level so a unit test can drive registry→request→run→history without
// the goroutine/ticker plumbing.
func runScheduledVerifyCycle(ctx context.Context, sup *verifySupervisor, registry *console.Registry, history *console.VerifyHistory, tables []string) {
	// A panic must NEVER take down the daemon's primary capture — this
	// background check shares the process with the stream. Mirrors the
	// baseline-prune loop's guard.
	defer func() {
		if r := recover(); r != nil {
			slog.Error("scheduled verify cycle panicked; verification continues next tick", "panic", r)
		}
	}()
	var entries []console.ServerEntry
	if registry != nil {
		entries = registry.List()
	}
	if len(entries) == 0 {
		// Loud, every cycle: "loop running, verifying nothing" must not
		// look like "verifying everything". The schedule covers registry
		// servers; the command-line boot stream is not in the registry.
		slog.Warn("scheduled verify: no registry servers to verify. The schedule covers servers added in the web interface; a source configured only via command-line flags/env is not covered")
		return
	}
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		err := sup.RunScheduled(scheduledVerifyRequest(e, tables))
		if errors.Is(err, console.ErrVerifyRunning) {
			slog.Info("scheduled verify: skipped, a run is already in flight", "server", e.Name)
			recordVerifySkip(history, e, "a verify run was already in flight when the schedule fired")
		}
	}
}

// scheduledVerifyRequest picks the check a scheduled cycle runs for one
// server: baseline-anchored where the server has a baseline location of its
// own (#1684: the process-wide one backs no registry server any more), and
// the index-only recover-inputs check otherwise, so a server with no
// baseline is still verified rather than silently skipped.
func scheduledVerifyRequest(e console.ServerEntry, tables []string) console.VerifyRequest {
	dir, s3 := e.BaselineDir, e.BaselineS3
	mode := console.VerifyModeBaselineAnchored
	if dir == "" && s3 == "" {
		mode = console.VerifyModeRecoverInputs
	}
	return console.VerifyRequest{
		ServerID: e.ID, ServerName: e.Name, Mode: mode, Tables: tables,
		IndexDSN: e.DSN, BaselineDir: dir, BaselineS3: s3, NoArchive: e.NoArchive,
	}
}

// recordVerifySkip persists a "skipped" record so a schedule that never gets
// to run stays visible in the history instead of silent.
func recordVerifySkip(history *console.VerifyHistory, e console.ServerEntry, reason string) {
	if history == nil {
		return
	}
	// One consecutive skip per cause: a wedged run plus a short interval would
	// otherwise append an identical skip every cycle, and the capped history
	// would evict the real verdicts — erasing exactly the "when did this last
	// actually verify" answer the history exists to keep.
	if recs := history.List(e.ID); len(recs) > 0 && recs[0].State == "skipped" && recs[0].SkipReason == reason {
		return
	}
	err := history.Append(console.VerifyRunRecord{
		ServerID: e.ID, ServerName: e.Name, Trigger: console.VerifyTriggerScheduled, SkipReason: reason,
		VerifyStatus: console.VerifyStatus{State: console.VerifyStateSkipped, Since: nowStamp(), FinishedAt: nowStamp()},
	})
	if err != nil {
		slog.Warn("scheduled verify: could not persist skip to history", "server", e.Name, "error", err)
	}
}

// baselinePruneTarget is one (local dir, durable S3) pair the prune loop reclaims.
type baselinePruneTarget struct {
	dir string
	s3  string
	// keepNewest > 0 is a server's own count (#1681): the prune keeps the
	// newest keepNewest snapshots of the folder. With s3 empty that is the
	// whole rule; with s3 set (#2658) a snapshot past the count goes only
	// once that destination confirms its copy.
	keepNewest int
}

// baselinePruneTargets collects every baseline directory the daemon should prune,
// each paired with the S3 prefix that proves a snapshot is durable (#616):
//   - the daemon-global --baseline-dir/--baseline-s3 (the compose baseline profile
//     and the boot index write here), and
//   - every registry server's BaselineDir/BaselineS3 — the PER-SERVER dirs the
//     console "Create baseline" trigger (#613/#615) writes into (req.LocalDir =
//     entry.BaselineDir), which the global flag does NOT cover.
//
// A target needs BOTH a dir (to prune) and an S3 prefix (to confirm durability);
// dir-only or s3-only entries are skipped — a local snapshot with no S3 copy is
// the only copy and is never deleted. Deduped so a server that reuses the global
// dir is not pruned twice. Read fresh each cycle so a server added/edited from the
// console is covered on the next tick without a restart (mirrors rotateTargets).
func baselinePruneTargets(entries []console.ServerEntry, globalDir, globalS3 string) []baselinePruneTarget {
	var targets []baselinePruneTarget
	seen := map[string]bool{}
	add := func(dir, s3 string) {
		if dir == "" || s3 == "" {
			return
		}
		key := dir + "\x00" + s3
		if seen[key] {
			return
		}
		seen[key] = true
		targets = append(targets, baselinePruneTarget{dir: dir, s3: s3})
	}
	add(globalDir, globalS3)
	for _, e := range entries {
		add(e.BaselineDir, e.BaselineS3)
	}
	return targets
}

// localKeepPruneTargets are the targets pruned to a server's own count
// (#1681): every folder console.LocalKeepTargets names, with the daemon's own
// --baseline-dir excluded (its snapshots follow the global rule). A server
// with an S3 destination is one of them since #2658, and its target carries
// the destination, in the server's own spelling of both, like the age
// targets. Sorted for a stable order.
//
// covered are the folders named, symlinks resolved: prunePlan leaves the age
// target of such a folder out, since the count target is pruned with the age
// too.
func localKeepPruneTargets(entries []console.ServerEntry, globalDir string, globalS3 ...string) (out []baselinePruneTarget, covered map[string]bool) {
	keep := console.LocalKeepTargets(entries, append([]string{globalDir}, globalS3...)...)
	dirs := make([]string, 0, len(keep))
	for d := range keep {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	out = make([]baselinePruneTarget, 0, len(dirs))
	covered = make(map[string]bool, len(dirs))
	for _, d := range dirs {
		t := baselinePruneTarget{dir: d, keepNewest: keep[d]}
		// The destination decides whether the count may delete without
		// asking, so doubt never falls to "no destination": a folder whose
		// server cannot be named again (a link that moved between the two
		// lookups), or whose destination is only blanks (a file edited by
		// hand), is left alone this cycle.
		e, ok := console.LocalKeepServer(entries, d)
		if !ok || (e.BaselineS3 != "" && strings.TrimSpace(e.BaselineS3) == "") {
			slog.Warn("snapshot cleanup: this folder's server or its S3 destination could not be read, so nothing is removed from it in this cycle", "dir", d)
			covered[d] = true
			continue
		}
		if e.BaselineS3 != "" {
			t.dir, t.s3 = e.BaselineDir, strings.TrimSpace(e.BaselineS3)
		}
		covered[d] = true
		out = append(out, t)
	}
	return out, covered
}

// prunePlan is what one cycle prunes (#2658): the folders with a count of
// their own, each once, and, where an age is set, every other folder with an
// S3 destination by that age, as before. A folder with a count is never also
// an age target: one prune of it applies both rules (a snapshot goes when it
// is past the count AND older than the age), where two prunes in a row would
// let the age alone take the folder under its count.
//
// A folder whose S3 prefix another folder's writer also sends to is not
// pruned by age either (#2675, console.AgePruneSharedS3): the bucket would
// confirm the other writer's snapshot of the same name, and a local snapshot
// whose own upload failed would be removed with no copy of it anywhere.
func prunePlan(entries []console.ServerEntry, globalDir, globalS3 string, retain time.Duration) []baselinePruneTarget {
	byCount, covered := localKeepPruneTargets(entries, globalDir, globalS3)
	var targets []baselinePruneTarget
	if retain > 0 {
		for _, t := range baselinePruneTargets(entries, globalDir, globalS3) {
			if covered[console.CanonicalDir(t.dir)] {
				continue
			}
			if console.AgePruneSharedS3(entries, t.dir, t.s3, globalDir, globalS3) {
				continue
			}
			targets = append(targets, t)
		}
	}
	return append(targets, byCount...)
}

// ageSharedS3Message is what the hourly cleanup logs for each folder
// prunePlan leaves out of the age rule because its S3 prefix is shared.
const ageSharedS3Message = "snapshot cleanup: another server sends its snapshots to this folder's S3 prefix too, so the bucket cannot tell which server's copy it holds, and nothing is removed from this folder by age; give each server its own S3 prefix"

// warnAgeSharedS3 logs each folder an age would prune and prunePlan leaves
// out because its S3 prefix is shared (#2675). Called by the hourly cleanup
// only: prunePlan also runs after every new snapshot, and the same line
// every few minutes would bury the rest of the log.
func warnAgeSharedS3(entries []console.ServerEntry, globalDir, globalS3 string, retain time.Duration) {
	if retain <= 0 {
		return
	}
	// The folders a count covers, as localKeepPruneTargets names them,
	// without its own warnings said a second time.
	covered := console.LocalKeepTargets(entries, globalDir, globalS3)
	for _, t := range baselinePruneTargets(entries, globalDir, globalS3) {
		if _, counted := covered[console.CanonicalDir(t.dir)]; !counted && console.AgePruneSharedS3(entries, t.dir, t.s3, globalDir, globalS3) {
			slog.Warn(ageSharedS3Message, "dir", t.dir, "destination", t.s3)
		}
	}
}

// runBaselinePruneCycle prunes each target via pruneFn, one (dir + S3) pair at a
// time. A failure on one target is logged and the rest still run — one bad dir
// must not strand the others. pruneFn is injected (baseline.PruneLocal in
// production) so the per-target iteration is unit-testable without S3.
func runBaselinePruneCycle(ctx context.Context, targets []baselinePruneTarget, retain time.Duration, pruneFn func(context.Context, baseline.PruneOptions) (baseline.PruneResult, error)) {
	// A folder two targets share with different destinations (#2563): see
	// resendLacking.
	dests := map[string]map[string]bool{}
	for _, t := range targets {
		if t.s3 == "" {
			continue
		}
		if dests[t.dir] == nil {
			dests[t.dir] = map[string]bool{}
		}
		dests[t.dir][strings.TrimSuffix(t.s3, "/")] = true
	}
	sharedDir := map[string]bool{}
	for d, set := range dests {
		sharedDir[d] = len(set) > 1
	}
	for _, t := range targets {
		opts := baseline.PruneOptions{
			LocalDir:     t.dir,
			S3URL:        t.s3,
			Retain:       retain,
			KeepNewest:   t.keepNewest,
			CleanupEvery: pruneCleanupEvery,
		}
		if t.s3 != "" && s3PruneCutFn != nil {
			// What the S3 age rule removes from this destination is not
			// asked about nor sent back (the last restore's result).
			if cut, on := s3PruneCutFn(t.s3, time.Now()); on {
				opts.S3Cut = cut
			}
		}
		res, err := pruneFn(ctx, opts)
		if err != nil {
			slog.Warn("baseline prune cycle failed", "dir", t.dir, "error", err)
			continue
		}
		if len(res.Pruned) > 0 {
			slog.Info("baseline prune cycle complete",
				"dir", t.dir, "pruned", len(res.Pruned), "reclaimed_bytes", res.ReclaimedBytes)
		}
		// Reported even when nothing was pruned, and that is the point: a
		// snapshot old enough to reclaim whose copy is NOT in the bucket stays
		// on this disk forever, and since #1539 a scheduled update whose upload
		// failed produces exactly that. Logging only successful prunes made the
		// accumulation invisible after the one line at the moment of failure,
		// while the page suppresses its disk warning for any server that HAS a
		// destination.
		if res.KeptNotDurable > 0 {
			slog.Warn("baseline prune: snapshots are old enough to reclaim but have no confirmed copy at the snapshot "+
				"destination, so they stay on this disk. Send them, or remove them by hand.",
				"dir", t.dir, "kept", res.KeptNotDurable, "destination", t.s3)
		}
		if res.ProbeErrors > 0 {
			slog.Warn("baseline prune: could not check whether some snapshots are at the snapshot destination, so they "+
				"were kept", "dir", t.dir, "unchecked", res.ProbeErrors)
		}
		resendLacking(ctx, t, res, sharedDir[t.dir])
	}
}

// resendSnapshotFn sends one complete local snapshot the destination answered
// it does not have: an upload that did not finish (a scheduled update's, or a
// full read's). Set where the baseline supervisor is built
// (baselineSupervisor.resendLacking); nil leaves them for the next full read,
// as before, and the page then says to send or remove them by hand. Before
// this, a server whose full reads are off kept such a snapshot on its disk
// for good, behind a warning that only said "the log says why".
var resendSnapshotFn func(ctx context.Context, dir, s3URL, name string) error

// resendPerCycle bounds the resends of one folder in one cleanup: they run
// one after another inside the cycle, and a folder with many (a server whose
// destination changed) must not hold every other folder's cleanup for hours.
// The rest go in the next cycles.
const resendPerCycle = 3

// resendLacking sends again, one at a time, the snapshots a prune of t found
// complete here and missing at the destination, then rewrites the folder's
// record so the page says what is still missing, and whether it is being
// sent. Skipped:
//   - a snapshot without its local _SUCCESS (an older build's, which the
//     uploader refuses): it can never be sent, so it is not retried;
//   - a folder that is also another target's with a different destination
//     (shared): which destination its snapshots belong to cannot be told,
//     and sending them to the other would put one server's data under
//     another's root.
//
// A failure is logged and the next one goes on: the snapshot stays on disk,
// the next cycle tries again.
func resendLacking(ctx context.Context, t baselinePruneTarget, res baseline.PruneResult, shared bool) {
	if t.s3 == "" || len(res.NotAtDestination) == 0 {
		return
	}
	if resendSnapshotFn == nil {
		return
	}
	if shared {
		slog.Warn("snapshot cleanup: this folder is used with more than one S3 destination, so the snapshots one of them lacks are not sent to it; give each server its own folder",
			"dir", t.dir, "destination", t.s3, "missing", len(res.NotAtDestination))
		return
	}
	// One round per folder at a time, and an hour's wait after a failed
	// send (#2678): the cleanup follows every snapshot, so without it a
	// bucket that answers "not here" and refuses the upload (no write
	// permission) was tried three times every few minutes, two rounds could
	// send different snapshots at once, and the log filled with the same
	// warning. An hour is the hourly cleanup's own pace, which is how often
	// these were tried before.
	//
	// Whose wait it is depends on what failed (#2691). A send that failed on
	// a file of the snapshot itself (unreadable, a broken link) makes that
	// snapshot wait, and the others are still sent: before, one damaged
	// snapshot made the whole folder wait. Any other failure (the bucket,
	// the credentials, the network) makes the folder wait, as before, since
	// every other send would meet it too. A snapshot sent while S3 could not
	// be asked about it waits on its own (#2696).
	round := resendRoundFor(t.dir)
	if !round.begin() {
		w, fw := round.waitsNow()
		noteResending(t, res, nil, nil, w, fw, round.lastCleanupRefused())
		return
	}
	defer round.end()
	round.forget(t.dir, res)
	sent, skipped, tried, failed := map[string]bool{}, map[string]bool{}, 0, 0
	cleanupRefused := false
	wasFailing := round.isFailing()
	for _, name := range res.NotAtDestination {
		if ctx.Err() != nil || tried >= resendPerCycle {
			break
		}
		if _, err := os.Stat(filepath.Join(t.dir, name, baseline.SuccessMarker)); err != nil {
			continue
		}
		// Sent before, taken by S3, and refused again since (#2696): S3
		// accepts the upload and refuses the read, so sending it again
		// changes nothing. It stays listed, for the page.
		if slices.Contains(res.ReadRefused, name) {
			continue
		}
		// Its own wait is not over: the others are still sent.
		if round.waiting(name) {
			continue
		}
		err := resendSnapshotFn(ctx, t.dir, t.s3, name)
		if errors.Is(err, errPastS3Age) {
			// Not sent, and not counted against the bound; it stays in the
			// record, since it stays on this disk without a copy in S3.
			continue
		}
		if errors.Is(err, errNotResent) {
			// Left out for now (held, being sent, or in a folder the S3
			// cleanup is removing): not a send, not counted against the
			// bound, and not listed as missing.
			skipped[name] = true
			continue
		}
		tried++
		if errors.Is(err, errResendCleanupRefused) {
			cleanupRefused = true
		}
		if err != nil {
			failed++
			own := failedOnItsOwnFile(err, t.dir)
			round.sendFailed(name, own)
			// Said once when the sending starts to fail, not at every
			// attempt of a failure that goes on.
			switch {
			case wasFailing || failed > 1:
				slog.Debug("snapshot cleanup: a local snapshot the destination lacks could not be sent again",
					"dir", t.dir, "snapshot", name, "destination", t.s3, "error", err)
			case own:
				slog.Warn("snapshot cleanup: a local snapshot the destination lacks could not be sent again; the snapshots stay on this disk, and this one is tried again in an hour, while the others are still sent",
					"dir", t.dir, "snapshot", name, "destination", t.s3, "error", err)
			default:
				slog.Warn("snapshot cleanup: a local snapshot the destination lacks could not be sent again; the snapshots stay on this disk, and sending them is tried again in an hour, not after every snapshot",
					"dir", t.dir, "snapshot", name, "destination", t.s3, "error", err)
			}
			continue
		}
		sent[name] = true
		// Sending a snapshot S3 could not be asked about may succeed and
		// change nothing (it refuses the read, #2696), so it waits like a
		// failed send: at most one such send per snapshot an hour.
		round.sendWorked(name, slices.Contains(res.NotAsked, name))
		// The evidence a later refusal is about the read (#2696).
		if err := baseline.MarkResent(t.dir, name, time.Now()); err != nil {
			slog.Warn("snapshot cleanup: a snapshot was sent again, and the note saying so could not be written; the hour's wait still bounds the sends",
				"dir", t.dir, "snapshot", name, "error", err)
		}
		slog.Info("snapshot cleanup: sent again a local snapshot the destination lacked", "dir", t.dir, "snapshot", name, "destination", t.s3)
	}
	if round.finished(failed > 0, tried > 0) {
		slog.Info("snapshot cleanup: sending the snapshots the destination lacked works again", "dir", t.dir, "destination", t.s3)
	}
	if tried > 0 {
		round.setCleanupRefused(cleanupRefused)
	}
	w, fw := round.waitsNow()
	noteResending(t, res, sent, skipped, w, fw, round.lastCleanupRefused())
}

// failedOnItsOwnFile reports whether a send failed on a file of the
// snapshot itself, under dir (one that would not open or read), rather than
// at the destination: then that snapshot alone waits (#2691).
func failedOnItsOwnFile(err error, dir string) bool {
	var pe *fs.PathError
	if !errors.As(err, &pe) {
		return false
	}
	rel, rerr := filepath.Rel(filepath.Clean(dir), filepath.Clean(pe.Path))
	return rerr == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// resendBackoff is how long a snapshot's re-send waits after its send
// failed, or after it was sent while S3 could not be asked about it: the
// hourly cleanup's pace.
const resendBackoff = time.Hour

// resendNow is the clock of the re-send rounds, replaced in tests.
var resendNow = time.Now

// resendRound is one folder's re-send state: whether a round runs now,
// whether sending fails, the folder's wait after a failure at the
// destination, and each snapshot's own wait.
type resendRound struct {
	mu      sync.Mutex
	running bool
	failing bool
	// folderUntil: after a send that failed at the destination, no round
	// until then (#2678).
	folderUntil time.Time
	waits       map[string]resendWait
	// cleanupRefused: the last round that sent anything had a send refused
	// for the cleanup question (errResendCleanupRefused, #2701), for the page.
	cleanupRefused bool
}

// resendWait is one snapshot's wait before it is sent again (#2691).
type resendWait struct {
	until time.Time
	// forAnswer: it was sent while S3 could not be asked about it (#2696),
	// not a send that failed on its own file.
	forAnswer bool
}

var (
	resendRoundsMu sync.Mutex
	resendRounds   = map[string]*resendRound{}
)

func resendRoundFor(dir string) *resendRound {
	key := console.CanonicalDir(dir)
	resendRoundsMu.Lock()
	defer resendRoundsMu.Unlock()
	if resendRounds[key] == nil {
		resendRounds[key] = &resendRound{}
	}
	return resendRounds[key]
}

// begin claims the folder's round; false while another runs or the folder's
// wait after a failure at the destination is not over.
func (r *resendRound) begin() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running || resendNow().Before(r.folderUntil) {
		return false
	}
	r.running = true
	return true
}

func (r *resendRound) end() {
	r.mu.Lock()
	r.running = false
	r.mu.Unlock()
}

func (r *resendRound) isFailing() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failing
}

// forget drops the waits that no longer apply: a snapshot no longer on this
// disk; and, once its wait is over, one sent while S3 could not be asked
// about it, or one the prune no longer lists. A wait is NOT dropped for a
// snapshot that is only missing from this cycle's list (a reader pinned it,
// or the destination did not answer for it, #2658): the next cleanup would
// send it again before its hour. A failed send stays noted after its wait,
// until the snapshot is sent or goes: the folder is still failing while one
// is.
func (r *resendRound) forget(dir string, res baseline.PruneResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := resendNow()
	for name, w := range r.waits {
		_, serr := os.Stat(filepath.Join(dir, name))
		gone := errors.Is(serr, fs.ErrNotExist)
		over := !now.Before(w.until)
		if gone || over && (w.forAnswer || !slices.Contains(res.NotAtDestination, name)) {
			delete(r.waits, name)
		}
	}
}

// waiting reports whether name's own wait is not over.
func (r *resendRound) waiting(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.waits[name]
	return ok && resendNow().Before(w.until)
}

// sendFailed starts the wait after a failed send: name's when it failed on
// its own file, the folder's otherwise.
func (r *resendRound) sendFailed(name string, own bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	until := resendNow().Add(resendBackoff)
	if !own {
		r.folderUntil = until
		return
	}
	if r.waits == nil {
		r.waits = map[string]resendWait{}
	}
	r.waits[name] = resendWait{until: until}
}

// sendWorked records a send that went through: a snapshot S3 could not be
// asked about waits the hour all the same (#2696); any other has no wait.
func (r *resendRound) sendWorked(name string, notAsked bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !notAsked {
		delete(r.waits, name)
		return
	}
	if r.waits == nil {
		r.waits = map[string]resendWait{}
	}
	r.waits[name] = resendWait{until: resendNow().Add(resendBackoff), forAnswer: true}
}

// finished records how the round went, and reports whether sending just
// started to work again after failing: a round that sent without a failure
// while no snapshot is left whose last send failed.
func (r *resendRound) finished(failed, tried bool) (recovered bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case failed:
		r.failing = true
	case tried:
		for _, w := range r.waits {
			if !w.forAnswer {
				return false
			}
		}
		recovered = r.failing
		r.failing = false
		r.folderUntil = time.Time{}
	}
	return recovered
}

// waitsNow returns the snapshots' own waits that are not over, and the
// folder's wait when it is not over (the zero time when none).
func (r *resendRound) waitsNow() (map[string]resendWait, time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := resendNow()
	out := map[string]resendWait{}
	for name, w := range r.waits {
		if now.Before(w.until) {
			out[name] = w
		}
	}
	folder := time.Time{}
	if now.Before(r.folderUntil) {
		folder = r.folderUntil
	}
	return out, folder
}

// noteResending rewrites the folder's record of snapshots the destination
// lacks after a round (sent and skipped are what it did), or with nothing
// done when the round did not start: they are still going to be sent.
func noteResending(t baselinePruneTarget, res baseline.PruneResult, sent, skipped map[string]bool, waits map[string]resendWait, folderUntil time.Time, cleanupRefused bool) {
	if res.DestinationSilent {
		// The destination failed to answer for some snapshots in this pass
		// (#2658), so how many it lacks is not known: the prune left the
		// record of its last full answer in place, and a count worked out
		// from this partial one would shrink it, or remove it, and read as
		// "S3 has them". The ones it did answer for were still sent above.
		return
	}
	var left []string
	for _, name := range res.NotAtDestination {
		if !sent[name] && !skipped[name] {
			left = append(left, name)
		}
	}
	rec := baseline.NotInDestination{At: time.Now().UTC(), Count: res.KeptNotDurable - res.ProbeErrors - len(sent) - len(skipped), Names: left, Resending: true, CleanupQuestionRefused: cleanupRefused}
	for _, name := range left {
		if slices.Contains(res.NotAsked, name) {
			rec.NotAsked = append(rec.NotAsked, name)
		}
		if slices.Contains(res.ReadRefused, name) {
			rec.ReadRefused = append(rec.ReadRefused, name)
		}
	}
	// Each one that waits, and when its wait ends (#2691), so the page says
	// which go at the next cleanup and which later. NextSend, the earliest,
	// only when every one sent again waits: a page that reads NextSend alone
	// (an older build) then says something true of all of them.
	allWait, allForAnswer := true, true
	var earliest time.Time
	for _, name := range left {
		if slices.Contains(res.ReadRefused, name) {
			continue // not sent again: no wait to say
		}
		w, ok := waits[name]
		if !folderUntil.IsZero() && (!ok || w.until.Before(folderUntil)) {
			// The folder waits after a failure at the destination: so does
			// every one of its snapshots.
			w, ok = resendWait{until: folderUntil}, true
		}
		if !ok {
			allWait = false
			continue
		}
		rec.Waiting = append(rec.Waiting, baseline.SendWait{Name: name, Until: w.until.UTC(), ForAnswer: w.forAnswer})
		if earliest.IsZero() || w.until.Before(earliest) {
			earliest = w.until
		}
		allForAnswer = allForAnswer && w.forAnswer
	}
	if len(rec.Waiting) > 0 && allWait {
		// The page says when, instead of "at the next cleanup".
		at := earliest.UTC()
		rec.NextSend = &at
		rec.WaitsForAnswer = allForAnswer
	}
	if err := baseline.RewriteNotInDestination(t.dir, rec); err != nil {
		slog.Warn("snapshot cleanup: the record of snapshots not at the destination could not be updated; the page may say an old count until the next cleanup",
			"dir", t.dir, "error", err)
	}
}

// pruneCleanupEvery is the periodic cleanup's interval in force
// (--rotate-interval), for how long a "waiting for a job" record is
// believed. Set by startBaselinePruneLoop; zero reads as one hour.
var pruneCleanupEvery time.Duration

// pruneAfterPublishFn prunes one server's folder to its count right after a
// job published a snapshot into it (#2678), instead of leaving the folder
// over its count until the hourly cleanup. Set by startBaselinePruneLoop, so
// it is nil exactly where that loop does not run; the supervisor's jobs call
// it through baselineSupervisor.pruneAfterPublish. Held in an atomic pointer:
// a job's goroutine reads it while the loop (or a test) may be setting it, so
// a plain variable would be a data race.
var pruneAfterPublishFn atomic.Pointer[func(dir string)]

// setPruneAfterPublish arms (or, with nil, disarms) the prune after a publish.
func setPruneAfterPublish(fn func(dir string)) {
	if fn == nil {
		pruneAfterPublishFn.Store(nil)
		return
	}
	pruneAfterPublishFn.Store(&fn)
}

// loadPruneAfterPublish is the armed prune after a publish, nil when none is.
func loadPruneAfterPublish() func(dir string) {
	if p := pruneAfterPublishFn.Load(); p != nil {
		return *p
	}
	return nil
}

// pruneFolderToCount is the hourly cleanup's own prune, for ONE folder: the
// same plan (prunePlan, so a shared folder, the daemon's own folder and two
// servers on one S3 prefix are left out exactly as there), the same cycle
// (runBaselinePruneCycle: the same lock, records, resends and the silent
// destination guard), narrowed to the targets that are this folder and have
// a count. A folder pruned by age alone has no count to apply and waits for
// the hourly cleanup, which also remains the net under this one. The S3
// cleanup is not run here.
func pruneFolderToCount(ctx context.Context, reg *console.Registry, globalDir, globalS3, retainRaw, dir string,
	pruneFn func(context.Context, baseline.PruneOptions) (baseline.PruneResult, error)) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("snapshot cleanup after a new snapshot panicked; the hourly cleanup still runs", "dir", dir, "panic", r)
		}
	}()
	if reg == nil || strings.TrimSpace(dir) == "" || ctx.Err() != nil {
		return
	}
	retain, on := effectiveRetain(reg, retainRaw)
	if !on {
		retain = 0
	}
	want := console.CanonicalDir(dir)
	var targets []baselinePruneTarget
	for _, t := range prunePlan(reg.List(), globalDir, globalS3, retain) {
		if t.keepNewest > 0 && console.CanonicalDir(t.dir) == want {
			targets = append(targets, t)
		}
	}
	if len(targets) == 0 {
		return
	}
	runBaselinePruneCycle(ctx, targets, retain, pruneFn)
}

// baselineRetainOldWayMsg is what the daemon says once at startup when an age
// retention is set (#2658).
const baselineRetainOldWayMsg = "--baseline-retain (Delete by age) still removes local snapshots by age, and it is the old way: " +
	"each server's own count (Keep by count on the " + console.PageSnapshots + " page) is what bounds its local folder now. " +
	"A server with no count is pruned by this age alone, once S3 has its snapshots; " +
	"on a server with a count a snapshot is removed only when it is past the count and older than this age"

// startBaselinePruneLoop launches a periodic prune of local baseline snapshots
// across every (dir + S3) target — the daemon-global pair plus every registry
// server's per-server baseline dir (#616). Each target is reclaimed only where a
// durable S3 copy exists; a dir with no S3 source is left untouched (its snapshots
// are the only copy — the same invariant rotation enforces with
// PruneLocalAfterUpload && ArchiveS3 != ""). The loop runs on the daemon context
// and stops when it is cancelled; it shares the rotation cadence (baselines change
// far less often than partitions, so this interval is ample). A bad
// --baseline-retain value is a fatal misconfiguration returned BEFORE the
// goroutine starts, so a typo fails the daemon fast rather than spinning.
func startBaselinePruneLoop(ctx context.Context, reg *console.Registry, globalDir, globalS3, retainRaw string, interval time.Duration) error {
	// The FLAG is validated first and still fails the daemon fast: a typo on
	// the command line is a misconfiguration the operator can see and fix
	// there, and swallowing it into "retention off" would turn a typo into a
	// disk that silently never gets reclaimed.
	if retainRaw != "" {
		if _, err := cliutil.ParseRetain(retainRaw); err != nil {
			return fmt.Errorf("--baseline-retain: %w", err)
		}
	}
	// The BOOT gate: with a registry the loop always runs (#1681), because
	// a server's keep-newest count is saved per server and can appear at any
	// time; without one it runs only for a configured age retention. What it
	// removes is decided per cycle: nothing, where no server has a count and
	// no retention is set. pruneLoopStarts is the same expression, so the
	// page's "restart to change" and the listing's retention line follow
	// what actually runs. A saved value this build cannot read has already
	// warned inside effectiveRetain; it leaves the age rule off rather than
	// failing the daemon, because a file edited by hand must never stop
	// capture.
	// Before the gate: the two resend paths ask it even on a daemon whose
	// loop does not start, which then answers "never removed".
	s3PruneCutFn = func(s3URL string, now time.Time) (time.Time, bool) {
		return s3PruneCut(reg, globalS3, retainRaw, s3URL, now)
	}
	bootRetain, _ := effectiveRetain(reg, retainRaw)
	if !pruneLoopStarts(reg, bootRetain) {
		return nil // no registry and no retention — leave baselines untouched
	}
	// After the gate: only a daemon whose cleanup runs prunes after a
	// publish (#2678).
	setPruneAfterPublish(func(dir string) {
		pruneFolderToCount(ctx, reg, globalDir, globalS3, retainRaw, dir, baseline.PruneLocal)
	})
	if bootRetain > 0 && globalDir != "" && globalS3 == "" {
		// The operator pointed retention at a local dir with no durable S3 source;
		// warn once so the global dir not being reclaimed isn't a silent surprise.
		// Per-server registry targets (added at runtime) may still have both.
		slog.Warn("--baseline-retain is set and --baseline-dir is configured but --baseline-s3 is not; the global baseline dir will not be pruned (its snapshots are the only copy)")
	}
	if interval <= 0 {
		interval = time.Hour
	}
	pruneCleanupEvery = interval
	slog.Info("baseline prune loop enabled", "retain", bootRetain, "interval", interval)
	if bootRetain > 0 {
		// Said once, at startup (#2658): the age still prunes, and it is no
		// longer what bounds a server's folder.
		slog.Warn(baselineRetainOldWayMsg, "retain", bootRetain)
	}
	runOnce := func() { baselinePruneSweep(ctx, reg, globalDir, globalS3, retainRaw, baseline.PruneLocal) }
	go func() {
		// One sweep shortly after startup, then on the interval — unless the daemon is
		// already shutting down.
		if ctx.Err() == nil {
			runOnce()
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				runOnce()
			}
		}
	}()
	return nil
}

// consoleOpts carries watch's console-surface settings into upConsoleConfig —
// a struct rather than a growing list of positional string params (it crossed
// six with auth+TLS; nine positionals is how arguments get transposed).
type consoleOpts struct {
	Listen       string
	Token        string
	BaselineDir  string
	BaselineS3   string
	AuthFile     string
	MCPTokenFile string
	// ServersFile is the console server registry path. It reaches
	// upConsoleConfig only so the stack-drift check reports the file this
	// daemon will actually open (#1529); the registry itself is loaded at the
	// call sites, which is why nothing else here reads it.
	ServersFile  string
	TLSCert      string
	TLSKey       string
	AllowedHosts []string
	AllowSetup   bool
	// Family is the family the installation was made for (#3870).
	Family string
	// SQLMemoryLimit is the resolved --sql-memory as DuckDB takes it
	// ("4096MiB"), "" for the default (#2210).
	SQLMemoryLimit string
	// SQLMaxInFlight is the resolved --sql-max-in-flight (#2030).
	SQLMaxInFlight int
	// SQLPortMaxRows is the resolved --sql-port-max-rows.
	SQLPortMaxRows int
	// SQLPortNotice is why nothing answers on the MySQL port in this
	// installation, when that is known (sqlPortOldComposeNotice).
	SQLPortNotice string
	// RouterURL is the resolved --router-url (#2318), "" when none;
	// RouterURLError is why a value given could not be used.
	RouterURL, RouterURLError string
	// RouterToken is the resolved BINTRAIL_CONSOLE_ROUTER_TOKEN.
	RouterToken string
	// PGRouterURL is the resolved --pg-router-url, "" when none;
	// PGRouterURLError is why a value given could not be used.
	PGRouterURL, PGRouterURLError string
	// PGRouterToken is the resolved BINTRAIL_CONSOLE_PG_ROUTER_TOKEN.
	PGRouterToken string
	// MonitoringToken is console.Config.MonitoringToken (monitoring_token.go).
	MonitoringToken string
	// MonitoringTokenProblem is console.Config.MonitoringTokenProblem.
	MonitoringTokenProblem string
	// MonitoringTokenSource is console.Config.MonitoringTokenSource.
	MonitoringTokenSource string
	// HistoryToken, HistoryTokenProblem and HistoryTokenSource are the
	// console.Config fields of the same names (history_token.go).
	HistoryToken, HistoryTokenProblem, HistoryTokenSource string
	// RegistrationToken, RegistrationTokenProblem and RegistrationTokenSource
	// are the console.Config fields of the same names (registration_token.go).
	RegistrationToken, RegistrationTokenProblem, RegistrationTokenSource string
	// FillsCopyMirrors is console.Config.FillsCopyMirrors.
	FillsCopyMirrors bool
	// CopyMirror is console.Config.CopyMirror.
	CopyMirror console.CopyMirrorReporter
}

// upConsoleOpts snapshots the resolved upConsole* globals.
func upConsoleOpts() consoleOpts {
	return consoleOpts{
		// Both watch entry points start the loop that fills the mirrors
		// (startCopyMirrorLoop), and both reach this function; the
		// read-only serve does neither.
		FillsCopyMirrors: true,
		CopyMirror:       copyMirrors,
		Listen:           upConsoleListen,
		Token:            upConsoleToken,
		MonitoringToken:  upMonitoringToken,
		BaselineDir:      upConsoleBaselineDir,
		BaselineS3:       upConsoleBaselineS3,
		AuthFile:         upConsoleAuthFile,
		MCPTokenFile:     upConsoleMCPTokenFile,
		ServersFile:      upConsoleServersFile,
		TLSCert:          upConsoleTLSCert,
		TLSKey:           upConsoleTLSKey,
		AllowedHosts:     upConsoleAllowedHost,
		AllowSetup:       upConsoleAllowSetup,
		Family:           upConsoleFamily,
		SQLMaxInFlight:   upSQLMaxInFlight,
		SQLMemoryLimit:   upSQLMemoryLimit,
		SQLPortMaxRows:   upSQLPortMaxRows,
		SQLPortNotice:    sqlPortOldComposeNotice(os.Getenv("BINTRAIL_COMPOSE_VERSION")),
		RouterURL:        upRouterURL,
		RouterURLError:   upRouterURLError,
		RouterToken:      upRouterToken,
		PGRouterURL:      upPGRouterURL,
		PGRouterURLError: upPGRouterURLError,
		PGRouterToken:    upPGRouterToken,
		// Why a monitoring token that was set is off, and where it was read.
		MonitoringTokenProblem:   upMonTokenProblem,
		MonitoringTokenSource:    upMonTokenSource,
		HistoryToken:             upHistoryToken,
		HistoryTokenProblem:      upHistTokenProblem,
		HistoryTokenSource:       upHistTokenSource,
		RegistrationToken:        upRegToken,
		RegistrationTokenProblem: upRegTokenProblem,
		RegistrationTokenSource:  upRegTokenSource,
	}
}

// upConsoleConfig builds the console configuration for `watch`. It serves
// the Phase 1 surface (events/recover/status) over the live index, plus the
// baseline-gated Reconstruct (Time-travel) surface when a baseline source is
// supplied — still no profile or --no-archive, so the reconstruct gate
// (baselineConfigured in internal/console/server.go, which owns dir-over-s3
// precedence) reduces to baseline presence. Extracted for testability (dbName
// extraction + DSN validation).
// errString renders a possibly-nil error for a wire field.
func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// bootCaptureFilter is the scope THIS daemon's own capture runs with, for the
// uncaptured-tables report (#1802). It is the only place that scope exists:
// the schema snapshot records the SCHEMAS capture reads, nothing anywhere
// records --tables, and a table that filter drops has its events dropped by
// the parser with no counter, no log line and nothing in capture_skips. A
// report that counted the snapshot instead would state full coverage over
// tables nobody is watching.
//
// nil when this daemon runs no capture of its own (source-less): it knows
// nothing then, and the report claims no count rather than guessing. The
// lists are parsed by the same helper the stream parses them with, so the
// two cannot disagree about what is watched.
func bootCaptureFilter() *status.CaptureFilter {
	if upSourceDSN == "" {
		return nil
	}
	return &status.CaptureFilter{
		Known:   true,
		Schemas: cliutil.ParseSchemaList(upSchemas),
		Tables:  cliutil.ParseSchemaList(upTables),
	}
}

func upConsoleConfig(db *sql.DB, indexDSN string, opts consoleOpts, reg *console.Registry) (console.Config, error) {
	return upConsoleConfigFor(db, indexDSN, opts, reg, newSourceFlavorCell(upSourceFlavor))
}

// upConsoleConfigFor is upConsoleConfig with the cell the daemon's own
// capture records its flavor in (mainStreamFlavorHook): the source-ful watch
// passes the one its stream writes, so the boot entry's label and its
// capture status read follow what the source reports.
func upConsoleConfigFor(db *sql.DB, indexDSN string, opts consoleOpts, reg *console.Registry, bootFlavor *sourceFlavorCell) (console.Config, error) {
	cfg, err := mysql.ParseDSN(indexDSN)
	if err != nil {
		return console.Config{}, fmt.Errorf("invalid --index-dsn: %w", err)
	}
	if cfg.DBName == "" {
		return console.Config{}, fmt.Errorf("--index-dsn must include a database name (e.g. user:pass@tcp(host:3306)/binlog_index)")
	}
	// Report a stack whose compose file is behind the images (#1529). Here
	// because both watch entry points reach this function and neither reaches
	// the other, and once per process: it is a startup line, not a monitor.
	composeDriftReporter(indexDSN, opts)
	workingDefault := bootWorkingFolderDefault(reg)
	// GOMAXPROCS, not NumCPU: since Go 1.25 it follows a container's CPU
	// limit, which is the number of cores the workers really share.
	if w := sqlMaxInFlightWarning(opts.SQLMaxInFlight, sqlsandbox.DefaultLimits().Threads, runtime.GOMAXPROCS(0)); w != "" {
		slog.Warn(w)
	}
	if w := sqlMemoryWarning(opts.SQLMemoryLimit, max(opts.SQLMaxInFlight, 1), console.MemoryBudgetBytes(), console.MemoryBudgetWords()); w != "" {
		slog.Warn(w)
	}
	// Only a daemon that captures its own source has a flavor to show.
	var bootSourceFlavor func() string
	if upSourceDSN != "" {
		bootSourceFlavor = bootFlavor.get
	}
	captureReporter := newCaptureStatusReporter(upSourceDSN).withBootFlavor(bootFlavor.get).withBootSSL(bootSourceSSL()).withBootFilters(upSchemas, upTables)
	return console.Config{
		// This process captures, so its registry holds the numbers.
		SeriesGatherer: prometheus.DefaultGatherer,
		DB:             db,
		DBName:         cfg.DBName,
		BootDSN:        indexDSN,
		Listen:         opts.Listen,
		Token:          opts.Token,
		// The read-only monitoring token (monitoring_token.go).
		MonitoringToken:        opts.MonitoringToken,
		MonitoringTokenProblem: opts.MonitoringTokenProblem,
		MonitoringTokenSource:  opts.MonitoringTokenSource,
		// The history token (history_token.go).
		HistoryToken:        opts.HistoryToken,
		HistoryTokenProblem: opts.HistoryTokenProblem,
		HistoryTokenSource:  opts.HistoryTokenSource,
		// The registration token (registration_token.go).
		RegistrationToken:        opts.RegistrationToken,
		RegistrationTokenProblem: opts.RegistrationTokenProblem,
		RegistrationTokenSource:  opts.RegistrationTokenSource,
		// What this daemon's own capture watches (#1802).
		BootCaptureFilter: bootCaptureFilter(),
		// The Overview asks the source whether capture is caught up (#1794).
		// Here because both watch entry points reach this function; the
		// read-only serve does not, and answers unknown.
		CaptureStatus:    captureReporter,
		// Whether each source logs every change (#3547), read as the capture
		// status reads its source.
		SourceLogScope:   newSourceLogScopes(captureReporter.sourceOf),
		BootSourceFlavor: bootSourceFlavor,

		BaselineDir:      opts.BaselineDir,
		BaselineS3:       opts.BaselineS3,
		FillsCopyMirrors: opts.FillsCopyMirrors,
		CopyMirror:       opts.CopyMirror,
		AuthPath:         opts.AuthFile,
		// Lets `bintrail-console server add` and the like reach this daemon
		// with nothing to configure (console.LocalAccess).
		LocalAccessPath: console.LocalAccessPath(opts.AuthFile),
		MCPTokenPath:    opts.MCPTokenFile,
		FlashbackPath:   flashbackFilePath(opts),
		// The MySQL port's certificate, made once beside the port's settings
		// and served by the router (#3257).
		PortCertCreate: true,
		// The SQL memory saved in the web interface (#2210), beside the
		// servers file like the port's setting.
		SQLSettingsPath: sqlSettingsFilePath(opts.ServersFile),
		SQLMemoryFrom:   upSQLMemoryOrigin,
		TLSCert:         opts.TLSCert,
		TLSKey:          opts.TLSKey,
		AllowedHosts:    opts.AllowedHosts,
		// Test connection tries a forwarding account with the port's own
		// client (#2079).
		RouteAccountProbe:  probeRouteAccount,
		RouteAccountGrants: routeAccountGrants,
		// A statement in flight on a connection dropped by an account
		// change is ended on the source too.
		KillSourceThreads: killSourceThreads,
		SQLMaxInFlight:    opts.SQLMaxInFlight,
		// --sql-memory (#2210); "" keeps the sandbox default.
		SQLLimits:        sqlsandbox.Limits{MemoryLimit: opts.SQLMemoryLimit},
		SpatialProbe:     cli.ProbeSpatial,
		SQLPortMaxRows:   opts.SQLPortMaxRows,
		FlashbackNotice:  opts.SQLPortNotice,
		RouterURL:        opts.RouterURL,
		RouterURLError:   opts.RouterURLError,
		RouterToken:      opts.RouterToken,
		PGRouterURL:      opts.PGRouterURL,
		PGRouterURLError: opts.PGRouterURLError,
		PGRouterToken:    opts.PGRouterToken,
		// The daemon's --rotate-* defaults, so GET /api/rotation can report the
		// effective policy (and the console panel prefill it) before the
		// operator saves an override.
		RotationDefaults: console.RotationDefaults{
			Retain:    upRotateRetain,
			Interval:  upRotateInterval,
			AddFuture: upRotateAddFuture,
			// Whether a loop RUNS, as StartLoop decides it: from the saved
			// policy when there is a valid one, else from the flags (#2334).
			Enabled: rotationLoopRuns(reg),
			// The same bit the loop decides on (#2315): an explicit window
			// is what every index rotates on, so the capacity projection
			// and the rotation panel must report it, not the index record.
			Explicit: upRotationCfg.Explicit,
			From:     upStartupFrom,
		},
		// The Snapshots page's read-only rows (#1582):
		// what this daemon was told, verbatim, each under the exact flag or
		// env name the page shows beside it. Values, not re-derivations — the
		// page's whole job is saying where the effective value came from.
		BackupSettingsDefaults: console.BackupSettingsDefaults{
			From:           upStartupFrom,
			BaselineRetain: upConsoleBaselineRetain,
			RefreshEvery:   upBaselineRefreshEvery,
			LockMode:       bootLockModeReport(),
			LockModeErr:    errString(upConsoleBaselineLockModeErr),
			TriggerOn:      upConsoleBaselineTrigger,
			StagingDir:     upBaselineStageDir,
			// What is in force when that is empty and nothing is saved
			// (#2255): worked out from the host, so the page cannot know it.
			StagingDirDefault:         workingDefault.Dir,
			StagingDirDefaultWhy:      workingDefault.Why,
			StagingDirDefaultInMemory: workingDefault.InMemory,
			VerifyInterval:            upVerifyInterval,
			VerifyTables:              upVerifyTables,
			// Which of those rows THIS daemon applies without a restart
			// (#1682). Computed from the same expressions that gate the
			// consumers below — the caveat BaselineRefreshDefaults already
			// carries: gate and report must move together, or the page
			// promises a live edit the daemon never picks up.
			Live: backupSettingsLive(
				pruneLoopRuns(reg),
				verifyLoopRuns(),
				upConsoleBaselineTrigger || upBaselineRefreshEvery != "",
			),
		},
		// The loop that applies each server's keep-newest count (#1681):
		// the listing reports a retention only where this is true.
		LocalPruneLoop: pruneLoopRuns(reg),
		// watch takes the snapshots, so it creates their folders (#1681);
		// the read-only serve does not set this and only checks them.
		MayCreateFolders: true,
		BaselineRefreshDefaults: console.BaselineRefreshDefaults{
			CarryForwardUnchanged: upBaselineCarryForward,
			// Enabled is the OR because the restore consumes this setting too
			// and is wired off the supervisor, which --baseline-trigger alone
			// creates. Scheduled is the narrower interval-only fact. The two
			// must be computed from the same expressions that gate the two
			// consumers in runWatch, or the panel drifts from the daemon.
			Enabled:   upBaselineRefreshEvery != "" || upConsoleBaselineTrigger,
			Scheduled: upBaselineRefreshEvery != "",
			// The other half of "what happens to a table that did not
			// change": with deltas on, its previous file is linked forward
			// whatever the flag above says.
			TableDeltas: upBaselineTableDeltas,
			// The rule the refresh ends chains of table deltas by, so the
			// rotation form refuses a retention on the same line (#2959).
			// Only where a supervisor updates copies at all: the same
			// expression as Enabled above. Without one no schedule runs, and
			// the form must not refuse over updates nobody makes.
			MinRetainForTableDeltas: minRetainIfRefreshing(upBaselineRefreshEvery != "" || upConsoleBaselineTrigger),
			TableDeltaMaxAge:        reconstruct.TableDeltaMaxAge,
			RefreshEvery:            refreshEveryOrZero(upBaselineRefreshEvery),
			RefreshEveryRaw:         strings.TrimSpace(upBaselineRefreshEvery),
		},
		AllowSetup: opts.AllowSetup,
		Family:     opts.Family,
		// watch's spelling of the flags the bind refusal quotes.
		TokenFlag:      "--console-token",
		AllowSetupFlag: "--console-allow-setup",
		Version:        appVersion,
		// MonitorCtrl (the control-plane supervisor) is wired by the caller —
		// runUpStreamWithConsole / runUpConsoleOnly — because it needs the
		// registry and the daemon lifecycle context, which this config builder
		// doesn't have.
	}, nil
}

// archiveStagingDir resolves the local staging base for S3 archive uploads
// (--archive-staging-dir / BINTRAIL_CONSOLE_ARCHIVE_STAGING). A lost staging
// dir self-heals: an un-uploaded partition is never dropped, so the next cycle
// re-archives it from the still-present partition. Default: a temp subdir.
func archiveStagingDir() string {
	if upArchiveStageDir != "" {
		return upArchiveStageDir
	}
	return filepath.Join(os.TempDir(), "bintrail-archive-staging")
}

// bootRole says whether the main stream writes the boot index: a source-ful
// `watch` streams into it, a source-less one leaves it idle, and rotation
// logs an idle, empty boot index as housekeeping rather than freed space
// (#1715). A named type so the call sites read as a role, not a bare bool
// (an untyped literal still converts; the wiring test pins which runner
// passes which).
type bootRole bool

const (
	bootStreamed bootRole = true
	bootIdle     bootRole = false
)

// rotateTargets assembles the built-in rotation's per-cycle targets: the boot
// index (drop-only — the ephemeral default entry has no registry archive
// config; NoWriter when idle, #1715) plus every supervised source. A source
// whose registry entry carries
// an Archive S3 bucket archives-then-drops to it, but ONLY once its bintrail_id
// is resolved (read from stream_state) — until then it rotates drop-only and
// the engine's protect-unarchived guard keeps it from losing data.
func rotateTargets(bootDSN string, boot bootRole, sup *monitorSupervisor, reg *console.Registry, stagingBase string) []rotation.RotateTarget {
	targets := []rotation.RotateTarget{{DSN: bootDSN, NoWriter: boot == bootIdle}}
	for _, j := range sup.ActiveJobs() {
		t := rotation.RotateTarget{DSN: j.IndexDSN}
		if entry, ok := reg.Get(j.EntryID); ok && entry.ArchiveS3 != "" {
			id, err := resolveBintrailIDFunc(j.IndexDSN)
			switch {
			case err != nil:
				// A real DB error reading stream_state must not masquerade as
				// "identity not yet resolved": that would let a permanently
				// stalled archive (bad perms, unreachable index) rotate drop-only
				// forever with only a Debug line. Surface it at Warn so an
				// operator can tell archiving stalled from archiving being off.
				slog.Warn("archive-to-S3 configured but reading the source's bintrail_id failed; rotating drop-only this cycle",
					"entry", j.EntryID, "error", err)
			case id == "":
				slog.Debug("archive-to-S3 configured but the source's bintrail_id is not yet resolved; rotating drop-only this cycle", "entry", j.EntryID)
			default:
				t.ArchiveS3 = entry.ArchiveS3
				t.ArchiveDir = filepath.Join(stagingBase, j.EntryID)
				t.BintrailID = id
				t.ArchiveCompression = "zstd"
				t.EarlyArchive = upRotateEarlyArchive
			}
		}
		targets = append(targets, t)
	}
	return targets
}

// rotationSettingsProvider returns the live built-in-rotation settings: the
// console-saved global policy (registry envelope) when present and valid, else
// the daemon's --rotate-* flag/env defaults (upRotationCfg). StartLoop reads it
// fresh each cycle, so an edit from the console applies on the next tick without
// a restart. A saved policy that fails to parse — a bad hand-edit of the file —
// falls back to the defaults with a warning rather than silently disabling
// rotation. The boot-index/per-source targets are unaffected: this governs the
// daemon-global retain/interval/add-future only (the loop is one shared ticker).
// invalidRotationWarned remembers which invalid saved policies this process
// has already warned about.
var invalidRotationWarned sync.Map

func rotationSettingsProvider(reg *console.Registry) func() rotation.Settings {
	return func() rotation.Settings {
		if rc, ok := reg.Rotation(); ok {
			s, err := rotation.ParseSettings(rc.Retain, rc.Interval, rc.AddFuture, true)
			if err == nil && s.Enabled {
				return s
			}
			if err == nil {
				// ParseSettings answers Enabled=false only for a retain of
				// "off"/"0"/"": the console refuses to save one, so this is a
				// hand edit. Name it rather than logging error=<nil>.
				err = fmt.Errorf("retain %q turns rotation off, which only --rotate-retain can do", rc.Retain)
			}
			// Once per distinct saved value: the provider is read by every
			// rotation cycle AND every Checks report, and a warning repeated
			// on each teaches the operator to stop reading the log.
			if _, seen := invalidRotationWarned.LoadOrStore(fmt.Sprintf("%s|%s|%d", rc.Retain, rc.Interval, rc.AddFuture), struct{}{}); !seen {
				slog.Warn("built-in rotation: ignoring the invalid policy saved in the web interface; using daemon defaults", "error", err)
			}
		}
		return upRotationCfg
	}
}

// minRetainIfRefreshing is the rule the rotation form refuses by, or nil in a
// daemon that updates no copy.
func minRetainIfRefreshing(refreshing bool) func(time.Duration) (must, comfortable time.Duration, ok bool) {
	if !refreshing {
		return nil
	}
	return minRetainForTableDeltas
}

// refreshEveryOrZero is --baseline-refresh-interval as a duration, zero when
// it is not set or does not parse (startBaselineRefreshLoop refuses that one
// by name; this is only what the web interface is told).
func refreshEveryOrZero(raw string) time.Duration {
	if strings.TrimSpace(raw) == "" {
		return 0
	}
	d, err := cliutil.ParseInterval(strings.TrimSpace(raw))
	if err != nil {
		return 0
	}
	return max(d, 0)
}

// resolveBintrailIDFunc is the seam tests stub to avoid a real DB.
var resolveBintrailIDFunc = resolveBintrailID

// resolveBintrailID reads a source's resolved server identity from its index
// stream_state — the UUID archives are partitioned under (bintrail_id=<uuid>).
// Returns ("", nil) when the stream has not resolved its identity yet (no
// stream_state row, or a NULL/empty bintrail_id) — archiving waits a cycle.
// Returns ("", err) on a genuine failure (connect or query error) so the caller
// can distinguish a transient/persistent fault from "not yet resolved" and log
// it loudly rather than letting a stalled archive look like a normal wait.
func resolveBintrailID(indexDSN string) (string, error) {
	db, err := config.Connect(indexDSN)
	if err != nil {
		return "", fmt.Errorf("connect: %w", err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var id sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT bintrail_id FROM stream_state WHERE id = 1").Scan(&id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil // no checkpoint row yet — identity not resolved, not a fault
		}
		return "", fmt.Errorf("read stream_state: %w", err)
	}
	return id.String, nil
}

// pruneLoopRuns and verifyLoopRuns mirror the boot gates of the two loops
// whose settings this daemon can re-read. They exist so the page's per-row
// "restart to change" is decided by the same condition that decides whether
// the goroutine exists — a loop that never started cannot pick anything up,
// and saying otherwise would be the one lie this page cannot afford.
func pruneLoopRuns(reg *console.Registry) bool {
	d, _ := effectiveRetain(reg, upConsoleBaselineRetain)
	return pruneLoopStarts(reg, d)
}

// pruneLoopStarts is startBaselinePruneLoop's gate: a registry (servers carry
// their own keep-newest counts, #1681) or an age retention.
func pruneLoopStarts(reg *console.Registry, retain time.Duration) bool {
	return reg != nil || retain > 0
}

func verifyLoopRuns() bool {
	if upVerifyInterval == "" {
		return false
	}
	d, err := cliutil.ParseRetain(upVerifyInterval)
	return err == nil && d > 0
}

// baselinePruneSweep is ONE prune cycle. A named function rather than a
// closure inside the loop so the wiring is testable: the thing that must hold
// is that the retention is resolved HERE, per cycle, and not captured when the
// goroutine started (#1682) — a closure over a parsed duration was exactly the
// shape that made the setting inert.
func baselinePruneSweep(ctx context.Context, reg *console.Registry, globalDir, globalS3, retainRaw string,
	pruneFn func(context.Context, baseline.PruneOptions) (baseline.PruneResult, error)) {
	// Recover-guard the cycle: a panic in PruneLocal (live S3 calls, fs walks)
	// must NEVER take down the daemon's primary forensic capture — this
	// optional disk-reclaim feature shares the process with the stream.
	// Mirrors rotation.StartLoop's guard (internal/rotation).
	defer func() {
		if r := recover(); r != nil {
			slog.Error("baseline prune cycle panicked; retention continues next tick", "panic", r)
		}
	}()
	// Re-read per cycle: a retention saved from the interface bounds the very
	// next sweep instead of waiting for a restart. A value saved as empty
	// stops pruning, which is a real answer — and why this reads the flag
	// rather than treating a zero duration as "unset".
	retain, on := effectiveRetain(reg, retainRaw)
	if !on {
		retain = 0
	}
	var entries []console.ServerEntry
	if reg != nil {
		entries = reg.List()
	}
	if retain > 0 {
		// A per-server local baseline dir with no S3 prefix and no count is
		// the only copy — skipped, but warn (matching the global/CLI signal)
		// so its unbounded growth isn't silent.
		for _, e := range entries {
			if e.BaselineDir != "" && e.BaselineS3 == "" && e.LocalKeepNewest <= 0 {
				slog.Warn("baseline-retain: server has a local baseline dir, no S3 prefix and no number of snapshots to keep; its baselines are the only copy and will not be pruned",
					"server", e.Name, "dir", e.BaselineDir)
			}
		}
	}
	// A folder with a count prunes to it whether or not an age retention is
	// set (#1681, and with an S3 destination since #2658); a set one still
	// protects younger snapshots.
	warnAgeSharedS3(entries, globalDir, globalS3, retain)
	runBaselinePruneCycle(ctx, prunePlan(entries, globalDir, globalS3, retain), retain, pruneFn)
	// After the local prune, never before it: that one removes a local
	// snapshot only while its copy is in S3 (#2596).
	runS3PruneCycle(ctx, entries, globalS3, retain, time.Now())
}

// baselineCompressFromEnv reads BINTRAIL_CONSOLE_BASELINE_COMPRESS: a value
// strconv.ParseBool takes (1, true, 0, false, ...), unset is off. Any other
// value is said in the log and leaves compression off; both ways make a
// correct snapshot, so a typo does not stop one.
func baselineCompressFromEnv() bool {
	v := strings.TrimSpace(os.Getenv("BINTRAIL_CONSOLE_BASELINE_COMPRESS"))
	if v == "" {
		return false
	}
	on, err := strconv.ParseBool(v)
	if err != nil {
		slog.Warn("console: BINTRAIL_CONSOLE_BASELINE_COMPRESS is not 1, true, 0 or false; MySQL snapshots read without compression",
			"value", v)
		return false
	}
	return on
}

// resolveBaselineLockModeEnv reads BINTRAIL_CONSOLE_BASELINE_LOCK_MODE. Empty
// is unset: the automatic mode (#1986), which the Compose file relies on by
// passing an empty value when BASELINE_LOCK_MODE is not in .env.
func resolveBaselineLockModeEnv() {
	// Lock mode defaults to point-consistent (baseline.DefaultLockMode). The
	// pre-#1377 BINTRAIL_CONSOLE_BASELINE_POINT_CONSISTENT opt-in is gone: it
	// selected what is now the default, so an operator who set it keeps the
	// behaviour they asked for and needs no migration. Only this variable can
	// select a WEAKER mode — a snapshot that can be torn has to be asked for.
	// All three, so a second read (tests call this repeatedly) cannot keep
	// an earlier run's mode or refusal.
	upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr = baseline.DefaultLockMode, false, nil
	if v := os.Getenv("BINTRAIL_CONSOLE_BASELINE_LOCK_MODE"); v != "" {
		m, err := baseline.ParseLockMode(v)
		if err != nil {
			// Refuse BASELINES, not the daemon. Under `watch` this process is
			// also the capture plane, so failing startup over a baseline
			// setting would turn a typo into permanently lost events — the
			// same trap that made a refresh-only daemon refuse to boot. The
			// error is carried to the baseline supervisor, which returns it
			// from every Trigger, so it lands in baseline status where the
			// operator is looking.
			upConsoleBaselineLockModeErr = fmt.Errorf("BINTRAIL_CONSOLE_BASELINE_LOCK_MODE: %w", err)
			slog.Error("console: MySQL baseline DUMPS disabled by an invalid lock mode; capture and the periodic refresh are unaffected",
				"error", upConsoleBaselineLockModeErr)
		} else {
			upConsoleBaselineLockMode = m
			upConsoleBaselineLockModeSet = true
		}
	}
}

// bootLockModeReport is the lock mode the settings API reports as the startup
// value: what the variable set, or "" when it is unset, which is the automatic
// mode (#1986). Reporting the internal default (ftwrl) there would say every
// dump runs ftwrl while an RDS host's run lock-all.
func bootLockModeReport() string {
	if !upConsoleBaselineLockModeSet {
		return ""
	}
	return string(upConsoleBaselineLockMode)
}

// bootSourceSSL is the TLS of the daemon's own capture, from --ssl-*: the
// boot server's console checks connect with it too.
func bootSourceSSL() config.SSL {
	return config.SSL{Mode: upSSLMode, CA: upSSLCA, Cert: upSSLCert, Key: upSSLKey}
}

// sqlMaxInFlightWarning says, once at startup, when the SQL statements
// allowed at once can take more threads than the host has cores (#2030).
// Not a refusal: the operator may know the host better (statements that
// rarely overlap). Only for a cap the operator raised: the default on a small
// host would otherwise warn at every boot about a choice nobody made. Empty
// when the cap fits.
func sqlMaxInFlightWarning(maxInFlight, threadsEach, cores int) string {
	if maxInFlight <= sqlsandbox.DefaultMaxInFlight || maxInFlight*threadsEach <= cores {
		return ""
	}
	return fmt.Sprintf("--sql-max-in-flight %d: %d statements at once can take %d threads on a host with %d cores, and they share them with capture; capture may fall behind while they run",
		maxInFlight, maxInFlight, maxInFlight*threadsEach, cores)
}

// resolveSQLMemory sets upSQLMemoryLimit from --sql-memory or, when the flag
// is not given, BINTRAIL_CONSOLE_SQL_MEMORY (#2210). Called with
// resolveSQLMaxInFlight, before the daemon waits for its index, so a typo
// fails at once.
func resolveSQLMemory(cmd *cobra.Command) error {
	limit, err := sqlMemoryFrom(cmd)
	if err != nil {
		return err
	}
	upSQLMemoryLimit = limit
	upSQLMemoryOrigin = sqlMemoryOrigin(cmd)
	upStartupFrom = startupOrigins(cmd)
	return nil
}

// upSQLMemoryOrigin is sqlMemoryOrigin for watch, set by resolveSQLMemory.
var upSQLMemoryOrigin string

// snapshotRetainFlag is watch's flag for how long local snapshots are kept,
// named once for its definition, its env fallback and its origin.
const snapshotRetainFlag = "baseline-retain"

// upStartupFrom says, per setting the web interface can also save (index
// rotation and the daemon's backup settings), where the value watch started
// with came from (#2671): the web interface names it beside a saved value
// that overrides it, and where it shows the value in force. Keyed by the
// console's names: the rotation's "retain", "interval", "add_future", and the
// console.BackupSetting* keys. Set by resolveSQLMemory, with the flags.
var upStartupFrom map[string]string

// flagOrigin is where a flag's value came from: the flag on the command
// line, or where its variable was set (cli.Origin). "" when neither: the
// built-in default. A flag given the same value as its variable is said to
// come from the variable, which is where it can be changed either way.
func flagOrigin(cmd *cobra.Command, flag, env string) string {
	if env != "" {
		if from := cli.Origin(env); from != "" {
			if f := cmd.Flags().Lookup(flag); f == nil || !f.Changed || f.Value.String() == os.Getenv(env) {
				return from
			}
		}
	}
	if f := cmd.Flags().Lookup(flag); f != nil && f.Changed {
		return "--" + flag
	}
	return ""
}

// startupOrigins is upStartupFrom for cmd.
func startupOrigins(cmd *cobra.Command) map[string]string {
	out := map[string]string{}
	add := func(key, from string) {
		if from != "" {
			out[key] = from
		}
	}
	add("retain", flagOrigin(cmd, "rotate-retain", "BINTRAIL_ROTATE_RETAIN"))
	add("interval", flagOrigin(cmd, "rotate-interval", "BINTRAIL_ROTATE_INTERVAL"))
	add("add_future", flagOrigin(cmd, "rotate-add-future", "BINTRAIL_ROTATE_ADD_FUTURE"))
	add(console.BackupSettingBaselineRetain, flagOrigin(cmd, snapshotRetainFlag, "BINTRAIL_CONSOLE_BASELINE_RETAIN"))
	add(console.BackupSettingLockMode, cli.Origin("BINTRAIL_CONSOLE_BASELINE_LOCK_MODE"))
	add(console.BackupSettingStagingDir, cli.Origin("BINTRAIL_CONSOLE_BASELINE_STAGING"))
	add(console.BackupSettingVerifyTables, flagOrigin(cmd, "verify-tables", "BINTRAIL_CONSOLE_VERIFY_TABLES"))
	return out
}

// sqlMemoryOrigin says where sqlMemoryFrom took the memory from, for the
// web interface's lock (#2671), when that is a line of the option file or an
// env file. "" for the flag and for the environment, which the lock already
// names in its own words.
func sqlMemoryOrigin(cmd *cobra.Command) string {
	if cmd.Flags().Changed("sql-memory") {
		return ""
	}
	return cli.PreciseOrigin("BINTRAIL_CONSOLE_SQL_MEMORY")
}

// sqlMemoryFrom is --sql-memory on cmd or, when not given,
// BINTRAIL_CONSOLE_SQL_MEMORY, as DuckDB takes it: in MiB, because its "GB"
// is decimal and ours (and the operator's) binary. "" when neither is set,
// and then the web interface's saved value or the default applies. watch and
// serve both run SQL on the copy, so both read it. The web interface reads a
// value with the same console.ParseSQLMemory, so both accept the same text.
func sqlMemoryFrom(cmd *cobra.Command) (string, error) {
	raw, name := "", "--sql-memory"
	if cmd.Flags().Changed("sql-memory") {
		raw, _ = cmd.Flags().GetString("sql-memory")
	} else {
		raw, name = strings.TrimSpace(os.Getenv("BINTRAIL_CONSOLE_SQL_MEMORY")), "BINTRAIL_CONSOLE_SQL_MEMORY"
		if raw == "" {
			return "", nil
		}
	}
	mib, err := console.ParseSQLMemory(raw)
	if err != nil {
		return "", fmt.Errorf("%s=%q: want a size of at least 512MB, e.g. 4GB (the memory each SQL statement on the copy may use; the default is 2GB)",
			name, raw)
	}
	return fmt.Sprintf("%dMiB", mib), nil
}

// sqlMemoryWarning says, once at startup, when the statements allowed at
// once can take more memory together than the host has (#2210). Not a
// refusal, as with the threads: statements rarely all run to the cap. Only
// for a memory the operator set here; a value saved in the web interface is
// warned about by the console when it loads it. Empty when it fits or the
// host is unknown. hostBytes is the process's budget (the host's memory, or
// its share, #2513) and words says where it came from
// (console.MemoryBudgetWords), so the line blames the setting that cut it.
func sqlMemoryWarning(memoryLimit string, maxInFlight int, hostBytes uint64, words string) string {
	if memoryLimit == "" {
		return ""
	}
	total, over := console.SQLMemoryOverHost(memoryLimit, maxInFlight, hostBytes)
	if !over {
		return ""
	}
	each, _ := cliutil.ParseByteSize(memoryLimit)
	if words == "" {
		words = "the memory this process plans with"
	}
	return fmt.Sprintf("--sql-memory %d MiB: %d statements at once can take %d MiB, more than %s (%d MiB), which capture shares; a statement may be killed by the kernel instead of refused",
		each>>20, maxInFlight, total, words, hostBytes>>20)
}

// resolveSQLMaxInFlight sets upSQLMaxInFlight from --sql-max-in-flight or,
// when the flag is not given, BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT (#2030).
// Called before the daemon waits for its index, so a typo fails at once: a
// cap below 1 would refuse every statement, and falling back to the default
// would hide the mistake.
func resolveSQLMaxInFlight(cmd *cobra.Command) error {
	if !cmd.Flags().Changed("sql-max-in-flight") {
		if v := strings.TrimSpace(os.Getenv("BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT")); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				return fmt.Errorf("BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT=%q: want a whole number of at least 1 (how many SQL statements run at once; the default is %d)", v, sqlsandbox.DefaultMaxInFlight)
			}
			upSQLMaxInFlight = n
		}
	} else if upSQLMaxInFlight < 1 {
		return fmt.Errorf("--sql-max-in-flight %d: want at least 1 (how many SQL statements run at once; the default is %d)", upSQLMaxInFlight, sqlsandbox.DefaultMaxInFlight)
	}
	return nil
}

// resolveRouterURL sets upRouterURL from --router-url or, when the flag is
// not given, BINTRAIL_CONSOLE_ROUTER_URL, as the address asked (with its
// /status path). A value that cannot be an address does NOT fail the start:
// this process captures, and the address only feeds one panel of the web
// interface. It is warned about here and kept in upRouterURLError, which the
// panel shows in place of the numbers.
func resolveRouterURL(cmd *cobra.Command, warn io.Writer) {
	raw, from := upRouterURL, "--router-url"
	if !cmd.Flags().Changed("router-url") {
		raw, from = os.Getenv("BINTRAIL_CONSOLE_ROUTER_URL"), "BINTRAIL_CONSOLE_ROUTER_URL"
	}
	resolved, err := console.ParseRouterURLs(raw)
	upRouterURL, upRouterURLError = resolved, ""
	if err != nil {
		upRouterURLError = from + ": " + err.Error()
		fmt.Fprintf(warn, "WARNING: %s. The web interface will show no numbers of the router until this is corrected; everything else starts as usual.\n", upRouterURLError)
	}
	// The token for its /status (#3637). One that cannot be read is said,
	// and none is sent: the router then answers 401 or 403, which the page
	// shows with what to set.
	tok, err := readConsoleRouterToken()
	upRouterToken = tok
	if err != nil {
		fmt.Fprintf(warn, "WARNING: %v. The web interface sends the MySQL router no token; everything else starts as usual.\n", err)
	}
}

// resolvePGRouterURL is resolveRouterURL for --pg-router-url: an address
// that cannot be used is warned about and kept in upPGRouterURLError, which
// the PostgreSQL servers' Snapshots page shows in place of their mode.
func resolvePGRouterURL(cmd *cobra.Command, warn io.Writer) {
	raw, from := upPGRouterURL, "--pg-router-url"
	if !cmd.Flags().Changed("pg-router-url") {
		raw, from = os.Getenv("BINTRAIL_CONSOLE_PG_ROUTER_URL"), "BINTRAIL_CONSOLE_PG_ROUTER_URL"
	}
	resolved, err := console.ParseRouterURLs(raw)
	upPGRouterURL, upPGRouterURLError = resolved, ""
	if err != nil {
		upPGRouterURLError = from + ": " + err.Error()
		fmt.Fprintf(warn, "WARNING: %s. The web interface will not show which mode the PostgreSQL router answers each server in until this is corrected; everything else starts as usual.\n", upPGRouterURLError)
	}
	// The token for its /status (#3585). One that cannot be read is said,
	// and none is sent: the router then answers 401 or 403, which the page
	// shows with what to set.
	tok, err := readConsolePGRouterToken()
	upPGRouterToken = tok
	if err != nil {
		fmt.Fprintf(warn, "WARNING: %v. The web interface sends the PostgreSQL router no token; everything else starts as usual.\n", err)
	}
}

// flashbackFilePath is where the web interface saves the MySQL port's setting
// (#2101): beside the servers file. That file's directory is the one place
// every working installation already keeps across restarts (the compose stack
// points it into its state volume), so the setting needs no path of its own.
func flashbackFilePath(opts consoleOpts) string {
	servers := opts.ServersFile
	if servers == "" {
		servers = console.DefaultRegistryPath()
	}
	return filepath.Join(filepath.Dir(servers), console.FlashbackFileName)
}

// sqlSettingsFilePath is where the web interface saves the SQL memory
// (#2210): beside the servers file, for the same reason as flashbackFilePath.
// serve and watch both use it.
func sqlSettingsFilePath(serversFile string) string {
	if serversFile == "" {
		serversFile = console.DefaultRegistryPath()
	}
	return filepath.Join(filepath.Dir(serversFile), console.SQLSettingsFileName)
}

// autoServerID derives the replication server-id when --server-id was not
// given: from the source connection AND this installation's index, so a
// second installation capturing the same source gets another id.
func autoServerID(ctx context.Context, w io.Writer) (uint32, error) {
	return installid.AutoDerive(ctx, w, upSourceDSN, upIndexDSN)
}

// wireSQLChainLine hands the refresh the console's live fold line (#2210,
// console.Server.SQLFoldLine), so a table's chain ends at half of it, and
// its refusal line (console.Server.SQLChainLimit), half of which is where
// the chain of a table read through its resolved pair ends (#2261). Both
// watch entry points call it right after the console exists, before either
// starts serving.
func wireSQLChainLine(sup *baselineSupervisor, srv *console.Server) {
	if sup != nil && srv != nil {
		// A new server's default snapshot schedule starts at its first
		// snapshot (console.Server.ActivateDefaultSchedule).
		onSnapshot := srv.ActivateDefaultSchedule
		sup.onSnapshot.Store(&onSnapshot)
		line, limit := srv.SQLFoldLine, srv.SQLChainLimit
		sup.sqlChainLine.Store(&line)
		sup.sqlChainLimit.Store(&limit)
	}
}

// setCleanupRefused records whether the round that just ended had a send refused
// because S3 refused the cleanup question (#2701).
func (r *resendRound) setCleanupRefused(v bool) {
	r.mu.Lock()
	r.cleanupRefused = v
	r.mu.Unlock()
}

// lastCleanupRefused is that, for the record the page reads.
func (r *resendRound) lastCleanupRefused() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cleanupRefused
}

// tableNameList splits a comma-separated list of "schema.table" names,
// dropping the empty ones and the spaces around each.
func tableNameList(raw string) []string {
	var out []string
	for _, t := range strings.Split(raw, ",") {
		if t = strings.TrimSpace(t); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// resolveConsoleFamily reads console.FamilySettingEnv (#3870): the family
// this installation was made for, "" when it is not set. A value it does not
// know is said once on w and read as not set; it never stops the start, since
// it only changes words and which form opens first.
func resolveConsoleFamily(v string, w io.Writer) string {
	family, ok := console.FamilySetting(v)
	if !ok {
		fmt.Fprintf(w, "WARNING: %s is %q, which is not a database family: it takes postgres or mysql. It was ignored, so until the first server is added the web interface speaks as an installation for MySQL.\n",
			console.FamilySettingEnv, strings.TrimSpace(v))
	}
	return family
}
