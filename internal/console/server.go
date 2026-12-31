// Package console serves an embedded, read-only, single-operator web UI over a
// bintrail index. It is the MCP server with a web face: the same query,
// recovery, status, and metadata engines, reached over HTTP from a browser.
//
// The console serves event browsing, recovery-SQL generation, status, and
// point-in-time reconstruction. The events API includes connection_id but
// never query_text/query_hash (see dto.go). No endpoint ever executes SQL;
// recover generates a script for the operator to review and apply by hand.
package console

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/telemetry"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/parquetquery"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/views"
)

// Config configures a console Server. The caller (cmd/bintrail/console.go) is
// responsible for connecting the boot DB (from --index-dsn), running
// EnsureSchema on it, and resolving the profile's RBAC rules before
// constructing the server. Registry servers are connected lazily by the
// console itself — and never schema-migrated (see connManager).
type Config struct {
	// DB is the boot index database, from the command-line DSN. May be nil
	// when the console is registry-only (servers come from Registry) or in
	// unit tests that exercise only middleware/asset routes.
	DB *sql.DB
	// DBName is the boot index database name (from the DSN), used by the
	// query planner and status collection.
	DBName string
	// BootDSN is the boot entry's DSN, used ONLY to render the masked
	// host/user/dbname view in /api/servers. Optional.
	BootDSN string
	// HideBoot removes the boot entry from the UI entirely (selector, server
	// list, default selection). Set by source-less `bintrail-console watch`:
	// its boot index is only the control plane's anchor database — no stream
	// ever writes to it — and surfacing it as a "server" made fresh installs
	// look pre-populated. Header-less requests still resolve to the boot
	// bundle underneath, so the views render before the first server exists.
	HideBoot bool
	// BootCaptureFilter is the scope THIS process's boot capture runs with:
	// `bintrail-console watch --schemas/--tables`. It is the only place that
	// scope exists — the schema snapshot records the schemas, nothing records
	// the per-table filter, and the parser drops a filtered-out table's events
	// with no counter and no log line. Without it the uncaptured-tables report
	// would count the snapshot and state full coverage over tables nobody is
	// watching (#1802). nil means this process does not run the boot capture,
	// and the report then claims no count at all.
	BootCaptureFilter *status.CaptureFilter
	// BootSourceFlavor reports the flavor THIS process's boot capture runs as
	// ("mysql" or "mariadb"; "" until capture has asked its source). The boot
	// entry has no saved Source type, so the server list labels it with this.
	// nil means this process runs no boot capture.
	BootSourceFlavor func() string
	// Registry is the named-server store (a local YAML file — the only thing
	// the console ever writes). nil means an empty in-memory registry.
	Registry *Registry
	// Listen is the bind address (host:port). Default 127.0.0.1:8090.
	Listen string
	// Token is an OPT-IN static automation credential — set it explicitly for
	// scripts/curl. It is never generated. Password login is the primary path:
	// with no token and no password, a loopback bind (or AllowSetup) enters
	// first-run setup, and a non-loopback bind is refused.
	Token string
	// MonitoringToken is an OPT-IN read-only credential for monitoring
	// programs (monitoring_token.go): accepted as a Bearer on GET /api routes
	// with servers:read and status:read, and nothing else. Empty turns it
	// off. New refuses a value equal to Token or the managed MCP token, and
	// one with spaces or line breaks. It is not a credential for the bind policy: it does not make a
	// non-loopback bind legal and does not close first-run setup.
	MonitoringToken string
	// MonitoringTokenProblem is why a monitoring token that was set is off
	// ("" when none was set or it is in use), reported to full-access
	// sessions by GET /api/capabilities. The caller found the problem and
	// left MonitoringToken empty.
	MonitoringTokenProblem string
	// MonitoringTokenSource names where MonitoringToken was read from (the
	// variable, the file its _FILE variable names, the dbtrail.cnf key), for
	// New's refusals to start. "" names BINTRAIL_CONSOLE_MONITORING_TOKEN.
	MonitoringTokenSource string
	// HistoryToken is an OPT-IN credential for a program that shows change
	// history and generates undo SQL (history_token.go): accepted as a Bearer
	// on a fixed list of /api routes only. It reads row data for every
	// registered server. Empty turns it off. New refuses a value equal to
	// Token, the managed MCP token or the local token; one equal to
	// MonitoringToken or with spaces in it is turned off instead (history
	// problem in /api/capabilities). It is not a credential for the bind
	// policy.
	HistoryToken string
	// HistoryTokenProblem is why a history token that was set is off, the
	// same as MonitoringTokenProblem.
	HistoryTokenProblem string
	// HistoryTokenSource names where HistoryToken was read from, for New's
	// refusals to start. "" names BINTRAIL_CONSOLE_HISTORY_TOKEN.
	HistoryTokenSource string
	// RegistrationToken is an OPT-IN credential for a program that adds a
	// database inside the same Kubernetes cluster and starts its capture
	// (registration_token.go): accepted as a Bearer on GET and POST
	// /api/servers, POST /api/servers/{id}/monitor/start and
	// POST /api/servers/{id}/source-login only. Empty turns it off. New refuses
	// a value equal to Token, the managed MCP token, the
	// local token or HistoryToken; one equal to MonitoringToken or with spaces
	// in it is turned off instead. It is not a credential for the bind policy.
	RegistrationToken string
	// RegistrationTokenProblem is why a registration token that was set is
	// off, the same as HistoryTokenProblem.
	RegistrationTokenProblem string
	// RegistrationTokenSource names where RegistrationToken was read from,
	// for New's refusals to start. "" names
	// BINTRAIL_CONSOLE_REGISTRATION_TOKEN.
	RegistrationTokenSource string
	// LocalAccessPath, when set, makes New write a LocalAccess file there: a
	// token generated for this run plus the address to reach it, for commands
	// on this machine (see LocalAccess). Empty writes nothing and accepts no
	// such token. Serve writes it once the port is open and removes it when
	// it returns. A file that cannot be written is a warning, never a refusal
	// to start: the web interface does not depend on it.
	LocalAccessPath string
	// NoArchive disables Parquet archive auto-discovery on the boot entry.
	// The caller forces this true when a profile is active (archives do not
	// enforce RBAC). Registry entries carry their own per-server flag.
	NoArchive bool
	// DenyTables and RedactColumns are the resolved profile RBAC rules,
	// applied to every query the console runs — on EVERY server.
	DenyTables    []query.SchemaTable
	RedactColumns []query.SchemaTableColumn
	// ProfileActive is set by the caller whenever a profile NAME was supplied,
	// even if it resolved to ZERO deny/redact rules (an empty profile). It forces
	// query.Options.ProfileActive on every query so QueryText/QueryHash are
	// withheld under EVERY named profile (#699), and — since Parquet archives do
	// not run the redaction pass — couples with NoArchive so archive rows cannot
	// leak that statement text either (#838). Independent of the rule count,
	// which stays the signal for rbacActive() (cascade/reconstruct gating).
	ProfileActive bool
	// AllowedHosts is an optional allowlist of hostnames accepted in the Host
	// header (in addition to IP literals and localhost), for operators who
	// front the console with a DNS name.
	AllowedHosts []string
	// MonitorCtrl is the control-plane supervisor, wired in ONLY by
	// `bintrail-console watch` (the write-capable daemon). nil on the
	// standalone read-only console: /api/capabilities reports monitor:false
	// there and every monitor verb refuses at the endpoint with 403,
	// mirroring how reconstruct gates on baselineConfigured.
	MonitorCtrl MonitorController
	// BaselineCtrl runs in-process baseline snapshots (dump→convert→upload) for
	// a monitored server (#613). Wired in ONLY by `bintrail-console watch` when
	// the operator opts in (BINTRAIL_CONSOLE_BASELINE_TRIGGER=1); nil otherwise,
	// where the trigger endpoint refuses with 403 and /api/capabilities reports
	// baseline_trigger:false. Set together with MonitorCtrl (both control-plane).
	BaselineCtrl BaselineController
	// BaselineRefresh reports the daemon's PERIODIC baseline refresh (#1171).
	// Wired in ONLY by `bintrail-console watch --baseline-refresh-interval`, and
	// deliberately a separate field from BaselineCtrl because the two features
	// are independently opt-in — the refresh needs no mydumper and no
	// BINTRAIL_CONSOLE_BASELINE_TRIGGER=1. nil when no refresh loop runs, and the
	// baseline listing then simply carries no refresh section.
	BaselineRefresh BaselineRefreshReporter
	// DeletedRowsEraser erases kept rows for good (#3935). nil when this
	// process keeps none: the endpoint then refuses with 403.
	DeletedRowsEraser DeletedRowsEraser
	// RefreshLine is the rule the daemon's snapshot update draws its line with
	// (#3083), so the Snapshots page grades "aging" on the same line the
	// update rewrites a table on. nil when this process updates no snapshot:
	// the verdict is then graded on the span alone, as before.
	RefreshLine RefreshLineSource
	// BaselineRestore runs operator-chosen point-in-time restores into the
	// server's own baseline store. Wired whenever the watch daemon has a
	// baseline supervisor (creation or refresh opt-in); nil elsewhere.
	BaselineRestore BaselineRestorer
	// BackupSchedules is the watch daemon's per-server backup schedule loop
	// (#1442). Wired whenever the daemon has a baseline supervisor; nil
	// elsewhere, where the schedule endpoints refuse with 403 and the listing
	// reports a saved schedule as not runnable.
	BackupSchedules BackupScheduleReporter
	// CaptureStatus asks a server's source whether capture has read
	// everything it wrote (#1794). Wired in ONLY by `bintrail-console watch`,
	// the process that is connected to the sources; nil elsewhere, where
	// GET /api/capture-status answers unknown.
	CaptureStatus CaptureStatusReporter
	// SourcePosition reads where a server's source binary log stands, for
	// fresh mode's wait (#2645); nil, no statement waits.
	SourcePosition SourcePositionReader
	// SourceLogScope reads whether a server's source writes every change to
	// its binary log (no binlog-do-db / binlog-ignore-db; on a replica,
	// log_replica_updates on), for an empty index's fresh-mode warning
	// (#3547); nil: not known, and the warning is kept.
	SourceLogScope SourceLogScopeReader
	// FreshWait is how long a fresh-mode statement on the SQL port may wait
	// for its tails to reach the source's position (#2645,
	// BINTRAIL_SQL_FRESH_WAIT); 0, none waits.
	FreshWait time.Duration
	// SQLExport builds custom .sql backups (fold at a chosen instant,
	// download as a mydumper-format dump). Wired with BaselineRestore.
	SQLExport SQLExporter
	// BaselineHistory is the persisted record of baseline runs this daemon
	// performed (dump/refresh/restore), used by the backups detail surface to
	// report exact durations. Nil = no history (exact durations unavailable).
	BaselineHistory *BaselineRunHistory
	// SeriesGatherer is the metrics registry the trend charts read (#2330).
	// Set by the process that captures (watch), whose registry holds the
	// numbers; nil keeps no history and GET /api/series refuses.
	SeriesGatherer prometheus.Gatherer
	// SchemaSnapshotCtrl re-reads a monitored source's column layout and
	// restarts that server's stream onto the result (#1296). Wired in by
	// `bintrail-console watch` alongside MonitorCtrl and needing no separate
	// opt-in — unlike BaselineCtrl it starts no dump and copies no row data.
	// nil elsewhere, where the endpoints refuse with 403 and
	// /api/capabilities reports schema_snapshot_trigger:false.
	SchemaSnapshotCtrl SchemaSnapshotController
	// VerifyCtrl runs bintrail verify's engine in-process for a monitored
	// server (#677). Wired in ONLY by `bintrail-console watch` when the
	// operator opts in (BINTRAIL_CONSOLE_VERIFY_TRIGGER=1); nil otherwise,
	// where the trigger endpoint refuses with 403 and /api/capabilities reports
	// verify_trigger:false. Set together with MonitorCtrl (both control-plane).
	VerifyCtrl VerifyController
	// VerifyHistory is the persisted verify-run history store (#1191), wired
	// in by `bintrail-console watch` together with VerifyCtrl. nil elsewhere;
	// the history endpoint then refuses with 403 like the other verify verbs.
	VerifyHistory *VerifyHistory
	// Telemetry is the live usage-telemetry client, wired in by
	// `bintrail-console watch` so the UI opt-out toggle stops the running
	// daemon's beacons immediately. nil on the read-only console (serve), where
	// the toggle still persists the machine-wide choice to the consent file.
	Telemetry TelemetryController
	// TelemetryFrom says where BINTRAIL_TELEMETRY came from, as cli.Origin
	// words it (#2671), for the card that says what decides telemetry.
	TelemetryFrom string
	// SQLLimits are the caps free SQL over the copy runs under (#1952):
	// threads, memory, wall clock, rows. Zero fields take
	// sqlsandbox.DefaultLimits (2 threads, 2 GB, 60 s, 1,000 rows).
	SQLLimits sqlsandbox.Limits
	// SQLPoolCoresNote is console.SQLPool.CoresNote of the pool the router
	// sized (#2531): "" unless its statements were given half the cores. The
	// router's numbers carry it to the web interface.
	SQLPoolCoresNote string
	// SpatialProbe finds DuckDB's spatial extension file for the SQL worker
	// (sqlSpatial, #3710). The binaries pass cli.ProbeSpatial, the probe
	// doctor and status print, so the three agree. Nil: the same probe
	// without the line of dbtrail.cnf to name.
	SpatialProbe func() duckdbext.Result
	// SQLWorkerSpillRoom is sqlsandbox.Config.SpillRoom: the PostgreSQL
	// router's alone, 0 elsewhere.
	SQLWorkerSpillRoom int64
	// SQLPoolFastWorkers and SQLPoolFreshWorkers are the statements the
	// router runs at once with no server in fresh mode and with at least
	// one (#2546): the second leaves memory for the copy's tails. Both set
	// and different, the pool moves between them as servers are switched;
	// otherwise it stays at SQLMaxInFlight.
	SQLPoolFastWorkers, SQLPoolFreshWorkers int
	// SQLExtraSlots and SQLExtraFits are sqlsandbox.Config.Extra and
	// ExtraFits (#3717): the MySQL router's alone.
	SQLExtraSlots int
	SQLExtraFits  func(running int) (bool, error)
	// SQLPortMaxRows is the most rows one statement returns on the embedded
	// MySQL port. Its own number, not SQLLimits.MaxRows: that one is how
	// many rows the web interface's SQL page shows, and a program that
	// connects to the port reads its result whole. Zero or less takes
	// DefaultSQLPortMaxRows. The size of the result in bytes
	// (SQLLimits.MaxResultBytes) bounds it either way.
	SQLPortMaxRows int
	// FlashbackNotice, when set, is why nothing answers on the MySQL port
	// in this installation although it is turned on (an image updated
	// under a compose file that does not start the router on it). The port's
	// status carries it while the port is saved as on.
	FlashbackNotice string
	// SQLMaxInFlight is how many SQL-on-the-copy statements run at once for
	// the whole process, the SQL card and the embedded port together (#2030,
	// watch --sql-max-in-flight); 0 means sqlsandbox.DefaultMaxInFlight.
	SQLMaxInFlight int
	// SQLWorkerStatements is how many statements one SQL worker process
	// answers before it is replaced (#2084, sqlsandbox.Config.
	// WorkerStatements). 0 or 1: a process per statement, as watch and
	// serve run.
	SQLWorkerStatements int
	// SQLMaxWaiters is how many statements may wait for a SQL worker at
	// once; one more is refused without waiting. 0 means
	// sqlsandbox.DefaultMaxWaiters, the short line of a process that shares
	// its machine with capture. The router sets a long one (#2327): there a
	// refusal is answered to the client, and one that costs the client no
	// time is repeated as fast as the client can send.
	SQLMaxWaiters int
	// SQLMaxWait is how long a statement waits for a SQL worker before it
	// is refused; 0 means sqlsandbox.DefaultMaxWait. The router gives
	// sqlsandbox.NoMaxWait unless it was started with a bound: a statement
	// there waits its turn for as long as its client stays.
	SQLMaxWait time.Duration
	// SQLPortSharedSlots lets statements on the MySQL port for one server
	// run at once, up to SQLMaxInFlight for all servers together (#2084).
	// Unset, one runs at a time per server (#2026), which is the rule for a
	// port that shares its process with capture.
	SQLPortSharedSlots bool
	// RouterURL is where a router (bintrail-console router) serves its
	// status document, as ParseRouterURL resolved it (#2318), or several
	// such addresses joined by commas, any of them dns+ (ParseRouterURLs,
	// #3585: every router is asked and their numbers added up). Set, GET
	// /api/router reads it and the Connect page shows the router's numbers;
	// empty, the page shows nothing about a router. Only the operator sets
	// it, at startup: this process then makes requests to that address.
	RouterURL string
	// RouterToken is sent to every MySQL router's /status as a bearer
	// token, for a router started with BINTRAIL_ROUTER_STATUS_TOKEN
	// (#3637); empty, none is sent.
	RouterToken string
	// PGRouterURL is where the PostgreSQL router (bintrail-console
	// pg-router --status-addr) serves its status, as ParseRouterURL resolved
	// it; PGRouterURLError is why a value given could not be used. Set, GET
	// /api/pg-router reads each PostgreSQL server's mode from it.
	PGRouterURL, PGRouterURLError string
	// PGRouterToken is sent to the PostgreSQL router's /status as a bearer
	// token, for a router started with BINTRAIL_PG_ROUTER_STATUS_TOKEN
	// (#3585); empty, none is sent.
	PGRouterToken string
	// StatementShape turns the per-statement table on (#2360): the shape a
	// statement is counted under (readrouter.Fingerprint, which the router
	// passes: this package must not link the MySQL protocol library that
	// readrouter does). Nil, the table is off and statements are not even
	// shaped.
	StatementShape func(stmt string) string
	// RouterURLError is why the address given for a router could not be
	// used, when it could not: the page says it where the numbers would
	// be. A process that captures does not refuse to start over a panel.
	RouterURLError string
	// LazyIndex opens a registry server's index without asking it to answer
	// (#2084): selecting the server succeeds while its index is away, and
	// only what reads the index fails then, with the connection's own
	// error. For a process whose main work does not need the index, the
	// MySQL port run as a router: it forwards to the source and reads the
	// copy's tables without it, and must not refuse every connection for a
	// server because that server's index is restarting. The web console
	// leaves it unset: there a server that does not answer is said at once.
	LazyIndex bool
	// SQLMemoryFrom says where the startup memory (SQLLimits.MemoryLimit)
	// came from, as cli.Origin words it, or "--sql-memory" (#2671): the web
	// interface names it when it shows the setting as locked. Empty: said
	// as "where DBTrail starts", as before.
	SQLMemoryFrom string
	// SQLSettingsPath is the file the web interface saves the SQL memory in
	// (#2210), beside the servers file. Empty = this console keeps none, and
	// the memory can only be set where DBTrail starts.
	SQLSettingsPath string
	// BaselineDir / BaselineS3 enable point-in-time reconstruct (Phase 2) on
	// the boot entry. When either is set (and no RBAC profile is active), the
	// "Reconstruct" surface is exposed. BaselineDir takes precedence;
	// BaselineS3 is an s3:// prefix. Registry entries carry their own.
	BaselineDir string
	BaselineS3  string
	// FillsCopyMirrors says this process keeps the local mirrors of servers
	// whose snapshots are only in S3 up to date (#2302): the watch daemon
	// does, the read-only console and the router do not. It decides only
	// what a refusal promises: "the local copy is on its way" where it is.
	FillsCopyMirrors bool
	// CopyMirror reports what the loop that fills the mirrors last did, for
	// the Snapshots page. Set with FillsCopyMirrors; nil elsewhere, and the
	// page then says only what the disk says.
	CopyMirror CopyMirrorReporter
	// AuthPath locates the console credential file (username + bcrypt hash,
	// written by `bintrail-console user set-password`). Empty means
	// DefaultAuthPath(). A missing file means password login is not
	// configured; a corrupt one fails New loudly.
	AuthPath string
	// MCPTokenPath locates the managed MCP token file (SHA-256 only, written
	// by the Settings → MCP Server generate flow — #1052). Empty means
	// DefaultMCPTokenPath(). A missing file means no managed token; a corrupt
	// one is logged loudly and disables the managed token until regenerated —
	// unlike AuthPath, it deliberately never fails New (the daemon may be the
	// stream supervisor).
	MCPTokenPath string
	// TLSCert / TLSKey serve the console over HTTPS (both-or-neither). Static
	// files only — rotation is a restart; ACME is out of scope.
	TLSCert string
	TLSKey  string
	// AllowSetup permits browser first-run password setup on a NON-loopback
	// bind — an assertion that the bind is access-controlled by other means.
	// The compose stack sets it because it binds 0.0.0.0 inside the container
	// but publishes the port on the host's loopback only; the container can't
	// see that host mapping, so the operator asserts it. Loopback binds always
	// allow setup regardless. Off by default: an unguarded setup endpoint on a
	// truly public bind would let the first stranger claim the password.
	AllowSetup bool
	// TokenFlag and AllowSetupFlag are how the command that built this Config
	// spells the Token and AllowSetup flags, quoted by the refusal of a
	// credential-less non-loopback bind so its advice works as typed. Empty
	// means serve's spelling, --token and --allow-setup; watch passes
	// --console-token and --console-allow-setup.
	TokenFlag      string
	AllowSetupFlag string
	// Family is the family this installation was made for, FamilyPostgres or
	// FamilyMySQL, "" when nothing said (FamilySettingEnv, #3870). Read only
	// while the installation has no server: see Server.installationFamily.
	Family string
	// RotationDefaults carries the daemon's --rotate-* flag/env values so
	// GET /api/rotation can report the effective policy (and the console panel
	// prefill it) before any console override is saved. Set by the watch
	// daemon; zero on the standalone serve (which runs no rotation loop and
	// hides the panel).
	RotationDefaults RotationDefaults

	// MayCreateFolders is set by the watch daemon (#1681): saving a server's
	// snapshot folder may create it and write a check file into it, and a new
	// server gets a default folder. The read-only serve leaves it false and
	// only checks that a folder exists and is writable: it writes nothing on
	// the filesystem but its registry.
	MayCreateFolders bool
	// LocalPruneLoop is set by the watch daemon when it runs the loop that
	// removes local snapshots past a server's keep-newest count (#1681). The
	// read-only serve leaves it false: nothing there removes anything, so the
	// page must not say a retention is in force.
	LocalPruneLoop bool
	// BaselineRefreshDefaults carries the daemon's baseline-refresh flag/env
	// values, the fallback the settings panel reports when no console override
	// is saved. Same role as RotationDefaults above.
	BaselineRefreshDefaults BaselineRefreshDefaults

	// BackupSettingsDefaults carries the daemon-wide backup/snapshot flag and
	// env values the Snapshots page (#1582) reports
	// read-only: what the process was told, verbatim, with the exact name to
	// change each one under. Same role as RotationDefaults above.
	BackupSettingsDefaults BackupSettingsDefaults
	// Version is the running build's version string ("0.36.0", or "dev" on
	// unversioned builds), reported in /api/capabilities so the frontend can
	// link release artifacts (the .mcpb bundle) matching the running binary.
	// Optional; empty reads as an unversioned build.
	Version string
	// FlashbackListen is the address the embedded MySQL-protocol time-travel
	// port (#996) is bound on, reported by GET /api/flashback so the Connect
	// page can show how to reach it (#1446). Set ONLY by `bintrail-console
	// watch --flashback-listen`, which refuses to start when that bind fails,
	// so a non-empty value is an address that was bound at startup. It is
	// NOT a liveness signal: a mid-run serve failure on that port is logged
	// and swallowed (startFlashbackPort), and nothing here re-probes it.
	// Empty on the standalone serve (which owns no such port) and on a watch
	// that did not opt in; the page then reports the port as off. Display
	// only: the console never opens or closes the port itself.
	FlashbackListen string
	// FlashbackPath is the file the web interface saves the MySQL port's
	// setting and password in (#2101). Empty = this console keeps none, and
	// the port can only be set where DBTrail is started.
	FlashbackPath string
	// PortCertCreate makes the MySQL port's certificate beside FlashbackPath
	// when there is none (#3257): the capture process, which owns that
	// folder, sets it; the router reads the files and never writes them.
	PortCertCreate bool
	// FlashbackFollowsSwitch: this process does not bind the port from the
	// web interface's routes; it follows FlashbackPath (the router, #2341).
	// The saved switch then gates the passwords too: while it is off, none
	// is accepted, the token included, so a handshake that races the
	// closing of the port is refused and not let in on the token.
	FlashbackFollowsSwitch bool
	// ReadRouting is the read-routing policy the time-travel port runs with
	// (#2038, watch --route-max-copy-age and the two threshold flags),
	// reported by GET /api/flashback beside the port's address so the
	// Connect page can say whether MySQL answers and under which rule. Its
	// zero value reads as routing off. Display only, like FlashbackListen:
	// the serving layer binds the real policy itself.
	ReadRouting ReadRoutingConfig
	// RouteAccountProbe logs in to a source with dsn exactly as the
	// MySQL-protocol port's forwarder would (its client, the server's TLS
	// settings) and runs one trivial statement; the error is the source's
	// or the network's own. It is how Test connection tries a server's
	// forwarding account (#2079). Supplied by the serving layer, which
	// owns the MySQL client: this package must not link one. nil = this
	// process has no port to forward from (the read-only serve), and Test
	// connection then says nothing about that login.
	RouteAccountProbe func(ctx context.Context, dsn string, ssl config.SSL, timeout time.Duration) error
	// RouteAccountGrants logs in like RouteAccountProbe and returns the
	// account's SHOW GRANTS lines, so the MySQL clients page can say what
	// the port may do on the source when it forwards. nil = no client in
	// this process, as for RouteAccountProbe.
	RouteAccountGrants func(ctx context.Context, dsn string, ssl config.SSL, timeout time.Duration) ([]string, error)
	// KillSourceThreads ends, on a source, the connections with the given
	// thread ids: one short-lived connection with dsn (and ssl, as the
	// port connects), a KILL for each id. Used when a server's routed
	// connections are dropped because its forwarding account changed, so a
	// statement in flight does not run on as the previous account. An id
	// the source no longer knows is not an error. Supplied by the serving
	// layer like RouteAccountProbe; nil = no port, nothing to end.
	KillSourceThreads func(ctx context.Context, dsn string, ssl config.SSL, ids []uint32) error
}

// ReadRoutingConfig is the read router's policy as the console reports it.
type ReadRoutingConfig struct {
	// MaxCopyAge > 0 means routing is on: a SELECT the policy calls
	// expensive runs on the copy while the copy's snapshot is at most this
	// old, and past that when the tables it reads are unchanged since their
	// snapshot (#2085). Zero = off (every statement reads the copy, as
	// before #2038).
	MaxCopyAge time.Duration
	// CostThreshold and ScanRows are the EXPLAIN thresholds
	// (readrouter.Policy); 0 disables that rule.
	CostThreshold float64
	ScanRows      int64
	// ReadOnly: the routed port refuses every statement that is not a read
	// (watch --route-read-only, #2079).
	ReadOnly bool
}

// RotationDefaults is the daemon-side built-in-rotation policy, surfaced to the
// console read-only as the fallback shown when no override is saved.
type RotationDefaults struct {
	Retain    string
	Interval  string
	AddFuture int
	// Enabled is whether the daemon runs a rotation loop, as
	// rotation.StartLoop decided it at startup: from the policy saved in the
	// web interface when there was a valid one, else from --rotate-retain. It
	// is NOT "the flag was not off": a daemon started with --rotate-retain off
	// over an already saved policy runs the loop on that policy (#2334).
	// False means no loop, so a policy saved now needs a restart — the panel
	// warns in that state.
	Enabled bool
	// Explicit is rotation.Settings.Explicit: the operator set Retain
	// themselves (flag or env), so the loop drops EVERY index on it and never
	// reads the retention an index was created under. Without it the console
	// cannot tell an operator's 6h from the built-in 48h — both arrive as the
	// daemon's "default" — and projected over the per-index record while the
	// loop rotated on the configured window (#2315).
	Explicit bool
	// From says where each value came from when it was given (#2671), keyed
	// "retain", "interval", "add_future": --rotate-retain, or a line of the
	// option file, an env file, the environment (cli.Origin). A field with
	// no entry is the built-in default. The panel names it beside a saved
	// policy that overrides it.
	From map[string]string
}

// BaselineRefreshDefaults is the daemon-side baseline-refresh configuration,
// surfaced to the settings panel as the fallback when nothing is saved.
type BaselineRefreshDefaults struct {
	// CarryForwardUnchanged is the daemon's --baseline-carry-forward-unchanged.
	CarryForwardUnchanged bool
	// Enabled reports whether ANY consumer of the setting is live in this
	// daemon, which is what decides if a saved value has an effect today.
	//
	// Two consumers read it, and only one is the loop. The point-in-time
	// restore folds into the same store with the same setting, and it is wired
	// whenever a baseline supervisor exists, which --baseline-trigger alone is
	// enough to create. Reading liveness off the refresh interval alone told an
	// operator running --baseline-trigger that nothing was live, and then a
	// Restore hard-linked their files. For a setting whose whole purpose is
	// taking consent about the on-disk representation, that is the one thing
	// the panel must not do.
	Enabled bool
	// Scheduled reports the narrower fact: a periodic refresh loop is running
	// (--baseline-refresh-interval was set). Separate from Enabled because the
	// panel's copy has to distinguish "this applies to your restores but
	// nothing is on a timer" from "this applies to nothing until a restart".
	Scheduled bool
	// TableDeltas is the daemon's --baseline-table-deltas (#1638, on by
	// default). The card needs it to tell the truth with
	// CarryForwardUnchanged OFF: table deltas publish a table that did not
	// change by linking its previous file too, so "every table is written
	// again" is only true when BOTH are off.
	TableDeltas bool
	// MinRetainForTableDeltas is the daemon's own rule for the retention
	// table deltas need when a copy is updated every `every` (#2959), the
	// one its refresh ends chains by, handed over so the rotation form
	// refuses on the same line: the retention has to be longer than must,
	// and from comfortable on a chain survives an update wherever the
	// index's floor sits in its hour. ok is false when no retention makes
	// room (updates TableDeltaMaxAge apart or more). Nil when this process
	// updates no copy.
	MinRetainForTableDeltas func(every time.Duration) (must, comfortable time.Duration, ok bool)
	// TableDeltaMaxAge is how old a chain of table deltas gets before the
	// refresh ends it whatever the retention (reconstruct.TableDeltaMaxAge).
	TableDeltaMaxAge time.Duration
	// RefreshEvery is the daemon-wide --baseline-refresh-interval, zero
	// when it is not set, and RefreshEveryRaw is how it was written.
	RefreshEvery    time.Duration
	RefreshEveryRaw string
}

// Server is a configured, ready-to-run console HTTP server. It holds only
// process-global state; everything per-server (db, engine, resolver, baseline
// gates) lives in a connManager bundle resolved per request from the
// X-Bintrail-Server header.
type Server struct {
	// sourceLogins holds the ids of the servers whose source login is being
	// changed right now (source_login.go): one change per server at a time.
	sourceLogins sync.Map
	// pgStamps is each server's last stamp of its copy for the PostgreSQL
	// port, by registry id (*pgStampMemo, PGCopyStamp).
	pgStamps sync.Map
	// lagTrend keeps the last coverage reads per server, to tell a capture
	// gap that keeps widening from one being worked off (#2201).
	lagTrend lagTrendBook
	// snapshotExpiry keeps the last read of each bucket's expiry rules
	// (#1680), so a settings page that redraws asks S3 once.
	snapshotExpiry snapshotExpiryCache
	// scheduleNow is the clock the backup-schedule handlers read (nil:
	// time.Now). A test fixes it: the timetable's slots are anchored to the
	// epoch, so whether the next run is also the next full backup depends on
	// the day the test runs.
	scheduleNow func() time.Time
	// bucketRegions memoizes DetectBucketRegion per bucket: buildViewsInput
	// runs on every SQL panel query, so a network round trip does not belong
	// on that path in the steady state. A DETECTED region never expires (it is
	// fixed for the bucket's lifetime); a failed detection is not a property of
	// the bucket and expires after negativeRegionTTL, so a blip does not poison
	// every file this daemon hands out until someone restarts it.
	bucketRegionMu sync.Mutex
	bucketRegions  map[string]bucketRegionEntry

	// baselineDecimals memoizes the baseline files' column types per snapshot,
	// for the reason above: buildViewsInput runs on every SQL panel query, and
	// a footer read per table does not belong on that path either. See
	// resolveBaselineDecimals.
	baselineDecimalMu sync.Mutex
	baselineDecimals  map[string]baselineDecimalEntry
	// copyCuts memoizes snapshot files' footers for the read router's
	// "unchanged since the snapshot" question (#2085, copy_unchanged.go).
	copyCuts copyCutMemo
	// pgKeys memoizes, per index, the newest shape of each PostgreSQL table,
	// for the tables with no primary key the PostgreSQL port lists
	// (pg_nokey_shapes.go).
	pgKeys pgKeyShapesMemo
	// copyRunCuts remembers each snapshot directory's refresh cut, where a
	// tail's lookup starts for a table carried unchanged (#2592).
	copyRunCuts copyRunCutMemo
	// copyFaults limits the warnings of that question's faults.
	copyFaults  copyFaultLog
	copyChanged copyChangedMemo
	// freshNoteFaults limits the warnings of the same question asked for an
	// empty index's fresh-mode warning (#3547), apart from the router's.
	freshNoteFaults copyFaultLog
	// sourceLogScope reads whether a source writes every change to its
	// binary log (#3547); nil: not known here.
	sourceLogScope SourceLogScopeReader
	// tails are the SQL port's tails, by server (#2369; tail_wire.go).
	tails tailKeepers
	// fresh is which servers read tails because of their switch (#2546).
	fresh sqlFreshState
	// tailCapturesHook, when set, replaces tailCaptures: a test's server
	// has no registry.
	tailCapturesHook func(id string) (func(schema, table string) bool, bool)

	listen string
	token  string
	// monitoring is the read-only monitoring token, nil when none is set.
	// Written once by New, read-only afterwards.
	monitoring *monitoringToken
	// monitoringProblem is Config.MonitoringTokenProblem; written by New only.
	monitoringProblem string
	// monitoringOffWarn limits noteUnmatchedBearer to one line a minute.
	monitoringOffWarn warnGate
	// history is the history token, nil when none is set. Written once by
	// New, read-only afterwards.
	history *scopedToken
	// historyProblem is Config.HistoryTokenProblem; written by New only.
	historyProblem string
	// historyOffWarn limits noteUnmatchedBearerHistory to one line a minute.
	historyOffWarn warnGate
	// registration is the registration token, nil when none is set; and
	// registrationProblem and registrationOffWarn its history twins. Written
	// once by New, read-only afterwards (the gate locks itself).
	registration        *scopedToken
	registrationProblem string
	registrationOffWarn warnGate
	// localToken is the LocalAccess token of this run, accepted by
	// tokenMiddleware only while localAccessPath, the file it was written to,
	// is set; both "" when there is none.
	localToken      string
	localAccessPath string
	denyTables      []query.SchemaTable
	redactCols      []query.SchemaTableColumn
	// profileActive is true when a profile NAME was supplied (even zero-rule).
	// buildOptions threads it into query.Options.ProfileActive so query_text is
	// withheld under every named profile (#699/#838).
	profileActive bool
	allowedHosts  []string
	// monitorCtrl: non-nil only when this process is a control-plane
	// supervisor (see Config.MonitorCtrl).
	monitorCtrl MonitorController
	// bootCaptureFilter: the scope this process's boot capture runs with,
	// nil when it runs none (see Config.BootCaptureFilter).
	bootCaptureFilter *status.CaptureFilter
	// bootSourceFlavor: see Config.BootSourceFlavor.
	bootSourceFlavor func() string
	// baselineCtrl: non-nil only when the watch daemon opted into in-process
	// baseline creation (see Config.BaselineCtrl).
	baselineCtrl BaselineController
	// baselineRefresh: non-nil only when the watch daemon opted into the
	// periodic refresh (see Config.BaselineRefresh).
	baselineRefresh BaselineRefreshReporter
	// deletedRowsEraser: see Config.DeletedRowsEraser.
	deletedRowsEraser DeletedRowsEraser
	// refreshLine: see Config.RefreshLine.
	refreshLine RefreshLineSource
	// schemaSnapCtrl: non-nil only when this process runs the control plane
	// (see Config.SchemaSnapshotCtrl).
	schemaSnapCtrl SchemaSnapshotController
	// verifyCtrl: non-nil only when the watch daemon opted into in-process
	// verify runs (see Config.VerifyCtrl).
	verifyCtrl VerifyController
	// verifyHistory: the persisted run history, set with verifyCtrl (#1191).
	verifyHistory *VerifyHistory
	// drafts holds the one half-filled Connect form (#1803), beside the
	// server registry. Always non-nil; it is in-memory when the registry is.
	drafts *DraftStore
	// identify spaces out the step-1 server probes per address (#1953);
	// identifyFn replaces the probe in tests (nil: the real greeting read).
	identify   identifyThrottle
	identifyFn func(ctx context.Context, host, port string) (doctor.Identification, error)
	// identifyPG is identify for a PostgreSQL's address (identify_pg_api.go),
	// a throttle of its own: one address probed as MySQL is not answered
	// with a PostgreSQL's finding, or the other way round. identifyPGFn
	// replaces its probe in tests.
	identifyPG      identifyThrottle
	identifyPGFn    func(ctx context.Context, host, port string) (doctor.Identification, error)
	baselineRestore BaselineRestorer
	// backupSchedules: non-nil only on a watch daemon with a baseline
	// supervisor (see Config.BackupSchedules).
	backupSchedules BackupScheduleReporter
	// sourcePos and freshWait are Config.SourcePosition and
	// Config.FreshWait; freshWaits the wait's per-server state (#2645).
	sourcePos  SourcePositionReader
	freshWait  time.Duration
	freshWaits freshWaits
	// freshSavedHook, set by tests, reads capture's saved position in place
	// of the index.
	freshSavedHook savedPositionRead
	// tailsFreshHook, set by tests, runs between statementTailsFresh's
	// reads ("marked": after the tails, "published": after what was
	// published), where an update can publish (#3088).
	tailsFreshHook func(step string)
	// captureStatus is Config.CaptureStatus (#1794); nil = never asked.
	captureStatus   CaptureStatusReporter
	sqlExport       SQLExporter
	baselineHistory *BaselineRunHistory
	// series keeps recent readings of the service's own metrics (#2330);
	// nil when this process has none to read.
	series *SeriesStore
	// telemetry: non-nil only when a long-running console wired its live
	// telemetry client (see Config.Telemetry), so the UI opt-out reaches it.
	telemetry TelemetryController
	// telemetryFrom is Config.TelemetryFrom.
	telemetryFrom string
	// rotationDefaults are the daemon's --rotate-* values, the fallback GET
	// /api/rotation reports when no console override is saved.
	rotationDefaults       RotationDefaults
	backupSettingsDefaults BackupSettingsDefaults
	// baselineRefreshDefaults is what the daemon was started with for
	// reusing unchanged tables; the backup settings report it as
	// reuse_unchanged (#1681) and a triggered snapshot passes it on.
	baselineRefreshDefaults BaselineRefreshDefaults
	// localPruneLoop is Config.LocalPruneLoop.
	localPruneLoop bool
	// folderUsage measures snapshot folders for the pages that report what
	// they hold (#2475).
	folderUsage folderUsageCache
	// mayCreateFolders is Config.MayCreateFolders.
	mayCreateFolders bool
	// version is the running build's version string (Config.Version).
	version string
	// startedAt is processStart, copied here so a test can move it. The
	// Overview's "Running for" tile reads it through /api/capabilities
	// (#2330); nothing else does.
	startedAt time.Time
	// sqlRunner runs one read-only SQL statement on a server's Parquet copy
	// in a separate child process (#1952). ONE per console process: its
	// global in-flight cap applies across servers, because every worker
	// competes with capture on the same host.
	sqlRunner sqlRunner
	// sqlSpillState is the runner's SpillState: how much disk a statement
	// with a given memory may spill to, or why none (#2210). Nil (a test's
	// runner) leaves the settings panel's disk line out.
	sqlSpillState func(memory string) (int64, error)
	// sqlFenceState is the runner's FenceState: whether a statement runs
	// under a memory ceiling of its own and, when it does not where it
	// could, why (#2226). Nil leaves the settings panel's line out.
	sqlFenceState func() (fenced bool, reason string)
	// sqlLimits are the caps sqlRunner runs under, every field resolved (a
	// zero Config.SQLLimits is sqlsandbox.DefaultLimits); the handler reads
	// them to bound max_rows and to name the timeout in its refusal.
	sqlLimits sqlsandbox.Limits
	// spatialProbe is Config.SpatialProbe.
	spatialProbe func() duckdbext.Result
	// sqlPoolCoresNote is Config.SQLPoolCoresNote.
	sqlPoolCoresNote string
	// fillsCopyMirrors is Config.FillsCopyMirrors.
	fillsCopyMirrors bool
	// copyMirror is Config.CopyMirror.
	copyMirror CopyMirrorReporter
	// sqlPortMaxRows is Config.SQLPortMaxRows; read through sqlPortRowCap.
	sqlPortMaxRows int
	// flashbackNotice is Config.FlashbackNotice.
	flashbackNotice string
	// sqlPortSharedSlots is Config.SQLPortSharedSlots.
	sqlPortSharedSlots bool
	// routerURL is Config.RouterURL; routerClient asks it.
	routerURL    string
	routerURLErr string
	routerClient *http.Client
	// routerToken is Config.RouterToken.
	routerToken string
	// pgRouterURL is Config.PGRouterURL, asked with routerClient.
	pgRouterURL, pgRouterURLErr string
	// pgRouterToken is Config.PGRouterToken.
	pgRouterToken string
	// routerResolve looks up a dns+ router address's name (router_fleet.go);
	// nil is the system's resolver.
	routerResolve routerResolver
	// sqlMem is the SQL memory setting (#2210): MemoryLimit above is the
	// startup value or the default, and sqlMemoryNow says which applies.
	sqlMem sqlMemoryState
	// sqlMaxInFlight is Config.SQLMaxInFlight resolved (default when < 1);
	// hostMemory, when set, replaces HostMemoryBytes (tests).
	sqlMaxInFlight int
	hostMemory     func() uint64
	// sqlViewsObserver, when set (tests only), sees the views input the SQL
	// route built before it generates the views: what the worker will be
	// handed is otherwise only visible as rendered SQL text.
	sqlViewsObserver func(views.Input)
	// sqlViewsForHook, when set (tests only), runs at the start of a
	// statement's ViewsFor callback, inside the worker's run: a hook that
	// sleeps is time the views_for and wall phases must see and view_build
	// must not (#2504).
	sqlViewsForHook func()
	// sqlTextMemo remembers what a routed statement's text checks found
	// over a set of files (#3643).
	sqlTextMemo sqlTextMemo
	// archiveFetcher reads one archive source for the browsing endpoints —
	// parquetquery.Fetch in production, injectable so a test can pin the
	// seam a mock DB cannot see: sqlmock never reports a SURPLUS query, so
	// "scope=live read the archives anyway" is invisible at the SQL layer
	// and only a counting stub here can observe it (#1414).
	archiveFetcher query.ArchiveFetcher
	// snapshotLister answers whether one backup location holds a complete
	// snapshot, for the Getting started list (#1801) — hasCompleteSnapshot
	// when nil, injectable so a test never reaches a real bucket.
	snapshotLister func(ctx context.Context, source string) (bool, error)
	// snapshotChecks memoizes that answer for snapshotCheckTTL, keyed by
	// server id so it holds one entry per server however often its backup
	// locations are edited: the Getting started list is polled every few
	// seconds while it shows, and an S3 location costs a listing over the
	// network each time. Same shape as bucketRegions above, including that a
	// deleted server's entry is NOT evicted: the map is bounded by the ids
	// this process has ever served, an entry is a handful of bytes, and a
	// sweep would buy nothing a restart does not. snapshotNow is the cache's
	// clock (nil: time.Now).
	snapshotMu     sync.Mutex
	snapshotChecks map[string]snapshotCheck
	snapshotNow    func() time.Time
	// capacityProbe reads the index disk-capacity inputs for GET
	// /api/capacity — doctor.ProbeCapacity in production, injectable so a
	// test can drive the real verdict over a fixture (#1444). nil falls back
	// to the production probe.
	capacityProbe capacityProbeFunc
	cm            *connManager
	mux           http.Handler
	// Password login: authPath is the credential file (re-read per login so a
	// live `user set-password` applies without restart); passwordCfg is its
	// boot-time existence, which drives the bind gate and the printed banner.
	authPath string
	// portCertDir is where the MySQL port's certificate is (PortCertPaths), ""
	// when the server has no port settings file.
	portCertDir  string
	passwordCfg  bool
	allowSetup   bool // assert a non-loopback bind is access-controlled (compose)
	madeFor      string // Config.Family: the family of an installation with no server yet
	sessions     *sessionStore
	loginLimiter *loginLimiter
	tlsConf      *tls.Config
	// Managed MCP token (#1052): mcpTokenPath is the on-disk hash file;
	// managedTok is the live credential, swapped in place by the
	// generate/rotate/revoke handlers so changes apply without a restart.
	mcpTokenPath string
	managedTok   managedMCPToken
	// mcpStaticUsedAt is when the static token last made an /mcp request
	// that reached a server (unix nanoseconds, 0 = not since start).
	mcpStaticUsedAt atomic.Int64
	// sessionProfiles caches per-(server, profile) RBAC rules for per-session
	// data-profile enforcement (#1075). Inert in OSS (no session ever carries a
	// profile); populated lazily on the first profiled request.
	sessionProfiles *profileRuleCache
	// followNotes is what was last said about each followed file
	// (FollowFiles), so its trouble is logged once. Guarded by followMu.
	followMu    sync.Mutex
	followNotes map[string]string
	// followReadAt is FollowedFilesReadAt. Guarded by followMu.
	followReadAt time.Time
	// flashback: the embedded MySQL-protocol port's state: where it listens
	// (Config.FlashbackListen at startup, or the setting saved from the web
	// interface) and the password that setting carries.
	flashback flashbackState
	// readRouting is the port's routing policy (Config.ReadRouting), and
	// routing the per-server tally of its decisions since start — both for
	// GET /api/flashback.
	readRouting ReadRoutingConfig
	// routed tracks the port's client connections bound to a read router,
	// per server, to close them when the account they forward with changes.
	routed *routedConns
	// loginConns tracks the port's client connections opened with a
	// server's application login, per server, to close them when that
	// login is changed or removed (port_login.go).
	loginConns loginConnSet
	// monitorWarned is the last reason the monitor login was refused for,
	// said once (warnMonitorProblem).
	monitorWarned struct {
		mu   sync.Mutex
		last string
	}
	// loginsUnreadable: the followed registry file could not be read the
	// last time; no application login opens the port meanwhile
	// (setLoginsUnreadable).
	loginsUnreadable atomic.Bool
	routing          *routingStats
	// copyAges is how far behind the copy's answers' data was, per server
	// (#2369), for the router's status document.
	copyAges copyAges
	// routeAccountProbe is Config.RouteAccountProbe.
	routeAccountProbe func(ctx context.Context, dsn string, ssl config.SSL, timeout time.Duration) error
	// routeAccountGrants is Config.RouteAccountGrants.
	routeAccountGrants func(ctx context.Context, dsn string, ssl config.SSL, timeout time.Duration) ([]string, error)
	// killSourceThreads is Config.KillSourceThreads; routedKills counts the
	// background runs of it still going (tests wait on it).
	killSourceThreads func(ctx context.Context, dsn string, ssl config.SSL, ids []uint32) error
	routedKills       sync.WaitGroup
}

// serverHeader selects the target server per request. Selection is stateless —
// no server-side "active server" — so two browser tabs can each point at a
// different server without fighting. As a custom header it is also CSRF-safe
// for the same reason Authorization is: a cross-site form POST cannot set it.
const serverHeader = "X-Bintrail-Server"

// ServerHeader is serverHeader for the terminal commands that ask the daemon
// about one server: without it a request answers for the default one.
const ServerHeader = serverHeader

// extAuthPrefix is where an installed ext.ConsoleAuthProvider is mounted.
// The provider's login-initiation endpoint lives at extAuthPrefix + "start"
// (the login screen links there); see ext.ConsoleAuthProvider.Handler for
// the mount contract.
const extAuthPrefix = "/api/auth/ext/"

// archiveFetch returns the archive fetcher for the browsing endpoints —
// the injected stub in tests, parquetquery.Fetch everywhere else (including
// hand-built &Server{} test fixtures that never set the field).
func (s *Server) archiveFetch() query.ArchiveFetcher {
	if s.archiveFetcher != nil {
		return s.archiveFetcher
	}
	return parquetquery.Fetch
}

// processStart is when this process loaded the console package, which is
// its start to within the time Go takes to initialise packages. Read here
// and not when the Server is built: `watch` builds its Server after its
// startup work, and an uptime counted from there would leave that work out.
var processStart = time.Now()

// New validates the config, seeds the boot connection bundle, and assembles
// the middleware/route tree. It does no network I/O — call Run to listen.
func New(cfg Config) (*Server, error) {
	listen := cfg.Listen
	if listen == "" {
		listen = "127.0.0.1:8090"
	}

	// Probe the credential file. Missing = password login not configured
	// (warned about when the path was explicit — a typo'd --auth-file must
	// not silently downgrade auth); corrupt = fail loud.
	authPath := cfg.AuthPath
	explicitAuthPath := authPath != ""
	if authPath == "" {
		authPath = DefaultAuthPath()
	}
	authFile, err := LoadAuthFile(authPath)
	if err != nil {
		return nil, err
	}
	passwordCfg := authFile != nil

	// Hand the resolved path to a credential backend that wants it. Installing
	// a backend supersedes this file for login, so one that keeps the built-in
	// credential working has to read the file itself — and it cannot see a path
	// that arrived as a flag. Left to guess, it reads a different file than the
	// console did and the operator's login stops working.
	if r, ok := ext.ConsoleCredential().(ext.ConsoleBootAuthPathReceiver); ok {
		r.SetBootAuthPath(authPath)
	}

	// Managed MCP token (#1052): an /mcp-ONLY credential minted from the UI.
	// Missing file = the normal not-configured state; an unreadable file is
	// logged loudly but never blocks startup — this daemon may be the stream
	// supervisor, and capture must not die over a UI-convenience credential
	// (regenerating from Settings → MCP Server overwrites the bad file). It
	// deliberately plays no part in the bind/setup policy below and is NOT
	// accepted by tokenMiddleware: its advertised scope is the read-only MCP
	// tools, so it must not unlock the browser API (registry CRUD, monitor
	// verbs, its own rotation).
	mcpTokenPath := cfg.MCPTokenPath
	if mcpTokenPath == "" {
		mcpTokenPath = DefaultMCPTokenPath()
	}
	mcpTokFile, err := LoadMCPTokenFile(mcpTokenPath)
	if err != nil {
		slog.Error("console: MCP token file unreadable; managed MCP token disabled until regenerated from Settings → MCP Server", "path", mcpTokenPath, "error", err)
		mcpTokFile = nil
	}

	// Bind/credential policy. Password login is the primary path; the static
	// token is an opt-in automation credential (set explicitly, never
	// generated). With neither a token nor a password:
	//   - loopback → first-run SETUP: no token is generated, and the
	//     unauthenticated /api/auth/setup endpoint lets the operator create the
	//     password in the browser. The rest of the API stays locked (token "" +
	//     no session ⇒ 401) until they do.
	//   - non-loopback → refused: an unauthenticated setup endpoint off-host
	//     would let the first stranger to reach it claim the password.
	// An explicit token always stands; a configured password makes
	// non-loopback binds legal. A non-loopback bind with no credential is
	// refused UNLESS the operator asserts the bind is access-controlled
	// (AllowSetup) — then it enters setup like a loopback bind would.
	// An installed external auth provider (ext.ConsoleAuth) is a valid sole
	// credential path — its login flow mints the same sessions password login
	// does — so it also lifts the non-loopback refusal. It does NOT change
	// willSetup/setupAllowed: browser first-run password setup stays gated on
	// loopback (or the explicit AllowSetup assertion) exactly as before.
	// An installed credential backend (ext.ConsoleCredential) likewise is
	// a credential path: it serves the login form, so it is folded into
	// noCredential — a backend makes the bind legal AND closes first-run setup
	// (a stray password file must not be creatable when a backend already holds
	// the credentials), matching passwordLoginEnabled().
	token := cfg.Token
	noCredential := token == "" && !passwordCfg && ext.ConsoleCredential() == nil
	willSetup := noCredential && (isLoopbackAddr(listen) || cfg.AllowSetup)
	if noCredential && !willSetup && ext.ConsoleAuth() == nil {
		return nil, bindRefusal(listen, cfg.TokenFlag, cfg.AllowSetupFlag)
	}
	// The read-only monitoring token. Deliberately checked AFTER the bind
	// policy above and kept out of noCredential: it is not a credential that
	// can administer the console, so it neither legalizes a non-loopback bind
	// nor closes first-run setup. A value equal to the access token is a
	// refusal to start, not a warning: that value already gets full access
	// as the access token, and the operator who set it believes it reads only.
	monitoring, err := newMonitoringToken(cfg.MonitoringToken, token)
	if err != nil {
		return nil, monitoringStartError(cfg.MonitoringTokenSource, err)
	}
	// The history token. Equal to the access token is a refusal to start
	// (newHistoryToken), as for the managed MCP and local tokens below: that
	// value would get more than the operator meant. Every other problem turns
	// the history token OFF, with an error in the log and the reason in
	// /api/capabilities, and the process starts: under watch it also
	// captures, and an optional token must never stop capture. Equal to the
	// monitoring token is one of those: tokenMiddleware checks the monitoring
	// token first, so the value would get less, never more.
	historyProblem := cfg.HistoryTokenProblem
	history, err := newHistoryToken(cfg.HistoryToken, token)
	switch {
	case errors.Is(err, errHistoryTokenIsAccessToken):
		return nil, historyStartError(cfg.HistoryTokenSource, err)
	case err != nil:
		history, historyProblem = nil, historyStartError(cfg.HistoryTokenSource, err).Error()
	case history.sameAs(monitoring):
		history, historyProblem = nil, historyStartError(cfg.HistoryTokenSource, errHistoryTokenIsMonitoringToken).Error()
	}
	if history == nil && historyProblem != "" && historyProblem != cfg.HistoryTokenProblem {
		slog.Error("console: the history token cannot be used, so it is off: programs that send it get 401 or the monitoring token's answers until it is corrected and DBTrail restarts; everything else starts as usual",
			"reason", historyProblem)
	}
	// The registration token, the same way. Equal to the access, managed MCP,
	// local or history token refuses to start: that value would get more
	// than registration. Equal to the monitoring token, or unusable, turns it
	// off and the process starts.
	registrationProblem := cfg.RegistrationTokenProblem
	registration, err := newScopedToken(cfg.RegistrationToken, token, registrationPermissions, errRegistrationTokenIsAccessToken)
	switch {
	case errors.Is(err, errRegistrationTokenIsAccessToken):
		return nil, registrationStartError(cfg.RegistrationTokenSource, err)
	case err != nil:
		registration, registrationProblem = nil, registrationStartError(cfg.RegistrationTokenSource, err).Error()
	case registration.sameToken(history):
		return nil, registrationStartError(cfg.RegistrationTokenSource, errRegistrationTokenIsHistoryToken)
	case registration.sameAs(monitoring):
		registration, registrationProblem = nil, registrationStartError(cfg.RegistrationTokenSource, errRegistrationTokenIsMonitoringToken).Error()
	}
	if registration == nil && registrationProblem != "" && registrationProblem != cfg.RegistrationTokenProblem {
		slog.Error("console: the registration token cannot be used, so it is off: programs that send it get 401 or the monitoring token's answers until it is corrected and DBTrail restarts; everything else starts as usual",
			"reason", registrationProblem)
	}
	// A missing auth file is the EXPECTED first-run state (browser setup creates
	// it). Only warn about a missing explicit --auth-file when setup is NOT the
	// path — i.e. a token is configured (password login genuinely disabled until
	// the file exists), which usually means a typo'd path.
	if explicitAuthPath && !passwordCfg && !willSetup {
		slog.Warn("web interface auth file not found — password login disabled until it is created with `bintrail-console user set-password`", "path", authPath)
	}

	var tlsConf *tls.Config
	if cfg.TLSCert != "" || cfg.TLSKey != "" {
		if cfg.TLSCert == "" || cfg.TLSKey == "" {
			return nil, errors.New("both --tls-cert and --tls-key are required to serve HTTPS")
		}
		cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			return nil, fmt.Errorf("load TLS key pair: %w", err)
		}
		tlsConf = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	}

	// The LAN-plaintext warning: a password typed into a login form on plain
	// HTTP off-loopback transits cleartext. Warn, don't refuse — TLS
	// termination at a reverse proxy (with --allowed-hosts) is a legitimate,
	// documented topology.
	if passwordCfg && tlsConf == nil && !isLoopbackAddr(listen) {
		slog.Warn("the web interface password will transit plain HTTP on a non-loopback address — set --tls-cert/--tls-key or terminate TLS at a reverse proxy", "listen", listen)
	}
	// First-run setup is open until a password exists. On a non-loopback bind
	// that means anyone who can reach this port could claim the password — a
	// one-time, first-run-only message (it stops once the password is set).
	if noCredential && !isLoopbackAddr(listen) && cfg.AllowSetup {
		slog.Warn("first-run password setup is OPEN — create the web interface password before this port is reachable from untrusted networks", "listen", listen)
	}

	// Safety coupling enforced here so it holds for every caller, not just the
	// CLI: Parquet archives do not apply RBAC rules, so the presence of any
	// deny-table / redact-column rule must also disable archive auto-discovery
	// — on every server, not just the boot entry. cmd/bintrail also sets
	// NoArchive when a profile is active; this makes the invariant structural
	// rather than caller-dependent. A NAMED profile that resolved to zero rules
	// counts too (cfg.ProfileActive): its query_text withholding (#699) must not
	// be defeated by archive rows, which skip the redaction pass (#838).
	profileActive := cfg.ProfileActive || len(cfg.DenyTables) > 0 || len(cfg.RedactColumns) > 0

	s := &Server{
		listen:                  listen,
		token:                   token,
		monitoring:              monitoring,
		monitoringProblem:       cfg.MonitoringTokenProblem,
		history:                 history,
		historyProblem:          historyProblem,
		registration:            registration,
		registrationProblem:     registrationProblem,
		denyTables:              cfg.DenyTables,
		redactCols:              cfg.RedactColumns,
		profileActive:           profileActive,
		allowedHosts:            cfg.AllowedHosts,
		monitorCtrl:             cfg.MonitorCtrl,
		baselineCtrl:            cfg.BaselineCtrl,
		baselineRefresh:         cfg.BaselineRefresh,
		deletedRowsEraser:       cfg.DeletedRowsEraser,
		refreshLine:             cfg.RefreshLine,
		schemaSnapCtrl:          cfg.SchemaSnapshotCtrl,
		verifyCtrl:              cfg.VerifyCtrl,
		verifyHistory:           cfg.VerifyHistory,
		baselineRestore:         cfg.BaselineRestore,
		backupSchedules:         cfg.BackupSchedules,
		captureStatus:           cfg.CaptureStatus,
		sourceLogScope:          cfg.SourceLogScope,
		sourcePos:               cfg.SourcePosition,
		freshWait:               cfg.FreshWait,
		sqlExport:               cfg.SQLExport,
		baselineHistory:         cfg.BaselineHistory,
		series:                  newSeriesStoreOrNil(cfg.SeriesGatherer),
		telemetry:               cfg.Telemetry,
		telemetryFrom:           cfg.TelemetryFrom,
		rotationDefaults:        cfg.RotationDefaults,
		backupSettingsDefaults:  cfg.BackupSettingsDefaults,
		baselineRefreshDefaults: cfg.BaselineRefreshDefaults,
		localPruneLoop:          cfg.LocalPruneLoop,
		mayCreateFolders:        cfg.MayCreateFolders,
		version:                 cfg.Version,
		startedAt:               processStart,
		cm:                      newConnManager(cfg.Registry, profileActive),
		authPath:                authPath,
		passwordCfg:             passwordCfg,
		allowSetup:              cfg.AllowSetup,
		madeFor:                 cfg.Family,
		sessions:                newSessionStore(),
		loginLimiter:            newLoginLimiter(),
		tlsConf:                 tlsConf,
		mcpTokenPath:            mcpTokenPath,
		sessionProfiles:         newProfileRuleCache(),
		flashback:               flashbackState{followsSwitch: cfg.FlashbackFollowsSwitch, startup: cfg.FlashbackListen != "", listen: cfg.FlashbackListen, path: cfg.FlashbackPath},
		readRouting:             cfg.ReadRouting,
		routing:                 newRoutingStats(time.Now(), cfg.StatementShape),
		routed:                  newRoutedConns(),
		routeAccountProbe:       cfg.RouteAccountProbe,
		routeAccountGrants:      cfg.RouteAccountGrants,
		killSourceThreads:       cfg.KillSourceThreads,
		archiveFetcher:          parquetquery.Fetch,
		capacityProbe:           doctor.ProbeCapacity,
	}
	// The saved Connect form lives beside the registry, so it is named from
	// the registry the server actually USES — s.cm.reg, which newConnManager
	// has already replaced with an in-memory one when Config.Registry was nil.
	// Naming it from cfg.Registry instead dereferenced that nil (and did, on
	// every caller that passes no registry).
	s.drafts = NewDraftStore(DefaultConnectDraftPath(s.cm.reg.Path()))
	s.managedTok.initFromDisk(mcpTokenPath, mcpTokFile)
	// A monitoring token equal to the managed MCP token would also open /mcp,
	// whose tools serve row data. Refused like the access-token case.
	if s.monitoring != nil && s.managedTok.digestEquals(s.monitoring.sum[:]) {
		return nil, monitoringStartError(cfg.MonitoringTokenSource, errMonitoringTokenIsMCPToken)
	}
	if s.history != nil && s.managedTok.digestEquals(s.history.sum[:]) {
		return nil, historyStartError(cfg.HistoryTokenSource, errHistoryTokenIsMCPToken)
	}
	if s.registration != nil && s.managedTok.digestEquals(s.registration.sum[:]) {
		return nil, registrationStartError(cfg.RegistrationTokenSource, errRegistrationTokenIsMCPToken)
	}
	s.cm.hideBoot = cfg.HideBoot
	s.bootCaptureFilter = cfg.BootCaptureFilter
	s.bootSourceFlavor = cfg.BootSourceFlavor
	// The process flags are the command-line server's location. They back
	// no registry server since #1684; the ones that read through them were
	// given the value on upgrade (MigrateProcessBaselineLocation, run where
	// the registry is loaded, before any loop reads it).
	s.sqlLimits = resolveSQLLimits(cfg.SQLLimits)
	s.sqlPoolCoresNote = cfg.SQLPoolCoresNote
	s.spatialProbe = cfg.SpatialProbe
	s.fillsCopyMirrors = cfg.FillsCopyMirrors
	s.copyMirror = cfg.CopyMirror
	s.sqlPortMaxRows = cfg.SQLPortMaxRows
	s.flashbackNotice = cfg.FlashbackNotice
	s.routerURL, s.routerURLErr, s.routerClient = cfg.RouterURL, cfg.RouterURLError, newRouterClient(routerStatusTimeout)
	s.routerToken = cfg.RouterToken
	s.pgRouterURL, s.pgRouterURLErr, s.pgRouterToken = cfg.PGRouterURL, cfg.PGRouterURLError, cfg.PGRouterToken
	// Standby (#2236): after a statement, a worker per free slot waits with
	// its DuckDB open, so a short statement does not pay the start. They stop
	// on their own after a few minutes with no statement, and with this
	// process, whose exit closes their stdin.
	// The workers run below this process's CPU priority (#3321), so the
	// statements it passes on and capture in watch do not wait for a core
	// behind DuckDB's threads.
	workerNice, niceWarn := sqlsandbox.WorkerNiceFrom(os.Getenv(sqlsandbox.WorkerNiceEnv))
	if niceWarn != "" {
		slog.Warn(niceWarn)
	}
	runner := sqlsandbox.New(sqlsandbox.Config{Limits: s.sqlLimits, MaxInFlight: cfg.SQLMaxInFlight, Standby: true,
		WorkerStatements: cfg.SQLWorkerStatements, MaxWaiters: cfg.SQLMaxWaiters, MaxWait: cfg.SQLMaxWait, WorkerNice: workerNice, SpillRoom: cfg.SQLWorkerSpillRoom,
		Extra: cfg.SQLExtraSlots, ExtraFits: cfg.SQLExtraFits})
	s.sqlPortSharedSlots = cfg.SQLPortSharedSlots
	s.sqlRunner, s.sqlSpillState, s.sqlFenceState = sandboxRunner{runner}, runner.SpillState, runner.FenceState
	s.fresh.pool, s.fresh.fastWorkers, s.fresh.freshWorkers, s.fresh.extra = runner, cfg.SQLPoolFastWorkers, cfg.SQLPoolFreshWorkers, cfg.SQLExtraSlots
	s.sqlMaxInFlight = cfg.SQLMaxInFlight
	if s.sqlMaxInFlight < 1 {
		s.sqlMaxInFlight = sqlsandbox.DefaultMaxInFlight
	}
	// Before resolveSQLLimits filled it, the memory was given or not.
	s.initSQLMemory(cfg.SQLLimits.MemoryLimit != "", cfg.SQLSettingsPath)
	s.sqlMem.from = cfg.SQLMemoryFrom
	s.cm.lazyIndex = cfg.LazyIndex
	s.cm.defaultBaselineDir = cfg.BaselineDir
	s.cm.defaultBaselineS3 = cfg.BaselineS3
	// That bucket is read with the process-wide endpoint, so no per-server
	// store may claim it (#1575).
	if cfg.Registry != nil && cfg.BaselineS3 != "" {
		cfg.Registry.SetProcessS3Location(DaemonBaselineS3Label, cfg.BaselineS3)
	}

	// Seed the ephemeral boot bundle when the caller supplied a command-line
	// connection (or baseline config for it). Its derived state — noArchive
	// coupling and the three-condition reconstruct gate — is computed by
	// newBundleDerived, shared with lazily-opened registry bundles.
	if cfg.DB != nil || cfg.BaselineDir != "" || cfg.BaselineS3 != "" {
		boot := newBundleDerived(cfg.DB, cfg.DBName, ServerEntry{
			NoArchive:   cfg.NoArchive,
			BaselineDir: cfg.BaselineDir,
			BaselineS3:  cfg.BaselineS3,
		}, profileActive)
		// The command-line server is not in the registry, so the registry's
		// own wiring (connManager.buildBundle) never reaches it.
		boot.sqlMirrorDir = cfg.Registry.BootCopyMirrorDir(cfg.BaselineDir, cfg.BaselineS3)
		// Read here, once, and not per statement: a statement refused as
		// busy, or one that reads tables alone, sends the index nothing.
		flavor := query.SourceFlavor(cfg.DB)
		boot.pgSource = flavorIsPostgres(flavor)
		if boot.pgSource {
			boot.resolver, boot.resolverUnavailable = openPGShapes(context.Background(), cfg.DB)
		} else {
			boot.resolver, boot.resolverUnavailable = loadResolverForFlavor(cfg.DB, flavor)
		}
		s.cm.seedBoot(boot, cfg.BootDSN)
	}

	if cfg.Registry != nil {
		cfg.Registry.setReservedUser(s.monitorUser)
		cfg.Registry.setReservedLogin(s.ConsoleLoginUser)
	}
	s.warnBootFamily()
	if cfg.FlashbackPath != "" {
		s.portCertDir = filepath.Dir(cfg.FlashbackPath)
		if cfg.PortCertCreate {
			if made, err := EnsurePortCert(s.portCertDir); err != nil {
				slog.Warn("console: the MySQL port's certificate could not be made; the router serves one it makes up at start, which no client can check", "dir", s.portCertDir, "error", err)
			} else if made {
				slog.Info("console: made the MySQL port's certificate, kept for good beside its settings", "dir", s.portCertDir)
			}
		}
	}
	s.mux = s.buildHandler()
	// What each server's switch saved before this process started (#2546).
	// The router reads it again on every registry reading; a switch flipped
	// in this process applies it when it saves.
	s.applySQLFresh()
	if cfg.LocalAccessPath != "" {
		// Made here, written by Serve once the port is open (publishLocalAccess).
		tok, err := makeLocalToken()
		if err != nil {
			slog.Warn("no token could be made for commands on this machine; `bintrail-console server` and the like will need BINTRAIL_CONSOLE_TOKEN", "error", err.Error())
		} else {
			s.localToken, s.localAccessPath = tok, cfg.LocalAccessPath
		}
	}
	// The local token is made new at every start, so a monitoring token set
	// beforehand cannot equal it today. The check is kept for tests and for a
	// local token that one day outlives a restart: that value gets full
	// access, so the same refusal as for the access token applies.
	if s.localToken != "" && s.monitoring.matches(s.localToken) {
		return nil, monitoringStartError(cfg.MonitoringTokenSource, errMonitoringTokenIsLocalToken)
	}
	if s.localToken != "" && s.history.matches(s.localToken) {
		return nil, historyStartError(cfg.HistoryTokenSource, errHistoryTokenIsLocalToken)
	}
	if s.localToken != "" && s.registration.matches(s.localToken) {
		return nil, registrationStartError(cfg.RegistrationTokenSource, errRegistrationTokenIsLocalToken)
	}
	return s, nil
}

// resolve returns the per-server bundle targeted by the request's
// X-Bintrail-Server header (empty = the default entry), lazily opening the
// connection for registry servers.
func (s *Server) resolve(r *http.Request) (*bundle, error) {
	return s.cm.Resolve(r.Context(), r.Header.Get(serverHeader))
}

// resolveOr resolves the request's bundle, writing the error response and
// returning nil when it cannot: 404 for an unknown id / empty console, 502
// for a server whose connection cannot be established (already scrubbed of
// DSN secrets by buildBundle).
func (s *Server) resolveOr(w http.ResponseWriter, r *http.Request) *bundle {
	b, err := s.resolve(r)
	if err == nil {
		return b
	}
	status := http.StatusBadGateway
	if errors.Is(err, ErrUnknownServer) || errors.Is(err, errNoServers) {
		status = http.StatusNotFound
	}
	writeJSONError(w, status, err.Error())
	return nil
}

// selectedEntry returns the registry entry behind the request's effective
// server selection (header, or the default when absent), for capability
// hints that need registry-only fields (e.g. SourceDSN) a bundle doesn't
// carry. False for the boot entry (not in the registry) or an unresolvable
// selection — callers must treat that as "no hint available", not an error.
func (s *Server) selectedEntry(r *http.Request) (ServerEntry, bool) {
	id := r.Header.Get(serverHeader)
	if id == "" {
		id = s.cm.defaultID()
	}
	if id == "" || id == bootServerID {
		return ServerEntry{}, false
	}
	return s.cm.reg.Get(id)
}

// buildHandler wires the route tree and middleware chain:
//   - host guard on EVERY request (DNS-rebinding defense)
//   - three static security headers on every response
//   - the static shell and assets are served without a token, so a browser
//     can load the page and read its bootstrap token from the URL
//   - every /api/* route except healthz, the auth probe, and login requires a
//     credential (static token or login session), presented as a Bearer
//     header or as the HttpOnly session cookie a login sets (#1370; see
//     tokenMiddleware for the precedence and the cookie CSRF belt)
func (s *Server) buildHandler() http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("GET /api/status", s.handleStatus)
	api.HandleFunc("GET /api/capacity", s.handleCapacity)
	api.HandleFunc("GET /api/series", s.handleSeries)
	api.HandleFunc("GET /api/coverage", s.handleCoverage)
	api.HandleFunc("GET /api/capture-status", s.handleCaptureStatus)
	api.HandleFunc("GET /api/uncaptured-tables", s.handleUncapturedTables)
	api.HandleFunc("GET /api/schemas", s.handleSchemas)
	api.HandleFunc("GET /api/events", s.handleEvents)
	// Whether the index gained a row since the Overview last asked (#1801):
	// no row data, so the page can ask every few seconds without re-reading
	// (and auditing) the events list each time.
	api.HandleFunc("GET /api/events/head", s.handleEventsHead)
	// DDL history (#1443): the schema_changes table of the selected server,
	// read-only, same caps and scope rules as the events browser.
	api.HandleFunc("GET /api/schema-changes", s.handleSchemaChanges)
	api.HandleFunc("POST /api/recover", s.recordAction("recover", s.handleRecover))
	api.HandleFunc("POST /api/recover-cascade", s.recordAction("recover-cascade", s.handleRecoverCascade))
	api.HandleFunc("GET /api/capabilities", s.handleCapabilities)
	api.HandleFunc("GET /api/reconstruct", s.recordAction("reconstruct", s.handleReconstruct))
	// Storage surfaces (read-only): the selected server's baseline snapshot
	// listing, and the process's ambient AWS credential signals (presence
	// booleans and non-secret names — never values).
	api.HandleFunc("GET /api/baselines", s.handleBaselines)
	api.HandleFunc("GET /api/baselines/files", s.handleBaselineFiles)
	api.HandleFunc("GET /api/baselines/download", s.handleBaselineDownload)
	api.HandleFunc("GET /api/views.sql", s.handleViewsSQL)
	api.HandleFunc("GET /api/dashboards", s.handleDashboards)
	api.HandleFunc("POST /api/sql", s.recordAction("sql", s.handleSQL))
	api.HandleFunc("GET /api/sql", s.handleSQLInfo)
	// Server groups (#3929): a name over servers that hold the same tables,
	// and one statement over all of them.
	api.HandleFunc("GET /api/server-groups", s.handleServerGroupsList)
	api.HandleFunc("PUT /api/server-groups/{name}", s.recordAction("server-group", s.handleServerGroupPut))
	api.HandleFunc("DELETE /api/server-groups/{name}", s.recordAction("server-group", s.handleServerGroupDelete))
	api.HandleFunc("POST /api/server-groups/{name}/sql", s.recordAction("sql", s.handleServerGroupSQL))
	// The sandboxed SQL panel (#1177). Registered unconditionally so the
	// route's refusal (403 with the opt-in hint) is actionable; the real gate
	// is inside the handler, like the monitor/baseline-trigger verbs.
	api.HandleFunc("GET /api/storage", s.handleStorageInfo)
	api.HandleFunc("GET /api/profiles", s.handleProfiles)
	// Access profiles (#1445): author the flags, profiles and rules that a
	// data profile enforces, on the selected server's index. The one console
	// write that lands in an index database; see access_profiles_api.go for
	// the rules it runs under. Every verb is a POST with a JSON body (a
	// flag's key is four values, which have no place in a path).
	api.HandleFunc("GET /api/access-profiles", s.handleAccessProfilesGet)
	api.HandleFunc("POST /api/access-profiles/flags", s.recordAction("access-profiles", s.handleAccessFlagAdd))
	api.HandleFunc("POST /api/access-profiles/flags/remove", s.recordAction("access-profiles", s.handleAccessFlagRemove))
	api.HandleFunc("POST /api/access-profiles/profiles", s.recordAction("access-profiles", s.handleAccessProfileAdd))
	api.HandleFunc("POST /api/access-profiles/profiles/remove", s.recordAction("access-profiles", s.handleAccessProfileRemove))
	api.HandleFunc("POST /api/access-profiles/rules", s.recordAction("access-profiles", s.handleAccessRuleAdd))
	api.HandleFunc("POST /api/access-profiles/rules/remove", s.recordAction("access-profiles", s.handleAccessRuleRemove))
	// Usage-telemetry opt-out: read the machine-wide state, and toggle it (a
	// local config write, not a data write). Every console daemon beacons
	// (#1362), so every embedding binary wires a live TelemetryController —
	// watch the full client, serve a consent-only adapter — and the toggle
	// stops the running process's beacons immediately.
	api.HandleFunc("GET /api/telemetry", s.handleTelemetryGet)
	api.HandleFunc("POST /api/telemetry", s.handleTelemetrySet)
	// Server management: CRUD over the local registry file (never a DB write)
	// plus a write-free test-connection probe. Same token + host guard as the
	// data endpoints.
	api.HandleFunc("GET /api/servers", s.handleServersList)
	api.HandleFunc("POST /api/servers", s.handleServersCreate)
	api.HandleFunc("POST /api/servers/test", s.handleServersTest)
	// Connect (#1803): one call that checks the database and starts capturing,
	// and the half-filled form kept while somebody goes to run the SQL on it.
	api.HandleFunc("POST /api/servers/check", s.handleServersCheck)
	api.HandleFunc("POST /api/servers/identify", s.handleServersIdentify)
	api.HandleFunc("POST /api/servers/identify-postgres", s.handleServersIdentifyPG)
	api.HandleFunc("GET /api/servers/draft", s.handleConnectDraftGet)
	api.HandleFunc("PUT /api/servers/draft", s.handleConnectDraftPut)
	api.HandleFunc("DELETE /api/servers/draft", s.handleConnectDraftDelete)
	api.HandleFunc("GET /api/servers/{id}", s.handleServersGet)
	api.HandleFunc("PUT /api/servers/{id}", s.handleServersUpdate)
	api.HandleFunc("PATCH /api/servers/{id}", s.handleServersPatch)
	api.HandleFunc("DELETE /api/servers/{id}", s.handleServersDelete)
	api.HandleFunc("POST /api/servers/{id}/test", s.handleServersTest)
	api.HandleFunc("GET /api/servers/{id}/route-grants", s.handleRouteGrants)
	api.HandleFunc("PUT /api/servers/{id}/route", s.recordAction("route-user", s.handleRouteUserPut))
	api.HandleFunc("DELETE /api/servers/{id}/route", s.recordAction("route-user", s.handleRouteUserDelete))
	api.HandleFunc("GET /api/servers/{id}/hidden", s.handleHiddenGet)
	api.HandleFunc("PUT /api/servers/{id}/hidden", s.recordAction("hidden-rules", s.handleHiddenPut))
	api.HandleFunc("PUT /api/servers/{id}/sql-mode", s.recordAction("sql-mode", s.handleSQLModePut))
	api.HandleFunc("PUT /api/servers/{id}/port-login", s.recordAction("port-login", s.handlePortLoginPut))
	api.HandleFunc("DELETE /api/servers/{id}/port-login", s.recordAction("port-login", s.handlePortLoginDelete))
	// Monitor verbs: 403 unless this process is a control-plane supervisor
	// (`bintrail-console watch`). The standalone console stays read-only.
	api.HandleFunc("POST /api/servers/{id}/monitor/start", s.handleMonitorStart)
	api.HandleFunc("POST /api/servers/{id}/monitor/stop", s.handleMonitorStop)
	api.HandleFunc("POST /api/servers/{id}/source-login", s.handleSourceLogin)
	api.HandleFunc("GET /api/servers/{id}/monitor", s.handleMonitorStatus)
	api.HandleFunc("GET /api/servers/{id}/first-run", s.handleFirstRun)
	// Baseline trigger: enqueue an in-process baseline (dump→convert→upload) for
	// a monitored server. 403 unless the watch daemon opted in
	// (BINTRAIL_CONSOLE_BASELINE_TRIGGER=1). GET polls the running/last state.
	api.HandleFunc("POST /api/servers/{id}/baseline", s.recordAction("baseline", s.handleBaselineTrigger))
	api.HandleFunc("GET /api/servers/{id}/baseline", s.handleBaselineStatus)
	// The size of a full read, before one is started (#3442): server add says it.
	api.HandleFunc("GET /api/servers/{id}/baseline/estimate", s.handleBaselineEstimate)
	api.HandleFunc("POST /api/servers/{id}/baseline/restore", s.recordAction("baseline-restore", s.handleBaselineRestore))
	api.HandleFunc("GET /api/servers/{id}/baseline/restore", s.handleBaselineRestoreStatus)
	api.HandleFunc("GET /api/servers/{id}/copy-jobs", s.handleCopyJobs)
	api.HandleFunc("POST /api/servers/{id}/deleted-rows/erase", s.recordAction("erase-deleted-rows", s.handleEraseDeletedRows))
	// Per-server backup schedule (#1442): save or remove the timer. Its state
	// rides on GET /api/baselines. 403 unless this process runs the loop.
	// GET reads one server's schedule alone, for the terminal.
	api.HandleFunc("GET /api/servers/{id}/backup-schedule", s.handleBackupScheduleGet)
	api.HandleFunc("PUT /api/servers/{id}/backup-schedule", s.recordAction("backup-schedule", s.handleBackupScheduleUpdate))
	api.HandleFunc("DELETE /api/servers/{id}/backup-schedule", s.recordAction("backup-schedule", s.handleBackupScheduleDelete))
	api.HandleFunc("POST /api/servers/{id}/sql-export", s.recordAction("sql-export", s.handleSQLExportTrigger))
	api.HandleFunc("GET /api/servers/{id}/sql-export", s.handleSQLExportStatus)
	api.HandleFunc("GET /api/servers/{id}/sql-export/download", s.handleSQLExportDownload)
	// Schema-snapshot refresh (#1296): re-read the source's column layout and
	// restart that server's stream onto it — the remedy the capture-degraded
	// banner names, which had no button anywhere before. 403 unless this
	// process runs the control plane.
	// Hyphen, not underscore: telemetry's sanitizeCommand rejects anything
	// outside [a-z0-9-] and files it under "other", which would lose this
	// action's signal entirely.
	api.HandleFunc("POST /api/servers/{id}/schema-snapshot", s.recordAction("schema-snapshot", s.handleSchemaSnapshotTrigger))
	api.HandleFunc("GET /api/servers/{id}/schema-snapshot", s.handleSchemaSnapshotStatus)
	// Capture-skip acknowledgement (#1314): retire a monotonic skip tally that
	// otherwise renders its alarm forever. Header-selected like /api/status —
	// see the handler on why it is not a /api/servers/{id} route.
	api.HandleFunc("POST /api/capture-skips/ack", s.recordAction("capture-skips-ack", s.handleCaptureSkipsAck))
	api.HandleFunc("POST /api/servers/{id}/verify", s.recordAction("verify", s.handleVerifyTrigger))
	api.HandleFunc("GET /api/servers/{id}/verify", s.handleVerifyStatus)
	api.HandleFunc("GET /api/servers/{id}/verify/explain", s.handleVerifyExplain)
	api.HandleFunc("GET /api/servers/{id}/verify/history", s.handleVerifyHistory)
	// Global built-in-rotation policy: read the effective settings; PUT an
	// override (refused on the read-only console — only the watch daemon runs
	// the loop that consumes it).
	api.HandleFunc("GET /api/rotation", s.handleRotationGet)
	api.HandleFunc("PUT /api/rotation", s.handleRotationUpdate)
	api.HandleFunc("GET /api/backup-settings", s.handleBackupSettingsGet)
	api.HandleFunc("PUT /api/backup-settings/servers/{id}", s.handleBackupSettingsServerUpdate)
	api.HandleFunc("PUT /api/backup-settings/daemon/{key}", s.handleBackupSettingsDaemonUpdate)
	api.HandleFunc("GET /api/servers/{id}/snapshot-expiry", s.handleSnapshotExpiry)
	// Authenticated auth verbs. Registered on the inner mux so a forgotten
	// root registration breaks login, never security (ServeMux specificity
	// keeps them under the tokenMiddleware-wrapped /api/ catch-all).
	api.HandleFunc("POST /api/auth/logout", s.handleLogout)
	api.HandleFunc("POST /api/auth/password", s.handlePasswordChange)
	// Managed MCP token (#1052): status / generate-or-rotate / revoke, all
	// behind the same credential as every /api route. Values never serialize
	// except the one-time plaintext in the generate response.
	api.HandleFunc("GET /api/mcp-token", s.handleMCPTokenGet)
	api.HandleFunc("POST /api/mcp-token", s.handleMCPTokenGenerate)
	api.HandleFunc("DELETE /api/mcp-token", s.handleMCPTokenRevoke)
	// Embedded time-travel port (#1446): where it listens and whether it is
	// on, so the Connect page can show a ready-to-copy mysql line. Read-only;
	// the token that authenticates the port is never serialized.
	// The memory SQL on the copy runs with (#2210), saved here and applied
	// to the next statement.
	api.HandleFunc("GET /api/sql-settings", s.handleSQLSettingsGet)
	api.HandleFunc("PUT /api/sql-settings", s.recordAction("sql-settings", s.handleSQLSettingsPut))
	api.HandleFunc("GET /api/flashback", s.handleFlashbackGet)
	api.HandleFunc("GET /api/flashback/cert", s.handleFlashbackCert)
	api.HandleFunc("GET /api/router", s.handleRouterGet)
	api.HandleFunc("GET /api/pg-router", s.handlePGRouterGet)
	api.HandleFunc("PUT /api/flashback", s.handleFlashbackPut)
	api.HandleFunc("POST /api/flashback/password", s.handleFlashbackPassword)
	api.HandleFunc("PUT /api/flashback/monitor-login", s.handleFlashbackMonitorLogin)
	api.HandleFunc("DELETE /api/flashback/monitor-login", s.handleFlashbackMonitorLogin)

	root := http.NewServeMux()
	root.HandleFunc("GET /api/healthz", s.handleHealthz) // unauthenticated liveness
	// The same answer, for a readiness check that must tell this daemon
	// from one that waits for its turn (BINTRAIL_CONSOLE_STANDBY): that one
	// answers /api/healthz too, and nothing here.
	root.HandleFunc("GET /api/active", s.handleHealthz)
	// Pre-auth surface (still behind hostGuard): the auth-mode probe the SPA
	// boots from, and login itself.
	root.HandleFunc("GET /api/auth", s.handleAuthInfo)
	root.HandleFunc("POST /api/auth/login", s.handleLogin)
	root.HandleFunc("POST /api/auth/setup", s.handleSetup) // first-run, loopback-only, self-disables
	// External auth provider (ext seam): mounted UNAUTHENTICATED at
	// extAuthPrefix, behind hostGuard and securityHeaders only. The provider
	// owns its own CSRF/state protection, and the console's login rate
	// limiter does not cover these routes. ServeMux specificity keeps this
	// subtree more specific than the tokenMiddleware-wrapped "/api/"
	// catch-all; with no provider installed the path falls into that
	// catch-all and 401s — the desired behavior for the stock binary.
	if p := ext.ConsoleAuth(); p != nil {
		// withRequestWriter: the session issuer is handed the response
		// writer alone, and names the login cookie for the address the
		// browser opened (#2833), which only the request says.
		root.Handle(extAuthPrefix, withRequestWriter(p.Handler(extAuthPrefix, s.extSessionIssuer())))
	}
	// Extension views (ext seam): an embedding distribution can contribute
	// additional console views. Each one's static assets mount UNAUTHENTICATED on
	// root at /ext/<id>/ (behind hostGuard + securityHeaders only — code always
	// ships, only data is gated), and its data routes mount on the inner api mux
	// at /api/ext/<id>/ so they inherit tokenMiddleware, wrapped in rbacViewGuard
	// so the whole surface is refused (403) while an RBAC profile is active. The
	// id flows into both URL paths and a DOM route, so an invalid or duplicate one
	// is skipped by mountableExtensions (logged, not mounted) rather than
	// producing a broken/injectable route or panicking this mux on a repeated
	// pattern.
	for _, p := range mountableExtensions(ext.ConsoleViews(), "view", true) {
		staticPrefix := "/ext/" + p.ID() + "/"
		dataPrefix := "/api/ext/" + p.ID() + "/"
		root.Handle(staticPrefix, p.StaticHandler(staticPrefix))
		api.Handle(dataPrefix, s.rbacViewGuard(p.DataHandler(dataPrefix, s.consoleQueryContext)))
	}
	// Extension settings panels (ext seam): the administration sibling of the
	// views above, mounted at /ext-settings/<id>/ (static, unauthenticated) and
	// /api/ext-settings/<id>/ (data, behind tokenMiddleware and then
	// authzMiddleware, which requires settings:read to GET and settings:write to
	// mutate). NOT wrapped in rbacViewGuard, unlike a view: a panel gets no
	// database — only the caller's identity and grants — so the redaction concern
	// that withholds the view surface under a data profile does not apply, and
	// refusing it there would lock out the very administrator who carries a
	// profile. The first segment differs from the view mounts, so a panel and a
	// view may share an id without colliding.
	for _, p := range mountableExtensions(ext.ConsoleSettings(), "settings panel", true) {
		staticPrefix := "/ext-settings/" + p.ID() + "/"
		dataPrefix := "/api/ext-settings/" + p.ID() + "/"
		root.Handle(staticPrefix, p.StaticHandler(staticPrefix))
		api.Handle(dataPrefix, p.DataHandler(dataPrefix, s.consoleSettingsContext))
	}
	// credential on all other /api/* (tokenMiddleware), then per-session
	// authorization (authzMiddleware). authz is inert for policy-less sessions —
	// the static token, the password login, and every OSS session — so this only
	// enforces when an EE build attaches a policy via the session-issuer seam.
	root.Handle("/api/", s.tokenMiddleware(s.authzMiddleware(apiGuard(api))))
	// MCP endpoint (#1039): the read-only tools over Streamable HTTP,
	// token-authenticated (static or UI-managed — #1052), routed per server
	// by URL path. Carries its own auth check (tokens only, no sessions —
	// see mcp.go) instead of tokenMiddleware, and sits on root so it
	// inherits hostGuard + securityHeaders.
	mcpH := s.mcpHandler()
	root.Handle("/mcp", mcpH)
	root.Handle("/mcp/{server}", mcpH)
	// Trailing-slash tolerance: {server} requires a NON-EMPTY segment, so
	// without these two patterns "/mcp/" and "/mcp/<name>/" fell through to
	// the SPA catch-all below — and an MCP client that got the web page with
	// a 200 died on "unsupported content type" (the most common hand-edit a
	// pasted address suffers; observed live 2026-08-23). {$} pins the empty
	// tail to the same handler; PathValue("server") is "" on the first (the
	// default server, same as bare /mcp) and the name on the second.
	root.Handle("/mcp/{$}", mcpH)
	root.Handle("/mcp/{server}/{$}", mcpH)
	root.Handle("/", assetHandler()) // static shell + assets

	return s.hostGuard(securityHeaders(root))
}

// Handler returns the fully assembled HTTP handler. Exposed for tests.
func (s *Server) Handler() http.Handler { return s.mux }

// Token returns the static automation token — never the UI-managed MCP
// token (the flashback port depends on that distinction). Empty in
// password-only mode.
func (s *Server) Token() string { return s.token }

// PasswordLogin reports whether a console password was configured at boot —
// the cmd layer keys its banner wording on it.
func (s *Server) PasswordLogin() bool { return s.passwordCfg }

// NeedsSetup reports whether the console is in first-run setup: no credential
// at all, on a loopback bind (or a non-loopback bind the operator marked
// access-controlled via --allow-setup), so the operator must create a password
// in the browser (via the unauthenticated /api/auth/setup endpoint). The cmd
// layer uses it to print "create your password" instead of a URL with a token.
func (s *Server) NeedsSetup() bool { return s.setupAllowed() }

// URL returns the bootstrap URL the operator opens in a browser. Token mode
// includes the jupyter-style ?token=; password mode omits it (printing a live
// credential into logs and shell history serves no one when the login form is
// the entry point). The scheme follows TLS.
func (s *Server) URL() string {
	scheme := "http"
	if s.tlsConf != nil {
		scheme = "https"
	}
	if s.passwordCfg || s.token == "" {
		return fmt.Sprintf("%s://%s/", scheme, displayHost(s.listen))
	}
	return fmt.Sprintf("%s://%s/?token=%s", scheme, displayHost(s.listen), s.token)
}

// Listen binds the configured address and returns the listener synchronously,
// so a caller can fail fast on a port conflict before reporting the server as
// ready (the standalone command blocks on Run, but `bintrail-console watch`
// starts the server in a goroutine and must surface a bind error up front).
func (s *Server) Listen() (net.Listener, error) {
	return net.Listen("tcp", s.listen)
}

// httpServer builds the http.Server Serve runs. Split out so tests can assert
// the timeout posture without binding a socket.
//
// ReadTimeout bounds a slow-dripped request from an unauthenticated client
// (slowloris): MaxBytesReader caps body SIZE, not time, so without it a
// 1-byte-per-minute POST to /api/auth/login would pin a goroutine and an fd
// forever (#848). Authenticated surfaces that legitimately outlive it — the
// /api handlers (recover/verify/reconstruct can run long against S3 archives)
// and /mcp (hanging streamable-HTTP SSE GETs) — clear the connection read
// deadline once the credential has been verified (see apiGuard and
// mcpHandler); pre-auth traffic keeps the full deadline.
//
// WriteTimeout is deliberately absent: it is a whole-response deadline, and
// it would sever exactly those long responses and /mcp SSE streams mid-write.
// IdleTimeout only reaps keep-alive connections BETWEEN requests, so it is
// safe everywhere.
func (s *Server) httpServer() *http.Server {
	return &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		TLSConfig:         s.tlsConf,
	}
}

// Serve serves on ln and blocks until ctx is cancelled, then shuts the server
// down gracefully (5s drain). It takes ownership of ln (Shutdown closes it).
// Lazily-opened registry connections are closed on the way out; the boot
// entry's db belongs to the cmd layer and its deferred Close.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	defer s.cm.CloseAll()
	s.publishLocalAccess()
	defer s.withdrawLocalAccess()
	srv := s.httpServer()
	if s.series != nil {
		go s.series.Run(ctx)
	}

	errCh := make(chan error, 1)
	go func() {
		var err error
		if s.tlsConf != nil {
			// Cert/key already live in TLSConfig; ServeTLS's file args are
			// unused. http/2 comes along automatically.
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

// Run binds and serves, blocking until ctx is cancelled, then shuts down
// gracefully. Returns the bind/serve error, or nil on a clean shutdown.
func (s *Server) Run(ctx context.Context) error {
	ln, err := s.Listen()
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

// displayHost turns a bind address into a browser-reachable host:port,
// rewriting wildcard binds to a concrete loopback address and bracketing IPv6.
func displayHost(listen string) string {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen
	}
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "[::1]"
	default:
		if ip := net.ParseIP(host); ip != nil && strings.Contains(host, ":") {
			host = "[" + host + "]" // bracket IPv6 literals
		}
	}
	return host + ":" + port
}

// bindRefusalError is the refusal of a credential-less non-loopback bind. It
// is a configuration problem, and says so to telemetry, which would otherwise
// count it as unknown.
type bindRefusalError struct{ msg string }

func (e bindRefusalError) Error() string          { return e.msg }
func (e bindRefusalError) TelemetryClass() string { return telemetry.ClassConfigInvalid }

// ShownToAnyone: the text names only the bind address and the fix, so watch's
// startup-failure page may show it on a bind it does not trust.
func (bindRefusalError) ShownToAnyone() bool { return true }

// bindRefusal names the running command's own flags (empty = serve's), and
// the environment variables both commands read.
func bindRefusal(listen, tokenFlag, allowSetupFlag string) error {
	if tokenFlag == "" {
		tokenFlag = "--token"
	}
	if allowSetupFlag == "" {
		allowSetupFlag = "--allow-setup"
	}
	return bindRefusalError{fmt.Sprintf("authentication is required when binding to a non-loopback address %q: set a web interface password with `bintrail-console user set-password`, set %s / BINTRAIL_CONSOLE_TOKEN for automation, or pass %s (or set BINTRAIL_CONSOLE_ALLOW_SETUP=1) if this bind is access-controlled (e.g. published only on the host's loopback)", listen, tokenFlag, allowSetupFlag)}
}
