package consoleapp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/shim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// routerCmd is the MySQL-protocol port and its read routing as a process of
// its own (#2084). Inside watch the port shares a process with capture: a
// daemon restart drops every routed connection, and the statements that go
// to the copy are kept to two at a time so they cannot starve capture. Here
// the same port, with the same routing rules, runs beside the daemon with
// ceilings of its own, so its pool of workers is as large as what it was
// given allows.
//
// It asks the capture process nothing. It reads the files the daemon keeps
// (the servers and the port's password), never writes them, and opens its own
// connections to each server's index and source.
var routerCmd = &cobra.Command{
	Use:   "router",
	Short: "Serve the MySQL-protocol port with Engine Routing, as a service of its own beside the one that captures",
	Long: `Starts a MySQL-protocol port that applications connect to in place of their
MySQL server. Each statement goes to the server's source MySQL, except SELECTs
whose plan says they are expensive, which run on the copy.

It runs beside 'bintrail-console watch', not inside it: restarting capture does
not drop its connections, and a statement that runs out of memory here cannot
take capture with it. It reads the servers the web interface
manages and never writes them. Connect with the server's id or name as the
user, and the access token (or the port password created in the web interface)
as the password.

How many statements run on the copy at once, and with how many threads each,
is worked out from the cores and the memory this process may use: give the
service its own ceilings (cpus and mem_limit in Docker, CPUQuota and MemoryMax
under systemd) and it uses all of them; without them it takes half of the
machine, since capture uses the machine too. --concurrency sets the number
of statements by hand. When every worker is busy a
statement waits its turn, in the order it arrived, for as long as its client
stays connected: many clients at once are slower, not refused. Give
--max-wait a time (30s) to refuse one with an error past it.

Example:
  BINTRAIL_CONSOLE_TOKEN=... bintrail-console router --listen 127.0.0.1:3309`,
	Args: cobra.NoArgs,
	RunE: runRouter,
}

// defaultRouterListen is the MySQL port: the router is the only process
// that serves it.
const defaultRouterListen = "127.0.0.1:3309"

// How many clients may be connected to the MySQL port at once (#3162): the
// PostgreSQL router's numbers (defaultPGRouterMaxConns), since both are the
// port applications connect to. A connected client that runs nothing costs
// a goroutine; what runs at once is the pool's business, not this limit's.
const (
	defaultRouterMaxConns = 256
	maxRouterMaxConns     = 1024
)

func init() {
	addRouterFlags(routerCmd)
	rootCmd.AddCommand(routerCmd)
}

func addRouterFlags(cmd *cobra.Command) {
	def := readrouter.DefaultPolicy()
	f := cmd.Flags()
	f.String("listen", defaultRouterListen, "Address the MySQL-protocol port listens on (host:port). Env BINTRAIL_ROUTER_LISTEN.")
	f.String("metrics-addr", "", "Address to expose Prometheus metrics on (e.g. 127.0.0.1:9091); empty = none. The same address answers /status, the router's numbers as JSON, which the web interface reads when it is given this address (BINTRAIL_CONSOLE_ROUTER_URL). On an address of this machine (127.0.0.1, ::1, localhost) /status asks for no password; on any other it answers only with the token in BINTRAIL_ROUTER_STATUS_TOKEN (or _FILE), and refuses every request without one. /metrics and /readyz ask for none. Not the capture process's address: each process serves its own. Env BINTRAIL_ROUTER_METRICS_ADDR.")
	f.String("token", "", "Access token: one more password for the port, beside the one created in the web interface. It does not open the port: the port is open while the MySQL port is turned on in the web interface, and closed when it is turned off there. Env BINTRAIL_CONSOLE_TOKEN.")
	f.String("servers-file", "", "Path to the server registry the web interface manages (default ~/.config/bintrail/console-servers.yaml). Read, never written. Env BINTRAIL_CONSOLE_SERVERS.")
	f.String("auth-file", "", "Path to the web interface auth file, when it is not the default: only so a statement cannot read it through a copy directory that contains it. Env BINTRAIL_CONSOLE_AUTH.")
	f.String("console-url", "", "Address of the web interface (bintrail-console watch), e.g. http://127.0.0.1:8090: given it, the web console's login may log in to the MySQL port, over an encrypted connection, to run replication statements (CHANGE REPLICATION SOURCE TO, START REPLICA, ...), also while the port is turned off. The router sends the password the client typed to the web interface's own login, so give an address on this machine, on a private network (the Docker Compose stack's http://bintrail:8090), or https. Empty: no login may run them. Env BINTRAIL_ROUTER_CONSOLE_URL.")
	f.String("mcp-token-file", "", "Path to the managed MCP token file, when it is not the default: for the same reason as --auth-file. Env BINTRAIL_CONSOLE_MCP_TOKEN_FILE.")
	f.String("sql-memory", "", "Memory each statement on the copy may use, e.g. 4GB; default 2GB, at least 512MB. Fewer statements run at once when each may use more, unless --concurrency sets the number. Unset, the memory saved in the web interface (Settings, MySQL clients) is used, read when the router starts: a change there takes effect when the router is restarted, since how many statements run at once was worked out from it. Env BINTRAIL_CONSOLE_SQL_MEMORY.")
	f.String("concurrency", "", "How many statements run on the copy at once, 1 to 64, like innodb_thread_concurrency on a MySQL server. Empty or 0: worked out from the vCPUs and the memory this process may use (one statement per two vCPUs). A number above that is taken as said: each statement gets fewer threads, down to one, and the startup lines warn when the number can ask for more memory than there is. A higher number also divides the temporary disk statements may use past their memory into more shares, and keeps that many idle worker processes ready. The rest wait their turn. Env BINTRAIL_ROUTER_CONCURRENCY.")
	f.String("max-wait", "", "How long a statement waits for its turn on the copy when every worker is busy, e.g. 30s or 2m; past it the client gets an error (1040 on a routed connection, 1203 on one that is not). Empty or 0: no limit, it waits for as long as its client stays connected. Env BINTRAIL_ROUTER_MAX_WAIT.")
	f.Int("max-connections", defaultRouterMaxConns, fmt.Sprintf("How many clients may be connected at once, 1 to %d; one more is refused with error 1040 (Too many connections), as a MySQL server at its max_connections does. Env BINTRAIL_ROUTER_MAX_CONNECTIONS.", maxRouterMaxConns))
	f.Int("sql-port-max-rows", console.DefaultSQLPortMaxRows, "Most rows one statement returns; a result with more is refused with error 1104, not cut. Env BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS.")
	f.Bool("statement-table", false, "Keep a table of every statement shape each side answered, with how many times, how long and how many failed (values blanked, table and column names kept), and publish it on --metrics-addr /status: whoever reaches that address, with its token when one is set (BINTRAIL_ROUTER_STATUS_TOKEN), then reads the names of the tables and columns your clients query. The web interface shows it only to sessions with no data profile. Env BINTRAIL_ROUTER_STATEMENT_TABLE.")
	f.String("tls-cert", "", "Certificate file (PEM, its chain after it if it has one) the MySQL port offers to clients that ask for encryption, so they can verify it (--ssl-mode=VERIFY_CA or VERIFY_IDENTITY). Requires --tls-key. Unset, the port serves the certificate DBTrail made for it (beside the port's settings, the same across restarts; bintrail-console port cert prints it for clients to check), or, until the capture service has made it (a new installation), one made up at start that no client can verify, and DBTrail's from the moment it is made, without a restart. Read when the router starts: restart it to serve a renewed certificate. Env BINTRAIL_ROUTER_TLS_CERT.")
	f.String("tls-key", "", "Private key file (PEM, not encrypted) of --tls-cert. Requires --tls-cert. Env BINTRAIL_ROUTER_TLS_KEY.")
	f.String("drain-timeout", defaultDrainTimeout.String(), "When the router is stopped (SIGTERM), how long the statements still running have to finish, e.g. 30s or 2m. It first reports itself not ready (/readyz), takes no new connections and closes the idle ones; past this time each statement still running is stopped and its client gets error 1053 (server shutdown). 0: stop them at once, still with 1053. A second SIGTERM stops them at once too. Whatever stops the router (docker compose's stop_grace_period, Kubernetes' terminationGracePeriodSeconds, systemd's TimeoutStopSec) must wait a few seconds longer than this. Env BINTRAIL_ROUTER_DRAIN_TIMEOUT.")
	addFeedMirrorFlags(cmd, "BINTRAIL_ROUTER_PORT_FEED_S3", "BINTRAIL_ROUTER_PORT_FEED_DIR", routerFeedDiskMore)
	f.Bool("route-read-only", true, "On unless set to false (--route-read-only=false, BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0). Refuse every statement that is not a read, and never send it to the source. It reads the statement's text, so it cannot see a stored function that writes: the forwarding account's grants are the guard for that. Env BINTRAIL_CONSOLE_ROUTE_READ_ONLY.")
	f.Float64("route-cost-threshold", def.CostThreshold, "A SELECT whose plan query_cost is at least this goes to the copy (a point lookup costs about 1; a full scan over 200k rows about 20000). 0 disables the cost rule. Env BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD.")
	f.Int64("route-scan-rows", def.ScanRows, "A SELECT whose plan has a full table scan over at least this many rows goes to the copy (on a MariaDB source, whose plans carry no comparable cost, a full index scan too, a range of an index over at least this many rows unless a LIMIT under it ends the read, and a plan whose joins read at least this many rows in all). 0 disables the scan rule. Env BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS.")
}

// routerSettings is what the router starts with, flags and environment
// resolved.
type routerSettings struct {
	Listen       string
	MetricsAddr  string
	Token        string
	ServersFile  string
	AuthFile     string
	MCPTokenFile string
	// ConsoleURL is the web interface's address for the console login on the
	// port (#3257), "" when none.
	ConsoleURL     string
	SQLMemory      string // "" = the default; else "<n>MiB"
	SQLPortMaxRows int
	// Concurrency is how many statements run on the copy at once as the
	// operator set it, 0 when the machine decides.
	Concurrency int
	// MaxWait is how long a statement waits for a worker of the copy:
	// sqlsandbox.NoMaxWait unless a bound was given.
	MaxWait time.Duration
	// MaxConns is how many clients may be connected at once (#3162).
	MaxConns int
	Policy   readrouter.Policy
	ReadOnly bool
	// StatementTable keeps and publishes the per-statement table (#2360).
	StatementTable bool
	// WorkerSpillRoom is sqlsandbox.Config.SpillRoom. The MySQL router leaves
	// it 0; the PostgreSQL router, which shares this start-up, sets it.
	WorkerSpillRoom int64
	// TLS is the certificate the port offers (#2636), nil when none is set:
	// the port then offers one made up at start.
	TLS *shim.PortTLS
	// pendingCert is set when TLS waits for the certificate DBTrail makes for
	// the port (routerUseMadeCert); its wait runs with the router.
	pendingCert *pendingPortCert
	// DrainTimeout is how long running statements have to finish when the
	// router is stopped (port_drain.go, #3585).
	DrainTimeout time.Duration
	// drain is the router's stop, made from DrainTimeout where it starts.
	drain *portDrain
	// Feed is where the router brings its copies from (port_feed_mirror.go,
	// #3585); off, it reads them from the state folder.
	Feed feedMirrorSettings
}

// routerSettingsFrom resolves the router's flags with the environment, a
// flag winning over a variable, and refuses what cannot mean what was
// typed. Most variables are the capture daemon's own, so one environment
// file serves both; the address is the router's.
func routerSettingsFrom(cmd *cobra.Command) (routerSettings, error) {
	f := cmd.Flags()
	str := func(flag, env string) string {
		v, _ := f.GetString(flag)
		if !f.Changed(flag) {
			if e := os.Getenv(env); e != "" {
				v = e
			}
		}
		return v
	}
	st := routerSettings{
		Listen:       str("listen", "BINTRAIL_ROUTER_LISTEN"),
		MetricsAddr:  str("metrics-addr", "BINTRAIL_ROUTER_METRICS_ADDR"),
		Token:        str("token", "BINTRAIL_CONSOLE_TOKEN"),
		ServersFile:  str("servers-file", "BINTRAIL_CONSOLE_SERVERS"),
		AuthFile:     str("auth-file", "BINTRAIL_CONSOLE_AUTH"),
		MCPTokenFile: str("mcp-token-file", "BINTRAIL_CONSOLE_MCP_TOKEN_FILE"),
	}
	var urlErr error
	if st.ConsoleURL, urlErr = checkConsoleURL("BINTRAIL_ROUTER_CONSOLE_URL (--console-url)", str("console-url", "BINTRAIL_ROUTER_CONSOLE_URL")); urlErr != nil {
		return st, urlErr
	}
	if st.ServersFile == "" {
		st.ServersFile = console.DefaultRegistryPath()
	}
	var feedErr error
	if st.Feed, feedErr = feedMirrorFromFlags(cmd, "BINTRAIL_ROUTER_PORT_FEED_S3", "BINTRAIL_ROUTER_PORT_FEED_DIR", filepath.Dir(st.ServersFile)); feedErr != nil {
		return st, feedErr
	}
	if _, port, err := net.SplitHostPort(st.Listen); err != nil {
		return st, fmt.Errorf("--listen %q is not an address: want host:port, e.g. %s", st.Listen, defaultRouterListen)
	} else if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return st, fmt.Errorf("--listen %q: %q is not a port number (1 to 65535)", st.Listen, port)
	}
	var err error
	if st.SQLMemory, err = sqlMemoryFrom(cmd); err != nil {
		return st, err
	}

	if st.Concurrency, err = parseRouterConcurrency(str("concurrency", "BINTRAIL_ROUTER_CONCURRENCY")); err != nil {
		return st, err
	}
	if st.MaxWait, err = parseRouterMaxWait(str("max-wait", "BINTRAIL_ROUTER_MAX_WAIT")); err != nil {
		return st, err
	}
	drainName := "--drain-timeout"
	if !f.Changed("drain-timeout") && os.Getenv("BINTRAIL_ROUTER_DRAIN_TIMEOUT") != "" {
		drainName = "BINTRAIL_ROUTER_DRAIN_TIMEOUT"
	}
	if st.DrainTimeout, err = parseDrainTimeout(drainName, str("drain-timeout", "BINTRAIL_ROUTER_DRAIN_TIMEOUT")); err != nil {
		return st, err
	}
	st.MaxConns, _ = f.GetInt("max-connections")
	connsName := "--max-connections"
	if !f.Changed("max-connections") {
		if v := os.Getenv("BINTRAIL_ROUTER_MAX_CONNECTIONS"); v != "" {
			connsName = "BINTRAIL_ROUTER_MAX_CONNECTIONS"
			if st.MaxConns, err = strconv.Atoi(strings.TrimSpace(v)); err != nil {
				return st, fmt.Errorf("%s=%q is not a whole number: it is how many clients may be connected at once", connsName, v)
			}
		}
	}
	if st.MaxConns < 1 || st.MaxConns > maxRouterMaxConns {
		return st, fmt.Errorf("%s must be between 1 and %d: it is how many clients may be connected at once", connsName, maxRouterMaxConns)
	}
	st.SQLPortMaxRows, _ = f.GetInt("sql-port-max-rows")
	rowsName := "--sql-port-max-rows"
	if !f.Changed("sql-port-max-rows") {
		if v := os.Getenv("BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS"); v != "" {
			rowsName = "BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS"
			if st.SQLPortMaxRows, err = strconv.Atoi(v); err != nil {
				return st, fmt.Errorf("%s=%q is not a number of rows", rowsName, v)
			}
		}
	}
	if st.SQLPortMaxRows < 1 {
		return st, fmt.Errorf("%s must be at least 1: it is the most rows one statement returns", rowsName)
	}

	st.ReadOnly, _ = f.GetBool("route-read-only")
	if !f.Changed("route-read-only") {
		if v := os.Getenv("BINTRAIL_CONSOLE_ROUTE_READ_ONLY"); v != "" {
			if st.ReadOnly, err = strconv.ParseBool(v); err != nil {
				return st, fmt.Errorf("BINTRAIL_CONSOLE_ROUTE_READ_ONLY=%q is not a yes or no: use 1 or true (or leave it unset) for a read-only port, 0 or false to forward writes", v)
			}
		}
	}
	st.StatementTable, _ = f.GetBool("statement-table")
	if !f.Changed("statement-table") {
		if v := os.Getenv("BINTRAIL_ROUTER_STATEMENT_TABLE"); v != "" {
			if st.StatementTable, err = strconv.ParseBool(v); err != nil {
				return st, fmt.Errorf("BINTRAIL_ROUTER_STATEMENT_TABLE=%q is not a yes or no: use 1 or true to keep the per-statement table, 0 or false (or leave it unset) not to", v)
			}
		}
	}
	st.Policy.CostThreshold, _ = f.GetFloat64("route-cost-threshold")
	if !f.Changed("route-cost-threshold") {
		if v := os.Getenv("BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD"); v != "" {
			if st.Policy.CostThreshold, err = strconv.ParseFloat(v, 64); err != nil {
				return st, fmt.Errorf("BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD: %w", err)
			}
		}
	}
	st.Policy.ScanRows, _ = f.GetInt64("route-scan-rows")
	if !f.Changed("route-scan-rows") {
		if v := os.Getenv("BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS"); v != "" {
			if st.Policy.ScanRows, err = strconv.ParseInt(v, 10, 64); err != nil {
				return st, fmt.Errorf("BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS: %w", err)
			}
		}
	}
	if math.IsNaN(st.Policy.CostThreshold) || math.IsInf(st.Policy.CostThreshold, 0) {
		return st, fmt.Errorf("--route-cost-threshold must be a number, and %v is not one a plan's cost can be compared with", st.Policy.CostThreshold)
	}
	if st.Policy.CostThreshold <= 0 && st.Policy.ScanRows <= 0 {
		return st, fmt.Errorf("--route-cost-threshold and --route-scan-rows are both 0, so no statement could ever go to the copy; set one of them")
	}
	// named is str with the name the value came from, for a refusal: the
	// flag when it was given, else the variable when it is set.
	named := func(flag, env string) (name, v string) {
		v = str(flag, env)
		switch {
		case f.Changed(flag):
			return "--" + flag, v
		case os.Getenv(env) != "":
			return env, v
		}
		return "--" + flag + " (" + env + ")", v
	}
	certName, cert := named("tls-cert", "BINTRAIL_ROUTER_TLS_CERT")
	keyName, key := named("tls-key", "BINTRAIL_ROUTER_TLS_KEY")
	if st.TLS, err = routerPortTLS(certName, cert, keyName, key); err != nil {
		return st, err
	}
	return st, nil
}

// routerPortTLS loads the certificate the port offers (#2636): none when
// neither file is given, a refusal when one is given without the other or
// either cannot be used. A refusal stops the router before it listens: a
// port that silently served the made-up certificate instead of the one set
// would look encrypted to an operator and fail every client that verifies.
func routerPortTLS(certName, cert, keyName, key string) (*shim.PortTLS, error) {
	return portTLSFiles("the MySQL port", certName, cert, keyName, key)
}

// portTLSFiles is routerPortTLS for the port named port ("the MySQL port",
// "the PostgreSQL port"): both ports load the operator's certificate the same
// way and refuse the same things (#2766).
func portTLSFiles(port, certName, cert, keyName, key string) (*shim.PortTLS, error) {
	for _, v := range []struct{ name, val string }{{certName, cert}, {keyName, key}} {
		if v.val != "" && strings.TrimSpace(v.val) == "" {
			return nil, fmt.Errorf("%s is only spaces: give the path of a PEM file, or leave it unset", v.name)
		}
	}
	cert, key = strings.TrimSpace(cert), strings.TrimSpace(key)
	switch {
	case cert == "" && key == "":
		return nil, nil
	case key == "":
		return nil, fmt.Errorf("%s is set and %s is not: %s needs both, the certificate and its private key", certName, keyName, port)
	case cert == "":
		return nil, fmt.Errorf("%s is set and %s is not: %s needs both, the certificate and its private key", keyName, certName, port)
	}
	t, err := shim.LoadPortTLS(cert, key)
	if err != nil {
		return nil, fmt.Errorf("%s's certificate (%s, %s) cannot be used: %w", port, certName, keyName, err)
	}
	return t, nil
}

// routerFlashbackConfig is how the router's port serves: routing always on,
// with no maximum copy age (a server's own lag limit, #2777, is the copy's
// to apply), and a busy copy answers error 1040. A server
// that cannot route is answered from the copy alone (#2341).
func routerFlashbackConfig(st routerSettings) flashbackConfig {
	return flashbackConfig{
		Drain:               st.drain,
		RoutePolicy:         st.Policy,
		RouteReadOnly:       st.ReadOnly,
		RouteAnyCopyAge:     true,
		RouteBusyRefuses:    true,
		RouteStatus:         true,
		FailedBindFailsPing: true,
		TLS:                 st.TLS,
		PendingCert:         st.pendingCert,
		MaxConns:            st.MaxConns,
	}
}

// newRouterConsole builds the console the port resolves servers and runs
// SQL through. No web interface is served from it and nothing captures: it
// is the daemon's view of its servers, read from the daemon's files by a
// registry that cannot write them, with a pool of SQL workers of the size
// given. The runner is returned so the caller can stop its workers.
func newRouterConsole(st routerSettings, pool console.SQLPool) (*console.Server, *sqlsandbox.Runner, error) {
	registry, err := console.LoadRegistryFollower(st.ServersFile)
	if err != nil {
		return nil, nil, err
	}
	var shape func(string) string
	if st.StatementTable {
		shape = readrouter.Fingerprint
	}
	// Fresh mode's wait for the source (#2645): environment only for now.
	freshWait, warn := console.FreshWaitSetting()
	if warn != "" {
		slog.Warn("Engine Routing: " + warn)
	}
	var positions console.SourcePositionReader
	if freshWait > 0 {
		positions = newSourcePositions()
		slog.Info("Engine Routing: in fresh mode a statement waits for the source's binary log position, up to the limit, before it reads the copy",
			"limit", freshWait)
	}
	srv, err := console.New(console.Config{
		SourcePosition: positions,
		// Whether each source logs every change, for an empty index's
		// fresh-mode warning (#3547): the router has no capture status, so
		// it reads this itself, with the entry's source account.
		SourceLogScope: newSourceLogScopes(nil),
		FreshWait:      freshWait,
		StatementShape: shape,
		Token:          st.Token,
		Registry:       registry,
		Version:        appVersion,
		// The same three files the daemon keeps a statement from reading
		// through a copy directory that contains them.
		AuthPath:     st.AuthFile,
		MCPTokenPath: st.MCPTokenFile,
		// The port's password, created in the web interface: followed only
		// when the router has no token (routerPortFile). No address is
		// given here: the router binds its own.
		FlashbackPath:          routerPortFile(st),
		FlashbackFollowsSwitch: true,
		SQLLimits:              sqlsandbox.Limits{MemoryLimit: st.SQLMemory, Threads: pool.Threads},
		SQLPoolCoresNote:       pool.CoresNote,
		SQLWorkerSpillRoom:     st.WorkerSpillRoom,
		SQLMaxInFlight:         pool.Workers,
		SQLPoolFastWorkers:     pool.Workers,
		SQLPoolFreshWorkers:    pool.FreshWorkers,
		SQLWorkerStatements:    sqlsandbox.DefaultWorkerStatements,
		SQLMaxWaiters:          routerMaxWaiters,
		SQLMaxWait:             st.MaxWait,
		SQLPortSharedSlots:     true,
		SQLPortMaxRows:         st.SQLPortMaxRows,
		KillSourceThreads:      killSourceThreads,
		// A server is served while its index is away: forwarding and the
		// copy's tables do not read it. Time travel and the events view
		// do, and fail then with the reason.
		LazyIndex: true,
		// The copies this router brings from the port feed, "" when it
		// reads them from the state folder.
		PortFeedMirrorRoot: st.Feed.Dir,
	})
	if err != nil {
		return nil, nil, err
	}
	return srv, srv.SQLSandbox(), nil
}

// routerMaxWaiters is how many statements may wait for a worker of the
// router at once (#2327). It is the only bound of a line with no time
// bound (the default, --max-wait unset): one statement more is refused at
// once with error 1040. Under --max-wait the wait is what bounds the line,
// not this number: a statement waits its turn for that long and only then
// is refused, so a refusal costs the client that wait and cannot be repeated
// in a loop. With a short line the refusal came at once, after
// the source had already been asked for the statement's plan, and clients
// that retried without a pause cost the source one EXPLAIN per attempt and
// halved what the router answered. This number only keeps a flood from
// parking without limit; each waiter is a connection that exists anyway.
const routerMaxWaiters = 4096

// routerCopySnapshotEvery is how often the age of each server's copy is read
// for the metric: a copy changes when a snapshot is taken, which is minutes
// apart at the closest.
const routerCopySnapshotEvery = 30 * time.Second

// routerCopySnapshots is what the last reading of the copies' snapshot times
// found, kept so the router's status document answers from memory: reading
// them lists folders, once per server.
type routerCopySnapshots struct {
	mu     sync.Mutex
	at     map[string]time.Time
	readAt time.Time
	// unreadable is the servers whose copy is there and could not be read,
	// with why (#3585, /readyz); readable is how many of this port's
	// servers had a copy read at the same reading.
	unreadable map[string]string
	readable   int
}

func (c *routerCopySnapshots) set(at map[string]time.Time, readAt time.Time) {
	c.setAll(at, nil, len(at), readAt)
}

func (c *routerCopySnapshots) setAll(at map[string]time.Time, unreadable map[string]string, readable int, readAt time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at, c.unreadable, c.readable, c.readAt = at, unreadable, readable, readAt
}

// unreadableIDs is the servers whose copy could not be read, sorted; nil for
// none.
func (c *routerCopySnapshots) unreadableIDs() []string {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.unreadable) == 0 {
		return nil
	}
	ids := make([]string, 0, len(c.unreadable))
	for id := range c.unreadable {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// get is the last reading and when it was taken; a zero time is "not read
// yet", which is not the same as "no server has a copy".
func (c *routerCopySnapshots) get() (map[string]time.Time, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at, c.readAt
}

// getAll is get with the copies that could not be read and how many could.
func (c *routerCopySnapshots) getAll() (map[string]time.Time, map[string]string, int, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at, c.unreadable, c.readable, c.readAt
}

// exportCopySnapshots keeps bintrail_read_routing_copy_snapshot_timestamp_seconds
// in step with the copies, until ctx ends, and leaves each reading in last
// for the status document. A server whose copy can no longer be read loses
// its series, so an alert on the age does not go on reading a number that
// stopped moving.
func exportCopySnapshots(ctx context.Context, read func(context.Context) map[string]time.Time, every time.Duration, last *routerCopySnapshots) {
	followCopyStates(ctx, func(ctx context.Context) (map[string]time.Time, map[string]error) { return read(ctx), nil }, nil, every, last, copySnapshotMetric())
}

// copySnapshotMetric is what keeps the metric in step with each reading of
// the copies (exportCopySnapshots).
func copySnapshotMetric() func(map[string]time.Time) {
	known := map[string]bool{}
	return func(now map[string]time.Time) {
		for id, at := range now {
			observe.SetCopySnapshot(id, at)
			known[id] = true
		}
		for id := range known {
			if _, ok := now[id]; !ok {
				observe.SetCopySnapshot(id, time.Time{})
				delete(known, id)
			}
		}
	}
}

// routerStatusPath is where the status document is served, on the address
// the metrics are on.
const routerStatusPath = "/status"

// routerFreshServersLine names the servers in fresh mode by their own entry
// (#2546: no choice saved, or Fresh saved), read from the registry before the
// port opened; "" for none. The line above it says who decides. fast and fresh are the pool's two
// counts: when they differ the line says the pool moved, and to what.
func routerFreshServersLine(names []string, fast, fresh int) string {
	if len(names) == 0 {
		return ""
	}
	noun, verb := "servers are", "Their statements read"
	if len(names) == 1 {
		noun, verb = "server is", "Its statements read"
	}
	sorted := slices.Clone(names)
	slices.Sort(sorted)
	pool := ""
	if fresh > 0 && fast > 0 && fresh != fast {
		runs := "run"
		if fresh == 1 {
			runs = "runs"
		}
		pool = fmt.Sprintf(" While any server is in fresh mode, %s %s at once instead of %d, to leave memory for those changes.", countOfStatements(fresh), runs, fast)
	}
	return fmt.Sprintf("Router: %d %s in fresh mode: %s. %s each table's newest captured changes over its snapshot.%s\n",
		len(names), noun, strings.Join(sorted, ", "), verb, pool)
}

// routerFreshnessLine says which answers the port gives and who decides:
// BINTRAIL_SQL_TAILS for every server (on: each table's snapshot with the
// newest captured changes laid over it, fresh mode; off: the snapshot alone,
// fast mode), or, with it unset, each server's own choice, fresh when it
// saved none. forced and read are console.SQLModeSetting's: a value that is
// set and not understood is named, and decides nothing.
func routerFreshnessLine(forced, read string) string {
	const unset = "Unset it (SQL_FRESH in the compose .env, then docker compose up -d router) to choose each server's mode on its "
	switch forced {
	case console.SQLModeForcedFresh:
		return "Router: fresh mode for every server (BINTRAIL_SQL_TAILS=" + read + "): each table's newest captured changes are laid over its snapshot, so answers are about as far behind as capture, at the cost of memory set aside for them and an update every second. " + unset + console.PageSnapshots + " page.\n"
	case console.SQLModeForcedFast:
		return "Router: fast mode for every server (BINTRAIL_SQL_TAILS=" + read + "): answers come from each table's last snapshot, as old as its last refresh, whatever is saved for a server. " + unset + console.PageSnapshots + " page.\n"
	}
	unknown := ""
	if read != "" {
		unknown = fmt.Sprintf(" (BINTRAIL_SQL_TAILS=%q is not on or off, and decides nothing)", read)
	}
	return "Router: each server answers in its own mode, fresh unless Fast was saved for it" + unknown + ". Fresh: each table's newest captured changes are laid over its snapshot, so answers are about as far behind as capture, at the cost of memory set aside for them and an update every second. Fast: answers come from each table's last snapshot, as old as its last refresh. Choose for a server on its " + console.PageSnapshots + " page in the web interface, or for every server set BINTRAIL_SQL_TAILS=on or =off (SQL_FRESH in the compose .env, then docker compose up -d router).\n"
}

// routerStatus builds the document from the numbers and the last reading of
// the copies. A server that has a copy and was sent nothing yet gets an
// entry of zeros with its snapshot: its copy's age is a number to watch
// before the first statement.
func routerStatus(st routerSettings, numbers console.RouterNumbers, last *routerCopySnapshots) console.RouterStatusDoc {
	doc := console.RouterStatusDoc{
		Version: console.RouterStatusVersion, Listen: st.Listen, ReadOnly: st.ReadOnly,
		CostThreshold: st.Policy.CostThreshold, ScanRows: st.Policy.ScanRows,
		RouterNumbers: numbers,
	}
	forced, _ := console.SQLModeSetting()
	fresh := forced == console.SQLModeForcedFresh
	doc.Fresh = &fresh
	doc.SQLModeForced = forced
	if forced != "" {
		doc.SQLModeForcedFrom = cli.PreciseOrigin("BINTRAIL_SQL_TAILS")
	}
	doc.FreshByDefault = true
	doc.PerServerMode = true
	if doc.Servers == nil {
		doc.Servers = map[string]console.RouterServerNumbers{}
	}
	at, readAt := last.get()
	if !readAt.IsZero() {
		doc.CopySnapshotsReadAt = readAt.UTC().Format(time.RFC3339)
	}
	doc.CopiesUnreadable = last.unreadableIDs()
	for id, when := range at {
		if when.IsZero() {
			continue
		}
		n, ok := doc.Servers[id]
		if !ok {
			n = console.RouterServerNumbers{Reasons: map[string]uint64{}}
		}
		n.CopySnapshot = when.UTC().Format(time.RFC3339)
		doc.Servers[id] = n
	}
	// A server the numbers did not list is not in fresh mode by its own
	// entry (those are always listed): its mode is the environment's, or it
	// has no entry (the command-line server, fast with nothing set).
	for id, n := range doc.Servers {
		if n.SQLMode != "" {
			continue
		}
		n.SQLMode, n.SQLModeFrom = "fast", console.SQLModeFromDefault
		if forced == console.SQLModeForcedFast {
			n.SQLModeFrom = console.SQLModeFromEnvironment
		}
		if fresh {
			// Not in the numbers, which list every server the copy answered
			// for: no answer since this router started, so its tails have
			// not been gathered yet.
			n.SQLMode, n.SQLModeFrom, n.SQLModeWarming = "fresh", console.SQLModeFromEnvironment, true
		}
		doc.Servers[id] = n
	}
	return doc
}

// routerStatusResolveBudget is how long the status document waits for the
// copy answers' lag to be placed before it answers with what is known:
// well under what the web interface waits for the whole document, so a
// slow index never makes a live router look down.
const routerStatusResolveBudget = 750 * time.Millisecond

// resolveCopyAgesFirst places what it can of the copy answers' lag, within
// routerStatusResolveBudget of the request, then serves next.
func resolveCopyAgesFirst(resolve func(context.Context), next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), routerStatusResolveBudget)
		resolve(ctx)
		cancel()
		next.ServeHTTP(w, r)
	})
}

// resolveCopyAgesEvery calls resolve every so often until ctx ends.
func resolveCopyAgesEvery(ctx context.Context, resolve func(context.Context), every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// Bounded: a hung index must not hold the next call off forever.
			rctx, cancel := context.WithTimeout(ctx, every)
			resolve(rctx)
			cancel()
		}
	}
}

// routerStatusHandler serves the document. numbers is read on every request.
func routerStatusHandler(st routerSettings, numbers func() console.RouterNumbers, last *routerCopySnapshots) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if err := json.NewEncoder(w).Encode(routerStatus(st, numbers(), last)); err != nil {
			slog.Warn("router: the status document could not be written", "error", err)
		}
	})
}

// routerPortConfig is routerFlashbackConfig with the switch saved in the web
// interface deciding whether statements are routed (#2341), with or without
// a token.
func routerPortConfig(st routerSettings, routingOn func() bool) flashbackConfig {
	cfg := routerFlashbackConfig(st)
	cfg.RouteSwitch = routingOn
	return cfg
}

// routerMemory settles the memory a statement may use before the pool is
// sized from it (#2341): what the router was started with, else what the
// web interface saved, else the default (st.SQLMemory left empty). It is
// read once, here: the number of workers is worked out from it, so a value
// taken later would let workers times memory pass what the service was
// given. from says where it came from, for the startup lines; err is a
// saved setting that is there and cannot be read, which the default then
// stands in for, said loudly.
func routerMemory(st *routerSettings, savedPath string) (from string, err error) {
	if st.SQLMemory != "" {
		return "set where the router is started", nil
	}
	saved, err := console.SavedSQLMemory(savedPath)
	if err != nil {
		return "the default", err
	}
	if saved == "" {
		return "the default", nil
	}
	st.SQLMemory = saved
	return "saved in the web interface, read from " + savedPath, nil
}

// routerMemoryEvery is how often the saved SQL memory is read again, to say
// when it is no longer the one applied.
const routerMemoryEvery = 30 * time.Second

// followRouterMemory says, once per value, when the memory saved in the web
// interface is no longer the one this router was sized with: it is applied
// at the next start, and until then nothing else would say why a change
// made there did nothing here. Only when the router took the saved value or
// the default; a value set where it is started decides.
func followRouterMemory(ctx context.Context, savedPath, applied string, every time.Duration, warn func(msg string, args ...any)) {
	said := applied
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		saved, err := console.SavedSQLMemory(savedPath)
		if err != nil || saved == said {
			continue
		}
		said = saved
		if saved == applied {
			continue
		}
		now := saved
		if now == "" {
			now = "the default"
		}
		warn("router: the SQL memory saved in the web interface changed and is NOT applied here yet: restart the router to apply it (how many statements run at once is worked out from it, unless --concurrency sets the number)", "saved", now, "running_with", applied)
	}
}

// routerPortFile is the saved setting the router follows: the MySQL port's,
// which the web interface writes. Its switch opens and closes the router's
// port, its password is accepted while the port is on, and its routing says
// whether statements are routed. A token the router was started with is one
// more password while the port is on. It does not open the port: a port
// nobody turned on must not open because a token is in the environment the
// router shares with the capture process (#2341).
func routerPortFile(st routerSettings) string {
	return filepath.Join(filepath.Dir(st.ServersFile), console.FlashbackFileName)
}

// routerMetricsOffLine says that the router's numbers could not be served on
// addr, and that the MySQL port is served all the same.
func routerMetricsOffLine(addr string, err error) string {
	return fmt.Sprintf("WARNING: the router's numbers and metrics are OFF: %s could not be opened (%v). The MySQL port is served without them, and the web interface shows nothing about the router. Free that address or set another (BINTRAIL_ROUTER_METRICS_ADDR or --metrics-addr, and the same in BINTRAIL_CONSOLE_ROUTER_URL where the web interface runs), then restart the router.\n", addr, err)
}

// routerIgnoredEnv names the capture process's settings that are in the
// environment and do not apply to the router, each with why. One environment
// file serves both, so a setting that is silently not read here would read
// as in force.
func routerIgnoredEnv() []string {
	var out []string
	if v := os.Getenv("BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE"); v != "" {
		out = append(out, fmt.Sprintf("BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE=%s is not applied: the router has no maximum copy age, an expensive read goes to the copy whatever the age of its snapshot unless the server has a lag limit of its own (max_behind_source_seconds, PUT /api/servers/{id}/sql-mode)", v))
	}
	if v := os.Getenv("BINTRAIL_CONSOLE_FLASHBACK_LISTEN"); v != "" {
		out = append(out, fmt.Sprintf("BINTRAIL_CONSOLE_FLASHBACK_LISTEN=%s is not applied: the router listens where BINTRAIL_ROUTER_LISTEN or --listen says, 127.0.0.1:3309 unless set. To keep answering on the old address, set BINTRAIL_ROUTER_LISTEN=%s", v, v))
	}
	if v := os.Getenv("BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT"); v != "" {
		out = append(out, fmt.Sprintf("BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT=%s is not applied: it is the capture process's. How many statements the router runs at once is BINTRAIL_ROUTER_CONCURRENCY or --concurrency, and worked out from its cores and memory when that is not set", v))
	}
	return out
}

// routerPort is the router's listener over time. The port is open while a
// credential that could open it exists, and it is closed with every
// connection on it when the password from the web interface is withdrawn.
type routerPort struct {
	srv  *console.Server
	addr string
	cfg  flashbackConfig
	// poll is how often it looks for a credential while it has none.
	poll time.Duration
	out  io.Writer

	mu    sync.Mutex
	bound string
	stop  context.CancelFunc
}

// withdraw closes every connection of the port: a password was withdrawn,
// the port turned off, or routing switched, in the web interface. The port
// cannot tell which connection came in with the password that is gone; one
// made with the token reconnects at once. The port's context ends with
// errPortWithdrawn as its cause, which serveFlashback reads as "close at
// once" even when a stop begins a moment later; during a stop, the running
// statements are stopped now (portDrain.cutNow) rather than left to finish.
func (p *routerPort) withdraw() {
	p.mu.Lock()
	if p.stop != nil {
		p.stop()
	}
	p.mu.Unlock()
	if p.cfg.Drain.draining() {
		p.cfg.Drain.cutNow()
	}
}

// serveFollowing is serve with the files followed (console.Server.
// FollowFiles) until it returns, a stop included: a password withdrawn or an
// account changed in the web interface while statements drain still takes
// effect. every is how often they are read (0: the default).
func (p *routerPort) serveFollowing(ctx context.Context, every time.Duration) error {
	followCtx, stopFollowing := context.WithCancel(context.WithoutCancel(ctx))
	defer stopFollowing()
	go p.srv.FollowFiles(followCtx, every)
	return p.serve(ctx)
}

// listening is the address the port is bound on now, "" while it is closed.
func (p *routerPort) listening() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bound
}

// serve runs the port until ctx ends. It returns an error only when the
// address cannot be bound the first time: a router that never listened must
// not stay up looking like one that does. After that a failure to bind
// again is logged and tried again, since something is expected to connect
// to this address.
// open says whether the port is to be open now: there is a password to
// take, which there is only while the switch saved in the web interface is
// on (console.Config.FlashbackFollowsSwitch).
func (p *routerPort) open() bool {
	return len(p.srv.FlashbackPasswords()) > 0 || p.cfg.Admin.ready()
}

func (p *routerPort) serve(ctx context.Context) error {
	p.srv.OnFlashbackPasswordWithdrawn(p.withdraw)
	// Before anything else, and before waiting for a credential: an address
	// that cannot be bound is said now, not on the day a password is created.
	probe, err := net.Listen("tcp", p.addr)
	if err != nil {
		return fmt.Errorf("the router cannot listen on %s: %w", p.addr, err)
	}
	_ = probe.Close()
	opened, waiting, saidRebind := false, false, false
	for ctx.Err() == nil {
		if !p.open() {
			if !waiting {
				waiting = true
				fmt.Fprintf(p.out, "The router is not listening yet: the MySQL port is not turned on. Turn it on with `dbtrail port on`, or in the web interface (Settings, MySQL clients, Connect a SQL client): either creates its password and opens %s here within a few seconds, without a restart. An access token (--token, BINTRAIL_CONSOLE_TOKEN) is one more password while the port is on; it does not open it.\n", p.addr)
			}
			select {
			case <-ctx.Done():
			case <-time.After(p.poll):
			}
			continue
		}
		waiting = false
		ln, err := net.Listen("tcp", p.addr)
		if err != nil {
			if !opened {
				return fmt.Errorf("the router cannot listen on %s: %w", p.addr, err)
			}
			if !saidRebind {
				// Once: it is tried again every second until it works.
				saidRebind = true
				slog.Error("router: the port could not be opened again and the router is NOT listening; it keeps trying", "listen", p.addr, "error", err)
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
			continue
		}
		opened, saidRebind = true, false
		child, cancel := context.WithCancelCause(ctx)
		p.mu.Lock()
		p.bound, p.stop = ln.Addr().String(), func() { cancel(errPortWithdrawn) }
		p.mu.Unlock()
		slog.Info("router: the MySQL-protocol port is open", "listen", ln.Addr().String())
		err = serveFlashback(child, p.srv, ln, p.cfg)
		cancel(nil)
		p.mu.Lock()
		p.bound, p.stop = "", nil
		p.mu.Unlock()
		if err != nil && ctx.Err() == nil && p.open() {
			slog.Warn("router: the MySQL-protocol port stopped; opening it again", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

// routerStartup is what the router says when it starts.
type routerStartup struct {
	// Feed: the copies come from the port feed (port_feed_mirror.go).
	Feed bool
	Listen      string
	Pool        console.SQLPool
	MemoryLimit string
	// Token: the router was started with an access token.
	Token bool
	// MemoryFrom says where MemoryLimit came from; MemoryErr is a saved
	// setting that could not be read (routerMemory).
	MemoryFrom string
	MemoryErr  error
	Cfg        flashbackConfig
	// ServersFile, whether it exists, and how many servers it holds now.
	ServersFile   string
	ServersExists bool
	Servers       int
	// PortFile is the saved setting whose password is accepted, "" when the
	// token decides.
	PortFile string
	// MaxWait is how long a statement waits for a worker of the copy.
	MaxWait time.Duration
	// Ignored are the settings found in the environment that do not apply.
	Ignored []string
	// InContainer: this process runs in a container, where listening on
	// every interface is how a port is published and not an exposure.
	InContainer bool
	// StatementTable and MetricsAddr: the per-statement table is kept, and
	// where it is published.
	StatementTable bool
	MetricsAddr    string
	// TLS is the certificate the port offers, nil for the one made up at
	// start; Now is when its dates are checked (zero: the time of the call).
	TLS *shim.PortTLS
	Now time.Time
	// TLSPending: TLS waits for the certificate DBTrail makes for the port.
	TLSPending bool
	// DrainTimeout is --drain-timeout.
	DrainTimeout time.Duration
}

// routerStartupLines says, at startup, where the port will be, which files
// it serves from, the pool that was worked out and why, and what read
// routing sends where. The files are named because a wrong path is silent
// otherwise: a file that does not exist is an empty list of servers, and
// every client is then told its server does not exist.
func routerStartupLines(u routerStartup) string {
	var b strings.Builder
	host, _, _ := net.SplitHostPort(u.Listen)
	fmt.Fprintf(&b, "Router: the MySQL-protocol port is %s; connect a MySQL client with user=<server id or name>.\n", u.Listen)
	if host == "" || host == "0.0.0.0" || host == "::" {
		if u.InContainer {
			// Inside a container this is how a port is published at all;
			// what reaches it is the container's port mapping.
			b.WriteString("Router: that address is every network interface of this container. What reaches it from outside is what the container publishes: the port forwards statements to each source on its credential alone, so publish it on 127.0.0.1 or behind a firewall.\n")
		} else {
			b.WriteString("Router: that address is every network interface of this machine, and the port forwards statements to each source on its credential alone. Bind 127.0.0.1, or keep it behind a firewall.\n")
		}
	}
	fmt.Fprintf(&b, "Router: the port is open only while the MySQL port is turned on in the web interface (read from %s). The password is the one created there", u.PortFile)
	if u.Token {
		b.WriteString("; the access token (--token) is accepted too")
	}
	b.WriteString(". Statements are routed only when that file says so (routing: true); otherwise the copy answers every statement.\n")
	switch {
	case !u.ServersExists:
		fmt.Fprintf(&b, "Router: the servers file %s does not exist yet, so no server can be reached. It is read again when it appears; if DBTrail keeps it somewhere else, give that path with --servers-file.\n", u.ServersFile)
	default:
		fmt.Fprintf(&b, "Router: %s from %s, read again when it changes.\n", countOfServers(u.Servers), u.ServersFile)
	}
	fmt.Fprintf(&b, "Router: %s on the copy at once, %s and up to %s of memory each: %s.\n", countOfStatements(u.Pool.Workers), countOfThreads(u.Pool.Threads), u.MemoryLimit, u.Pool.Why)
	if u.Cfg.MaxConns > 0 {
		fmt.Fprintf(&b, "Router: at most %d clients connected at once (--max-connections); one more is refused with error 1040. A client has %s to log in.\n", u.Cfg.MaxConns, flashbackLoginTimeout)
	}
	if u.Pool.Warning != "" {
		fmt.Fprintf(&b, "Router: WARNING: %s.\n", u.Pool.Warning)
	}
	if u.Pool.CoresNote != "" {
		fmt.Fprintf(&b, "Router: NOTE: %s.\n", u.Pool.CoresNote)
	}
	if u.MemoryFrom != "" {
		fmt.Fprintf(&b, "Router: that memory is %s. A change saved in the web interface is applied when the router is restarted.\n", u.MemoryFrom)
	}
	if u.MemoryErr != nil {
		fmt.Fprintf(&b, "Router: the SQL memory saved in the web interface could NOT be read, so the default is used: %v\n", u.MemoryErr)
	}
	rule := fmt.Sprintf("SELECTs with plan cost >= %.0f or a full scan over >= %d rows (on a MariaDB source, also joins that read that many rows in all) run on the copy, whatever the age of its snapshot unless the server has a lag limit of its own (max_behind_source_seconds). When every worker is busy such a statement waits its turn, in the order it arrived, %s",
		u.Cfg.RoutePolicy.CostThreshold, u.Cfg.RoutePolicy.ScanRows, routerWaitText(u.MaxWait))
	if u.Cfg.RouteReadOnly {
		b.WriteString("Router: Engine Routing is read-only (--route-read-only): reads go to each server's source MySQL with that server's forwarding account; a server that has none is not forwarded for and is answered from the copy alone, since the account DBTrail captures with never runs a client's statement; " + rule + ". A statement that is not a read is refused and never sent to the source. The check reads the statement's text: what a stored function does when a SELECT calls it is up to that account's grants.\n")
	} else {
		b.WriteString("Router: Engine Routing is read-write: statements, writes included, go to each server's source MySQL with that server's forwarding account; a server that has none is not forwarded for and is answered from the copy alone, since the account DBTrail captures with never runs a client's statement; " + rule + ". Anyone holding a credential of this port can do on each source what that account can. Set --route-read-only to refuse writes, and a forwarding account on each server to bound the rest.\n")
	}
	if u.StatementTable {
		if u.MetricsAddr == "" {
			b.WriteString("Router: the statement table is ON, and there is no --metrics-addr: it is kept and nobody can read it. Set BINTRAIL_ROUTER_METRICS_ADDR or --metrics-addr to see it in the web interface.\n")
		} else {
			fmt.Fprintf(&b, "Router: the statement table is ON. http://%s/status lists each statement shape your clients sent, which names tables and columns (values are blanked); %s. The web interface shows it only to sessions with no data profile.\n", u.MetricsAddr, newRouterStatusGuard(u.MetricsAddr).words())
		}
	}
	if u.TLSPending {
		b.WriteString("Router: TLS: a client that asks for encryption gets a certificate made up at start, which it cannot verify, until the capture service has made the port's own (" + u.TLS.CertFile + "); from then on it gets that one, without a restart. A client that asks for no encryption is answered in clear text.\n")
	} else {
		b.WriteString(routerTLSLine(u.TLS, u.Now))
	}
	b.WriteString(drainLine("Router", u.DrainTimeout, "error 1053 (server shutdown)"))
	if u.MetricsAddr != "" {
		fmt.Fprintf(&b, "Router: http://%s%s answers 200 while the port is open and the copies can be read here %s, and 503 with the reasons when it cannot or the router is stopping: point a load balancer's or Kubernetes' readiness check at it.\n", u.MetricsAddr, readyzPath, readyzCopiesWords(u.Feed))
	}
	for _, line := range u.Ignored {
		b.WriteString("Router: " + line + ".\n")
	}
	return b.String()
}

// routerTLSLine says what a client that asks the port for encryption gets
// (#2636), and that one that asks for none is answered in clear text: the
// port offers TLS and never requires it.
func routerTLSLine(t *shim.PortTLS, now time.Time) string {
	if now.IsZero() {
		now = time.Now()
	}
	if t == nil {
		return "Router: TLS: no certificate is set (--tls-cert and --tls-key, or BINTRAIL_ROUTER_TLS_CERT and BINTRAIL_ROUTER_TLS_KEY). A client that asks for encryption gets it, with a certificate made up at start that it cannot verify: the rows are encrypted, but the client cannot tell this port from something that impersonates it. A client that asks for none is answered in clear text.\n"
	}
	line := fmt.Sprintf("Router: TLS: a client that asks for encryption gets the certificate %s (valid until %s); to verify it, the client needs the CA that signed it (--ssl-mode=VERIFY_CA or VERIFY_IDENTITY with --ssl-ca). A client that asks for no encryption is still answered, in clear text: --ssl-mode=REQUIRED or stricter on the client is what makes it encrypted or nothing. A renewed certificate is served after the router restarts.\n",
		t.CertFile, t.NotAfter.UTC().Format("2006-01-02"))
	if p := t.ValidityProblem(now); p != "" {
		line += "Router: WARNING: " + p + ".\n"
	}
	return line
}

// inContainer reports whether this process runs in a Docker or Podman
// container, by the marker file each leaves at the root.
func inContainer() bool {
	for _, marker := range []string{"/.dockerenv", "/run/.containerenv"} {
		if _, err := os.Stat(marker); err == nil {
			return true
		}
	}
	return false
}

// routerWaitText ends the sentence of the startup lines that says what a
// statement does while every worker of the copy is busy.
func routerWaitText(maxWait time.Duration) string {
	if maxWait == sqlsandbox.NoMaxWait {
		return fmt.Sprintf("for as long as its client stays connected (no time limit; --max-wait sets one). Past %d statements waiting, one more gets an error (1040 on a routed connection, 1203 on one that is not)", routerMaxWaiters)
	}
	return fmt.Sprintf("for up to %s (--max-wait); past that the client gets an error (1040 on a routed connection, 1203 on one that is not)", maxWait)
}

// routerPool sizes the router's pool of workers: from this machine, and
// with the number of statements the operator set when there is one.
//
// With no BINTRAIL_SQL_TAILS=on it is planned twice (#2546): for fast mode,
// which is what it starts with, and with the copy's tails set aside, which
// is what it moves to while a server is in fresh mode by its own entry
// (FreshWorkers): at once when a server with no saved choice, or with Fresh
// saved, is in the list. With it on, it is planned for the tails and never
// moves.
func routerPool(st routerSettings, memoryLimit string) console.SQLPool {
	envFresh, _ := console.TailsSetting()
	plan := func(withTails bool) console.SQLPool {
		machine := console.ThisMachineForSQLPoolWithTails(memoryLimit, withTails)
		machine.Asked = st.Concurrency
		return console.SQLPoolFor(machine)
	}
	pool := plan(envFresh)
	if !envFresh {
		pool.FreshWorkers = plan(true).Workers
	}
	return pool
}

// parseRouterConcurrency reads --concurrency: a whole number of statements,
// empty or 0 for the machine to decide.
func parseRouterConcurrency(v string) (int, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(v)
	switch {
	case err != nil:
		return 0, fmt.Errorf("--concurrency %q is not a whole number of statements: write one from 1 to %d, or leave it empty for the router to work it out", v, console.SQLPoolMaxWorkers)
	case n < 0:
		return 0, fmt.Errorf("--concurrency %q is negative: write a number from 1 to %d, or leave it empty for the router to work it out", v, console.SQLPoolMaxWorkers)
	case n > console.SQLPoolMaxWorkers:
		return 0, fmt.Errorf("--concurrency %q is more than %d, the most statements the router runs at once: each is a process of its own with its own memory. Write a number up to %d; more clients than that wait their turn", v, console.SQLPoolMaxWorkers, console.SQLPoolMaxWorkers)
	}
	return n, nil
}

// routerMaxWaitMost is the longest time --max-wait takes: past a day a
// limit is no limit, and the largest duration is how "no limit" is written
// inside (sqlsandbox.NoMaxWait), which a typed value must not land on.
const routerMaxWaitMost = 24 * time.Hour

// parseRouterMaxWait reads --max-wait. Empty and zero are the line with no
// time bound. A bare number is refused rather than guessed at: 30 could be
// seconds or minutes, and Go would read it as nanoseconds.
func parseRouterMaxWait(v string) (time.Duration, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return sqlsandbox.NoMaxWait, nil
	}
	// A bare number, told apart from the rest so the refusal can say what
	// is missing. Digits and one dot only: strconv would also take "NaN",
	// "1e3" or "0x1p4", and "write it like NaNs" helps nobody.
	if bare := strings.TrimLeft(v, "+-"); bare != "" && strings.Trim(bare, "0123456789.") == "" && strings.Count(bare, ".") <= 1 && bare != "." {
		if strings.Trim(bare, "0.") == "" {
			return sqlsandbox.NoMaxWait, nil
		}
		if bare != strings.TrimPrefix(v, "+") {
			return 0, fmt.Errorf("--max-wait %q is negative: write a time like 30s, or leave it empty for no limit", v)
		}
		return 0, fmt.Errorf("--max-wait %q has no unit: write it with one, like %ss or %sm", v, bare, bare)
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("--max-wait %q is not a time: write it like 30s or 2m, or leave it empty for no limit", v)
	}
	switch {
	case d < 0:
		return 0, fmt.Errorf("--max-wait %q is negative: write a time like 30s, or leave it empty for no limit", v)
	case d == 0:
		return sqlsandbox.NoMaxWait, nil
	case d > routerMaxWaitMost:
		return 0, fmt.Errorf("--max-wait %q is more than %s: leave it empty for no limit", v, routerMaxWaitMost)
	case d < time.Second:
		return 0, fmt.Errorf("--max-wait %q is under a second: a statement refused that fast is sent again as fast, and each try asks the source for its plan. Write at least 1s, or leave it empty for no limit", v)
	}
	return d, nil
}

func countOfThreads(n int) string {
	if n == 1 {
		return "1 thread"
	}
	return fmt.Sprintf("%d threads", n)
}

func countOfStatements(n int) string {
	if n == 1 {
		return "1 statement"
	}
	return fmt.Sprintf("%d statements", n)
}

func countOfServers(n int) string {
	if n == 1 {
		return "1 server"
	}
	return fmt.Sprintf("%d servers", n)
}

func runRouter(cmd *cobra.Command, _ []string) error {
	cli.LoadEnvFile()
	// Before anything reads the AWS variables: the router's own S3 keys
	// (#2690) decide which token it may carry, or refuse a mixed pair.
	awsKeysLine, err := applyRouterAWSKeys()
	if err != nil {
		return err
	}
	st, err := routerSettingsFrom(cmd)
	if err != nil {
		return err
	}
	certLine := routerUseMadeCert(&st)
	startedWithMemory := st.SQLMemory != ""
	memoryFrom, savedErr := routerMemory(&st, sqlSettingsFilePath(st.ServersFile))
	memoryLimit := st.SQLMemory
	if memoryLimit == "" {
		memoryLimit = sqlsandbox.DefaultLimits().MemoryLimit
	}
	pool := routerPool(st, memoryLimit)
	if pool.Warning != "" {
		// In the log as well as in the startup lines: those are plain text
		// on stderr, which a collector that reads levels does not see.
		slog.Warn("router: --concurrency can ask for more memory than this process may use", "detail", pool.Warning)
	}
	srv, runner, err := newRouterConsole(st, pool)
	if err != nil {
		return err
	}
	if runner != nil {
		defer runner.Close()
	}

	// The first SIGINT or SIGTERM drains the port, a second one cuts the
	// drain short (port_drain.go).
	st.drain = newPortDrain(st.DrainTimeout)
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	ctx, stop := drainOnSignals(cmd.Context(), st.drain, sigs, "router")
	defer stop()
	// Read once before the port opens, so the first client finds the
	// servers and the password that are in the files now.
	srv.RefreshFollowedFiles()
	if !startedWithMemory {
		go followRouterMemory(ctx, sqlSettingsFilePath(st.ServersFile), st.SQLMemory, routerMemoryEvery, slog.Warn)
	}
	// The copy answers' lag is placed in the index here, every 30 seconds,
	// never by a statement (#2369); with or without a status document, so
	// what waits on it does not pile up.
	// One line a minute of what the port did (statuslog.go).
	startPortStatusLog(ctx, srv.RouterNumbers, srv.ServerName)
	go resolveCopyAgesEvery(ctx, func(ctx context.Context) {
		srv.ResolveCopyAges(ctx)
		// The tails' housekeeping rides the same clock (#2407).
		srv.TidyTails()
	}, routerCopySnapshotEvery)
	cfg := routerPortConfig(st, srv.FlashbackRoutingOn)
	if st.ConsoleURL != "" {
		cfg.Admin = newAdminLogin(srv, st.ConsoleURL)
	}
	port := &routerPort{srv: srv, addr: st.Listen, cfg: cfg, poll: console.DefaultFollowInterval, out: os.Stderr}
	// This port's servers are the MySQL and MariaDB ones: a PostgreSQL
	// server's copy is read through pg-router.
	notPostgres := func(id string) bool { return !srv.SourceIsPostgres(id) }
	// The copies from the port feed, with or without a status address:
	// statements read them either way.
	feed := newFeedMirror(st.Feed, srv, notPostgres)
	if feed != nil {
		fctx, stopFeed := context.WithCancel(ctx)
		feedDone := make(chan struct{})
		go func() { defer close(feedDone); feed.run(fctx) }()
		// Once the port is done: rounds still running are stopped and
		// waited for, so none is cut by the process ending under it (a
		// stopped round leaves a download the next start goes on with).
		defer func() { stopFeed(); <-feedDone }()
	}
	if st.MetricsAddr != "" {
		last := &routerCopySnapshots{}
		ready := &portReadiness{drain: st.drain, listening: port.listening, settingsReadAt: srv.FollowedFilesReadAt, copies: last, feed: feed}
		// /status guarded by its token, or this machine only (#3637).
		stopMetrics, err := startRouterMetrics(st.MetricsAddr, map[string]http.Handler{
			"GET " + routerStatusPath: resolveCopyAgesFirst(srv.ResolveCopyAges, routerStatusHandler(st, srv.RouterNumbers, last)),
			"GET " + readyzPath:       ready.handler(),
		}, os.Stderr)
		if err != nil {
			// Not a reason to leave the MySQL port closed: the numbers are
			// an extra, and their address may simply be taken.
			fmt.Fprint(os.Stderr, routerMetricsOffLine(st.MetricsAddr, err))
		} else {
			// Kept up until the drain is over: /readyz says not ready
			// through it.
			defer stopMetrics()
			go followCopyStates(ctx, srv.CopyStates, notPostgres, routerCopySnapshotEvery, last, copySnapshotMetric())
		}
	}
	_, statErr := os.Stat(st.ServersFile)
	fmt.Fprint(os.Stderr, routerStartupLines(routerStartup{
		Listen: st.Listen, Pool: pool, MemoryLimit: memoryLimit, MemoryFrom: memoryFrom, MemoryErr: savedErr, Cfg: cfg,
		ServersFile: st.ServersFile, ServersExists: statErr == nil, Servers: srv.ServerCount(),
		PortFile: routerPortFile(st), Token: st.Token != "", MaxWait: st.MaxWait, Ignored: routerIgnoredEnv(), InContainer: inContainer(),
		StatementTable: st.StatementTable, MetricsAddr: st.MetricsAddr, TLS: st.TLS, TLSPending: st.pendingCert != nil,
		DrainTimeout: st.DrainTimeout, Feed: st.Feed.on(),
	}))
	if p := st.TLS.ValidityProblem(time.Now()); p != "" {
		// In the log as well: the startup lines are plain text on stderr.
		slog.Warn("router: " + p)
	}
	fmt.Fprint(os.Stderr, routerFreshnessLine(console.SQLModeSetting()))
	fmt.Fprint(os.Stderr, routerFreshServersLine(srv.FreshServerNames(), pool.Workers, pool.FreshWorkers))
	fmt.Fprint(os.Stderr, routerAdminLine(st.ConsoleURL))
	fmt.Fprint(os.Stderr, feedMirrorStartLine(st.Feed, "BINTRAIL_ROUTER_PORT_FEED_S3", os.Getenv("BINTRAIL_PORT_FEED_S3") != ""))
	fmt.Fprint(os.Stderr, certLine)
	fmt.Fprint(os.Stderr, awsKeysLine)
	// The files are followed until the port is done, its stop included.
	return port.serveFollowing(ctx, 0)
}

// routerUseMadeCert serves the certificate the capture process made for the
// port (#3257) when the router was given none of the operator's, and says
// which certificate the port serves, with its SHA-256 fingerprint, so a
// client can be told what to check. With neither, the port makes one up at
// start, as before, and the line says that no client can check it.
func routerUseMadeCert(st *routerSettings) string {
	source := "the operator's (--tls-cert)"
	if st.TLS == nil {
		certPath, keyPath := console.PortCertPaths(filepath.Dir(st.ServersFile))
		if _, err := os.Stat(certPath); err != nil {
			// Not made yet: the capture service makes it as it starts, and
			// may start after the router (a new installation).
			p, t, perr := newPendingPortCert(certPath, keyPath)
			if perr != nil {
				slog.Warn("router: could not make up a certificate to serve until DBTrail's is made; go-mysql's own is served, until a restart", "error", perr)
				return "MySQL port TLS: a certificate made up at start, which no client can check, so a password sent over it (the web console's login) could be read by whoever sits in the middle.\n"
			}
			st.TLS, st.pendingCert = t, p
			return "MySQL port TLS: the certificate DBTrail makes for this port (" + certPath + ") is not there yet. Until the capture service makes it, the port serves one made up at start, which no client can check, so a password sent over it (the web console's login) could be read by whoever sits in the middle; " +
				"the router serves DBTrail's as soon as it is there, without a restart, and says so in its log. To serve your own instead, give the router one (--tls-cert, --tls-key).\n"
		}
		t, err := shim.LoadPortTLS(certPath, keyPath)
		if err != nil {
			slog.Warn("router: the certificate DBTrail made for the MySQL port cannot be used; one is made up at start instead", "cert", certPath, "error", err)
			return "MySQL port TLS: a certificate made up at start, since " + certPath + " cannot be used (see the log).\n"
		}
		st.TLS = t
		source = "the one DBTrail made for this port, " + certPath
	}
	if len(st.TLS.Config.Certificates) == 0 || len(st.TLS.Config.Certificates[0].Certificate) == 0 {
		return ""
	}
	return "MySQL port TLS certificate: " + source + ". SHA-256 fingerprint " + console.CertFingerprint(st.TLS.Config.Certificates[0].Certificate[0]) +
		". Give clients this certificate to check the port against (bintrail-console port cert prints it), as docs/time-travel-sql.md shows for mysql, mariadb, Python and Go.\n"
}
