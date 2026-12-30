package config

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/querykill"
)

// CurrentBinlogPosition returns the current binlog file name and position
// from the source server. It tries SHOW BINARY LOG STATUS first (MySQL 8.4+)
// and falls back to SHOW MASTER STATUS for 5.7 / 8.0 / Percona <8.4 where the
// new statement does not exist. When both fail, the wrapped error includes
// both diagnostics so the operator does not chase the wrong syntax.
//
// When binary logging is disabled on the source (log_bin=OFF), the statement
// that exists on this server version returns an empty resultset (sql.ErrNoRows
// from Scan), while the statement that doesn't exist returns syntax error 1064
// — never both ErrNoRows. The two real-world shapes are:
//
//   - 5.7/8.0/Percona<8.4 + log_bin=OFF: SHOW BINARY LOG STATUS → 1064,
//     SHOW MASTER STATUS → ErrNoRows
//   - 8.4+ + log_bin=OFF: SHOW BINARY LOG STATUS → ErrNoRows,
//     SHOW MASTER STATUS → 1064 (removed in 8.4.0)
//
// So when EITHER branch returns ErrNoRows we know log_bin=OFF and emit a
// domain-specific error. Privileges missing surfaces as 1227 (ER_SPECIFIC_
// ACCESS_DENIED_ERROR), not ErrNoRows, so false-positive risk is essentially
// nil.
func CurrentBinlogPosition(db *sql.DB) (file string, pos uint32, err error) {
	return currentBinlogPosition(context.Background(), db)
}

// CurrentBinlogPositionConn is CurrentBinlogPosition bounded by ctx, on one
// connection: the position of the server a read just before it was made on.
func CurrentBinlogPositionConn(ctx context.Context, conn *sql.Conn) (file string, pos uint32, err error) {
	return currentBinlogPosition(ctx, conn)
}

// queryer is what scanBinlogStatus needs of a *sql.DB or a *sql.Conn.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func currentBinlogPosition(ctx context.Context, db queryer) (file string, pos uint32, err error) {
	file, pos, err = scanBinlogStatus(ctx, db, "SHOW BINARY LOG STATUS")
	if err == nil {
		return file, pos, nil
	}
	firstErr := err
	file, pos, err = scanBinlogStatus(ctx, db, "SHOW MASTER STATUS")
	if err != nil {
		if errors.Is(firstErr, sql.ErrNoRows) || errors.Is(err, sql.ErrNoRows) {
			return "", 0, fmt.Errorf("current binlog position empty — log_bin appears to be OFF on the source server (run \"SHOW VARIABLES LIKE 'log_bin'\" to confirm)")
		}
		return "", 0, fmt.Errorf("SHOW BINARY LOG STATUS / SHOW MASTER STATUS: %w (fallback: %w)", firstErr, err)
	}
	return file, pos, nil
}

// scanBinlogStatus runs a SHOW … STATUS statement and extracts the binlog file
// and position from its first two columns. The remaining columns are discarded,
// which makes the read tolerant to the column-count difference across flavors:
// MySQL 5.7/8.0 and 8.4 return five columns (… Executed_Gtid_Set), MariaDB
// returns four (no Executed_Gtid_Set). Only File and Position are needed.
//
// An empty resultset (log_bin=OFF) surfaces as sql.ErrNoRows so the caller's
// OFF-detection keeps working unchanged; statement-not-found surfaces as the
// driver's syntax error (1064).
func scanBinlogStatus(ctx context.Context, db queryer, stmt string) (file string, pos uint32, err error) {
	rows, err := db.QueryContext(ctx, stmt)
	if err != nil {
		return "", 0, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return "", 0, err
	}
	if len(cols) < 2 {
		return "", 0, fmt.Errorf("%s returned %d column(s), expected at least File and Position", stmt, len(cols))
	}
	if !rows.Next() {
		if rerr := rows.Err(); rerr != nil {
			return "", 0, rerr
		}
		return "", 0, sql.ErrNoRows
	}

	dest := make([]any, len(cols))
	dest[0] = &file
	dest[1] = &pos
	for i := 2; i < len(cols); i++ {
		dest[i] = new(sql.RawBytes)
	}
	if err := rows.Scan(dest...); err != nil {
		return "", 0, err
	}
	return file, pos, nil
}

// CurrentGTIDExecuted returns the source server's executed GTID set
// (@@GLOBAL.gtid_executed) when GTID mode is fully enabled, for first-run
// start-position auto-discovery (the GTID sibling of CurrentBinlogPosition).
//
// It returns "" (no error) in two cases the caller must fall back to
// position-based discovery for:
//
//   - @@GLOBAL.gtid_mode is anything other than "ON" (OFF, OFF_PERMISSIVE,
//     ON_PERMISSIVE): the executed set is absent or may not cover every
//     transaction, so it cannot anchor GTID replication. Note gtid_executed
//     can be non-empty even with gtid_mode=OFF (a server that once ran with
//     GTIDs on), which is why gtid_mode gates the read.
//   - the executed set is empty (fresh server, zero transactions): starting
//     GTID replication from an empty set replays the binlog from the very
//     beginning, which is NOT the "start from now" contract of first-run
//     auto-discovery.
//
// MySQL formats gtid_executed with '\n' between UUID blocks; all whitespace
// is stripped so the value is usable as a replication start set as-is.
//
// A server without the gtid_mode variable at all — Error 1193
// ER_UNKNOWN_SYSTEM_VARIABLE, which is what MariaDB returns — also yields
// ("", nil): such a server structurally cannot supply a MySQL GTID set, so
// falling back to position discovery is correct. Capture now detects the
// flavor from the server before this runs, but a MariaDB can still reach it:
// a declared mysql flavor is accepted when the server could not be asked, and
// a hard failure here would crash-loop that daemon at startup. Genuine connection/query
// failures remain errors — the caller treats them as fatal by design.
func CurrentGTIDExecuted(db *sql.DB) (string, error) {
	var gtidMode string
	if err := db.QueryRow("SELECT @@GLOBAL.gtid_mode").Scan(&gtidMode); err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1193 { // ER_UNKNOWN_SYSTEM_VARIABLE
			return "", nil
		}
		return "", fmt.Errorf("SELECT @@GLOBAL.gtid_mode: %w", err)
	}
	if !strings.EqualFold(gtidMode, "ON") {
		return "", nil
	}
	var executed string
	if err := db.QueryRow("SELECT @@GLOBAL.gtid_executed").Scan(&executed); err != nil {
		return "", fmt.Errorf("SELECT @@GLOBAL.gtid_executed: %w", err)
	}
	// strings.Fields splits on any whitespace (spaces, '\n', tabs); joining
	// with "" removes it all.
	set := strings.Join(strings.Fields(executed), "")
	if set == "" {
		// The "" return sends the caller down position-mode discovery; on a
		// GTID-enabled source that has a user-visible consequence worth naming.
		slog.Warn("source is gtid_mode=ON but @@GLOBAL.gtid_executed is empty; " +
			"starting in position mode — live-source verify will stay inconclusive " +
			"until the stream is restarted with --start-gtid")
	}
	return set, nil
}

// CurrentMariaDBGTIDPos returns a MariaDB source's @@GLOBAL.gtid_binlog_pos:
// the last GTID written to the binary log in each replication domain
// ("0-1-100,1-2-7"). It is the MariaDB sibling of CurrentGTIDExecuted and the
// value a fresh MariaDB capture starts GTID replication from: "everything up to
// here is already seen, send what comes after". It is the binlog position, not
// @@gtid_current_pos, on purpose: capture reads the binlog, and on a replica
// without log_slave_updates the replicated GTIDs are not in it.
//
// Whitespace is stripped so the value is usable as a start set as-is. An empty
// result is returned as "" with no error; what it means (a server that has
// written no transaction, or log_bin=OFF) is for the caller to sort out. A
// query failure is an error.
func CurrentMariaDBGTIDPos(db *sql.DB) (string, error) {
	var pos sql.NullString
	if err := db.QueryRow("SELECT @@GLOBAL.gtid_binlog_pos").Scan(&pos); err != nil {
		return "", fmt.Errorf("SELECT @@GLOBAL.gtid_binlog_pos: %w", err)
	}
	return strings.Join(strings.Fields(pos.String), ""), nil
}

// defaultTimeout is the TCP connect timeout applied when the DSN does not
// specify one. Prevents indefinite hangs when MySQL is unreachable.
const defaultTimeout = 10 * time.Second

// Connect opens and verifies a MySQL connection using the given DSN.
// parseTime=true is always injected so DATETIME columns scan into time.Time.
// A 10-second TCP connect timeout is applied when the DSN does not specify one.
// The caller is responsible for closing the returned *sql.DB.
func Connect(dsn string) (*sql.DB, error) {
	cfg, err := normalizeDSN(dsn)
	if err != nil {
		return nil, err
	}
	db, err := openBounded(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to open MySQL connection: %w", err)
	}
	if err := pingBounded(db, cfg.Timeout); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping MySQL: %w", err)
	}
	return db, nil
}

// Open is Connect without the ping: the DSN is checked and the pool is made,
// and nothing is asked of the server until the first query. For a caller
// that must come up, and answer what does not need this database, while the
// database is away; a query then fails with the connection's own error, and
// works again when the server is back.
func Open(dsn string) (*sql.DB, error) {
	cfg, err := normalizeDSN(dsn)
	if err != nil {
		return nil, err
	}
	db, err := openBounded(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to open MySQL connection: %w", err)
	}
	return db, nil
}

// ConnectKillingAbandoned is Connect for a pool whose reads serve someone who
// can stop waiting (the console's index pools): a SELECT whose context ends
// before the statement does is also stopped on the server, with KILL QUERY
// (see internal/querykill). Writes, and reads on a context that cannot end,
// behave exactly as on a Connect pool. Not for capture: its write-deadline
// replay relies on a timed-out INSERT committing.
func ConnectKillingAbandoned(dsn string) (*sql.DB, error) {
	db, cfg, err := openKillingAbandoned(dsn)
	if err != nil {
		return nil, err
	}
	if err := pingBounded(db, cfg.Timeout); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping MySQL: %w", err)
	}
	return db, nil
}

// OpenKillingAbandoned is ConnectKillingAbandoned without the ping (see Open).
func OpenKillingAbandoned(dsn string) (*sql.DB, error) {
	db, _, err := openKillingAbandoned(dsn)
	return db, err
}

func openKillingAbandoned(dsn string) (*sql.DB, *mysql.Config, error) {
	cfg, err := normalizeDSN(dsn)
	if err != nil {
		return nil, nil, err
	}
	conn, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open MySQL connection: %w", err)
	}
	return sql.OpenDB(querykill.New(boundConnect(conn, cfg.Timeout))), cfg, nil
}

// boundedConnector gives every new connection of a pool a limit for the
// whole of its making: the dial, the server's greeting and the login. The
// driver's own timeout covers the dial alone, and a query on a context with
// no deadline then waits for ever on a server that takes the TCP connection
// and never greets: a mysqld that is stopped but not gone, or a machine
// whose kernel still answers while its processes stand still (#3888: a
// daemon that had just taken its turn hung there for good, on the one
// connection that reached such a server). A query's own time is not
// limited here.
type boundedConnector struct {
	driver.Connector
	limit time.Duration
}

func (c boundedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, c.limit)
	defer cancel()
	return c.Connector.Connect(ctx)
}

// boundConnect wraps a connector. The limit is twice the dial timeout: the
// dial may take all of it, and the greeting and login get as much again.
func boundConnect(c driver.Connector, dial time.Duration) driver.Connector {
	if dial <= 0 {
		dial = defaultTimeout
	}
	return boundedConnector{Connector: c, limit: 2 * dial}
}

// openBounded is sql.Open for cfg, with boundConnect.
func openBounded(cfg *mysql.Config) (*sql.DB, error) {
	conn, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(boundConnect(conn, cfg.Timeout)), nil
}

// pingBounded verifies a freshly opened connection within the DSN's own connect
// budget (cfg.Timeout, defaultTimeout when the DSN sets none).
//
// A bare db.Ping() is UNBOUNDED, and cfg.Timeout is the DIAL timeout only —
// normalizeDSN sets no ReadTimeout or WriteTimeout anywhere. So against a peer
// that completes the TCP handshake and then never speaks MySQL (a frozen VM, an
// idle-dropped NLB) the dial succeeds and the driver then blocks in
// readHandshakePacket forever. That made opening a connection the one step of a
// stream restart that could never return, so a supervisor could neither count
// the attempt nor give up: the daemon stayed alive with capture dead and
// /api/healthz green (#1482). The driver installs its context watcher BEFORE the
// handshake read (connector.Connect), so a deadline here really does cut it.
//
// Scoped to the connect phase deliberately. It never becomes a read deadline on
// a pooled connection, so a legitimately long query — a partition scan, a schema
// migration — is untouched, which is why this is not a DSN-level ReadTimeout.
// Operators who need a longer handshake budget already have the knob: timeout=
// in the DSN.
func pingBounded(db *sql.DB, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return db.PingContext(ctx)
}

// driverDefaultMaxAllowedPacket is the client-side max_allowed_packet the
// go-sql-driver assigns when a DSN omits the parameter. Read from the driver
// itself (via NewConfig) so it tracks any change to that default instead of
// hardcoding 64 MiB.
var driverDefaultMaxAllowedPacket = mysql.NewConfig().MaxAllowedPacket

// buildDSN applies bintrail's connection invariants to a user DSN and returns
// the normalized DSN string. Split out from Connect so the invariants are unit
// testable without a live server. Invariants: parseTime=true (DATETIME scans
// into time.Time), Loc=UTC, a default connect timeout, and aligning the
// client's max_allowed_packet with the server's.
func buildDSN(dsn string) (string, error) {
	cfg, err := normalizeDSN(dsn)
	if err != nil {
		return "", err
	}
	return cfg.FormatDSN(), nil
}

// normalizeDSN parses a user DSN and applies the same invariants as buildDSN,
// returning the *mysql.Config so callers that need to attach a programmatic
// *tls.Config (ConnectWithTLS) share the exact invariants without a DSN-string
// round-trip.
// ForbidLocalFiles turns the driver's local-file access (LOAD DATA LOCAL
// INFILE) off on cfg, whatever the DSN asked for. bintrail never loads a local
// file into MySQL, so a DSN that allows it is never a need, and every MySQL
// connection bintrail opens goes through this package to get it applied.
func ForbidLocalFiles(cfg *mysql.Config) { cfg.AllowAllFiles = false }

// OpenMySQL opens cfg with local-file access forced off and nothing else
// changed, for the callers that must not take Connect's other invariants:
// ProxySQL's admin interface (no @@max_allowed_packet to probe), and the
// server-level connections that create the index database. cfg itself is
// left as the caller passed it.
func OpenMySQL(cfg *mysql.Config) (*sql.DB, error) {
	parsed, err := mysql.ParseDSN(openDSN(cfg))
	if err != nil {
		return nil, err
	}
	return openBounded(parsed)
}

func openDSN(cfg *mysql.Config) string {
	c := cfg.Clone()
	ForbidLocalFiles(c)
	return c.FormatDSN()
}

func normalizeDSN(dsn string) (*mysql.Config, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid DSN: %w", err)
	}
	ForbidLocalFiles(cfg)
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}
	// Align the client's max_allowed_packet with the server's instead of the
	// go-sql-driver's fixed 64 MiB default. binlog_events stores full
	// before/after row images as JSON, and a large BLOB/JSON value
	// (base64-inflated ~1.33×) can exceed 64 MiB. The rejection #652 reproduced
	// is server-side (Error 1105 "… mysql_send_long_data() … longer than
	// 'max_allowed_packet'"), so raising the *server* limit (docker-compose
	// --max-allowed-packet=1G) is the load-bearing change; maxAllowedPacket=0
	// makes the driver fetch @@max_allowed_packet from the server and size to it
	// (bundled index MySQL: 1 GiB; a BYO index: whatever it set) so the client
	// tracks the server rather than imposing its own cap.
	//
	// This is a ceiling raise, not a fix: events larger than the server's
	// max_allowed_packet are still rejected, and that rejection must — but does
	// not yet (#652) — fail loud rather than drop silently.
	//
	// Precedence: an explicit non-default maxAllowedPacket in the DSN is
	// preserved. We compare against the driver's own default rather than
	// string-matching the DSN, so a value the case-sensitive driver ignores
	// (e.g. a mis-cased param) falls through to the safe server-honoring 0
	// instead of being silently left at the 64 MiB cap.
	if cfg.MaxAllowedPacket == driverDefaultMaxAllowedPacket {
		cfg.MaxAllowedPacket = 0
	}
	tagProcess(cfg)
	return cfg, nil
}

// ProcessAttr is the connection attribute every connection of this process
// carries, with ProcessID as its value (#3888). It is what lets a DBTrail
// that takes a capture over from one that went silent end ALL of that one's
// sessions on the index, not only the one that held the lock: a statement
// the silent one had sent into a cut network would otherwise reach the index
// when the network is back, and commit beside the new capture's rows.
//
// Connection attributes are client metadata the server keeps in
// performance_schema; they change nothing on the server.
const ProcessAttr = "_dbtrail_process"

// ProcessID is this process's value of ProcessAttr: random, made once.
var ProcessID = newProcessID()

func newProcessID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return ""
	}
	return hex.EncodeToString(b[:])
}

// tagProcess adds ProcessAttr to cfg's connection attributes, unless the DSN
// names it itself.
func tagProcess(cfg *mysql.Config) {
	if ProcessID == "" {
		return
	}
	for _, kv := range strings.Split(cfg.ConnectionAttributes, ",") {
		if k, _, _ := strings.Cut(kv, ":"); strings.TrimSpace(k) == ProcessAttr {
			return
		}
	}
	tag := ProcessAttr + ":" + ProcessID
	if cfg.ConnectionAttributes == "" {
		cfg.ConnectionAttributes = tag
		return
	}
	cfg.ConnectionAttributes += "," + tag
}

// ConnectWithTLS opens and verifies a MySQL connection like Connect, but also
// attaches a programmatic TLS configuration to the connection. tlsCfg == nil
// means no TLS (plaintext), identical to Connect.
//
// For the programmatic tlsCfg path the connection FAILS (it never silently falls
// back to plaintext) if the server cannot satisfy the requested TLS — this
// function never sets the driver's own AllowFallbackToPlaintext. A caller that
// wants an opportunistic fallback must detect the failure and retry with a nil
// tlsCfg itself, so any cleartext downgrade is an explicit, loggable decision
// (#946/#947). (An operator who puts tls=preferred in the DSN itself opts into
// the driver's own silent fallback — the DSN-precedence rule below hands that
// case to the driver by design.)
//
// An explicit tls= parameter already present in the DSN takes precedence: if the
// parsed config already carries any TLS setting, tlsCfg is ignored so an
// operator's own DSN choice always wins.
//
// Used by the stream path (internal/streamrun) so --ssl-mode protects the index
// write connection (full row images = PII, plus index credentials) and the
// source helper connection, not only the binlog replication stream (#946).
func ConnectWithTLS(dsn string, tlsCfg *tls.Config) (*sql.DB, error) {
	cfg, err := normalizeDSN(dsn)
	if err != nil {
		return nil, err
	}
	applyTLS(cfg, tlsCfg)

	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create MySQL connector: %w", err)
	}
	db := sql.OpenDB(boundConnect(connector, cfg.Timeout))
	if err := pingBounded(db, cfg.Timeout); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping MySQL: %w", err)
	}
	return db, nil
}

// applyTLS attaches tlsCfg to cfg unless the DSN already specified TLS (either a
// *tls.Config or a tls= name/mode), in which case the operator's choice wins.
// Split out so the precedence rule is unit-testable without a live server.
func applyTLS(cfg *mysql.Config, tlsCfg *tls.Config) {
	if tlsCfg == nil || cfg.TLS != nil || cfg.TLSConfig != "" {
		return
	}
	cfg.TLS = tlsCfg
}

// DSNHost returns the TCP host of a MySQL DSN, for use as a TLS ServerName
// (verify-identity only). It is best-effort and never errors: an unparseable
// DSN or a unix-socket DSN yields "" (hostname verification is meaningless over
// a socket), and the subsequent connect surfaces any real DSN error with proper
// context. Unlike ParseSourceDSN it imposes no TCP/port requirement, so it is
// safe to call on an index DSN that may legitimately use a socket.
func DSNHost(dsn string) string {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || strings.EqualFold(cfg.Net, "unix") {
		return ""
	}
	if h, _, err := net.SplitHostPort(cfg.Addr); err == nil {
		return h
	}
	return cfg.Addr
}

// DSNUser returns the user name of a go-sql-driver DSN, or "" when the DSN
// does not parse. For messages and logs that name an account; the password
// is never returned by anything here.
func DSNUser(dsn string) string {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return ""
	}
	return cfg.User
}

// DSNHasExplicitTLS reports whether the DSN sets its own tls= parameter (any
// value). Used to warn when a DSN's own TLS choice silently overrides a stronger
// --ssl-mode on the same connection (#946).
func DSNHasExplicitTLS(dsn string) bool {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return false
	}
	return cfg.TLSConfig != "" || cfg.TLS != nil
}

// ParseSourceDSN decomposes a go-sql-driver DSN into host, port, user, and
// password. It requires a TCP address and rejects unix-socket DSNs — binlog
// replication (BinlogSyncerConfig) and remote dumps both need a host:port.
func ParseSourceDSN(dsn string) (host string, port uint16, user, password string, err error) {
	cfg, parseErr := mysql.ParseDSN(dsn)
	if parseErr != nil {
		return "", 0, "", "", fmt.Errorf("invalid --source-dsn: %w", parseErr)
	}
	if strings.EqualFold(cfg.Net, "unix") {
		return "", 0, "", "", fmt.Errorf("--source-dsn uses a unix socket; binlog replication requires a TCP address")
	}
	h, p, splitErr := net.SplitHostPort(cfg.Addr)
	if splitErr != nil {
		return "", 0, "", "", fmt.Errorf("invalid address in --source-dsn %q: %w", cfg.Addr, splitErr)
	}
	portN, convErr := strconv.ParseUint(p, 10, 16)
	if convErr != nil {
		return "", 0, "", "", fmt.Errorf("invalid port in --source-dsn: %w", convErr)
	}
	return h, uint16(portN), cfg.User, cfg.Passwd, nil
}
