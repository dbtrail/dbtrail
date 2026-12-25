package doctor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/installid"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/status"
)

// CheckStatus is the outcome of a single preflight check. Constrained to the
// four constants below; unknown values are rejected by (*Report).add.
type CheckStatus string

const (
	StatusPass CheckStatus = "pass"
	StatusFail CheckStatus = "fail"
	StatusWarn CheckStatus = "warn"
	StatusSkip CheckStatus = "skip"
)

type CheckResult struct {
	Name   string      `json:"name"`
	Status CheckStatus `json:"status"`
	// Detail and Remediation are typically empty for StatusPass/StatusSkip and
	// populated for StatusFail/StatusWarn.
	Detail      string `json:"detail,omitempty"`
	Remediation string `json:"remediation,omitempty"`
	// Kind names the finding in a fixed word (kind.go), for a screen to
	// switch on; empty when it is none of them. Subjects are the things it
	// is about (the privileges missing, the tables without a key, the
	// setting that is wrong), and Statements, for tables without a key, one
	// statement per table. All three are empty on a pass.
	Kind       string   `json:"kind,omitempty"`
	Subjects   []string `json:"subjects,omitempty"`
	Statements []string `json:"statements,omitempty"`
	// Optional marks a WARN about something capture works fine without (the
	// SQL statement behind each change, noticing a column rename). The status
	// stays "warn" so scripts that read it keep working, but the report
	// counts it under Optional instead of Warnings, and screens fold it under
	// "Optional improvements". It never hides a FAIL: add counts a failure as
	// a failure whatever this says.
	Optional bool `json:"optional,omitempty"`
}

type Report struct {
	Checks   []CheckResult `json:"checks"`
	Passed   int           `json:"passed"`
	Failed   int           `json:"failed"`
	Warnings int           `json:"warnings"`
	Skipped  int           `json:"skipped"`
	// Optional counts the optional improvements: WARNs marked Optional, which
	// are not in Warnings. Passed+Failed+Warnings+Skipped+Optional is the
	// number of checks with a known status.
	Optional int `json:"optional"`

	// ReadyFooter / FixFooter customize the trailing one-line guidance in the TEXT
	// output (the all-passed line and the has-failures line respectively). They are
	// excluded from JSON. Empty values fall back to the default MySQL-oriented
	// guidance, so existing callers are unaffected; a non-MySQL caller (e.g.
	// bintrail-pg doctor) sets them to its own command names.
	ReadyFooter string `json:"-"`
	FixFooter   string `json:"-"`
}

// Add appends a check result and updates the counters. It is the exported entry
// point for callers building a Report outside this package — e.g. the PostgreSQL
// doctor, which cannot live in this package because internal/doctor must stay free
// of the pgx/pglogrepl dependency (cmd/bintrail's pgfree ban). MySQL's own Build
// uses the unexported add.
//
// Add (and the internal add) are the ONLY sanctioned way to grow a Report: appending
// to the exported Checks slice directly would leave Passed/Failed/Warnings/Skipped
// stale. Callers must always go through Add.
func (r *Report) Add(c CheckResult) { r.add(c) }

// binlogRetentionMinSeconds is the minimum binlog retention bintrail asks for
// (docs/streaming.md:279). Hoisted so the check function and any test referring
// to the threshold share a single source of truth.
const binlogRetentionMinSeconds = 172800

// queryErrorRemediation returns the generic remediation block for "the SELECT
// itself failed" FAIL paths. Connection drops outnumber permission gaps in
// practice, so retry is bullet 1 and grants are bullet 2.
func queryErrorRemediation(query string) string {
	return "The check could not query " + query + ". Common causes (most likely first):\n" +
		"  - Connection dropped or timed out: retry once before investigating further\n" +
		"  - User lacks required SELECT privilege on the relevant system table or variable\n" +
		"  - Server overloaded — raise the per-check timeout or check server load"
}

// isUnknownDatabaseErr reports whether err (possibly wrapped) is MySQL error
// 1049 (ER_BAD_DB, "Unknown database ..."): the DSN names a database that
// doesn't exist yet. `bintrail init` (and therefore `up`) creates the index
// database itself, so the index checks must treat 1049 as "probe the server
// instead", not as a hard failure — the remediation text already promised as
// much before the behavior matched it (#384).
func isUnknownDatabaseErr(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1049
}

// connectWithoutDB reconnects to the DSN's server with the database name
// stripped (the same DBName="" + FormatDSN pattern as
// indexer.EnsureDatabase, but routed through config.Connect to keep parseTime and
// the connect timeout), for checks that must run before the index database
// exists.
func connectWithoutDB(dsn string) (*sql.DB, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	cfg.DBName = ""
	return config.Connect(cfg.FormatDSN())
}

// Build runs every preflight check and returns the structured
// report without rendering it — the seam the control-plane supervisor uses to
// surface doctor results as cards in the console UI (runDoctorTo keeps the
// CLI's write-and-exit behavior on top of it).
// BuildOption tunes what Build reports without widening its signature for
// every caller that does not care.
type BuildOption func(*buildConfig)

type buildConfig struct {
	retainNote string
	// dropsPaused is WithDropsPaused: the rotation loop's upgrade guard is
	// refusing to drop on the assumed window.
	dropsPaused   *DropsPaused
	snapshot      snapshotState
	sourceOnly    bool
	loopbackRetry func(host, port string) string
	// sourceSSL, when set, is how the source connection uses TLS (see
	// WithSourceSSL). nil keeps the DSN's own tls= as the only TLS setting.
	sourceSSL *config.SSL
	// fullReadLock is WithFullReadLock: what the next full read of an RDS or
	// Aurora source needs. nil where no full read is taken.
	fullReadLock func(ctx context.Context, db *sql.DB, schemas []string) (FullReadLock, error)
	// console is set by ForConsole: the report is for the web console.
	console bool
}

// WithSourceSSL makes the checks open the source the way capture does:
// config.ConnectSSL with the same TLS mode and files (#879/#946). Without it,
// a server that only accepts encrypted connections (require_secure_transport)
// failed the checks in cleartext while capture, over TLS, would have worked.
// Pass the value capture gets: a console entry's ServerEntry.SourceSSL, or
// watch's --ssl-* flags.
func WithSourceSSL(ssl config.SSL) BuildOption {
	return func(c *buildConfig) { c.sourceSSL = &ssl }
}

// openSource opens the source for the checks: through config.ConnectSSL when
// WithSourceSSL was given, else config.Connect (the DSN's tls= alone). Under
// "preferred", a server with no TLS at all is checked in cleartext, as capture
// will connect to it, and that is logged as a warning: a person asked for
// these checks, so it runs once per ask, not on a timer.
func (c *buildConfig) openSource(dsn string) (*sql.DB, error) {
	if c.sourceSSL == nil {
		return config.Connect(dsn)
	}
	return config.ConnectSSL(dsn, *c.sourceSSL, func(err error) {
		slog.Warn("doctor: the source offers no TLS; checking it WITHOUT encryption "+
			"(ssl mode preferred), the way capture will connect to it",
			"host", config.DSNHost(dsn), "error", err)
	})
}

// WithRetainNote names WHERE the retention window came from, for the capacity
// projection to print beside it (#1709): with no --retain set, the window is
// the one each index was created under, not the running default.
func WithRetainNote(note string) BuildOption {
	return func(c *buildConfig) { c.retainNote = note }
}

// WithDropsPaused tells the capacity check that the rotation loop is refusing
// to drop on the window it was given (the upgrade guard, #2323), so the index
// is graded as growing unbounded instead of projected over that window. Only
// for a caller that ASSUMED the window from the index's own record: with a
// window the operator passed, the guard does not apply.
func WithDropsPaused(oldest time.Time) BuildOption {
	return func(c *buildConfig) { c.dropsPaused = &DropsPaused{Oldest: oldest} }
}

// WithRotationWindow is how a DAEMON's doctor run (a preflight, the web
// interface's Checks report) hands over what its rotation loop does with the
// index (#2328): note names where an implicit window came from, and paused
// says the loop's upgrade guard is refusing to drop on it, with the oldest
// partition it protects. The caller resolves both with the loop's own
// settings (rotation.ResolveWindowDSN); this package only grades.
func WithRotationWindow(note string, paused bool, oldest time.Time) BuildOption {
	return func(c *buildConfig) {
		c.retainNote = note
		c.dropsPaused = nil
		if paused {
			c.dropsPaused = &DropsPaused{Oldest: oldest, InDaemon: true}
		}
	}
}

// ForUnsavedServer runs the source half of the checks for a server that is not
// saved yet: the web interface's Test connection on a new server (#1767). Its
// index does not exist, so the first schema snapshot is certainly still to be
// taken, and the index checks are left out: the write-access check creates and
// drops a probe database, and Test has to leave nothing behind. Save runs them.
func ForUnsavedServer() BuildOption {
	return func(c *buildConfig) {
		c.snapshot = snapshotPending
		c.sourceOnly = true
	}
}

// ForConsole leaves out the checks a web-console user has nothing to act on.
// Today that is the foreign keys that cascade: they are the user's design,
// and the console's Restore includes the child rows when the parent table is
// picked. Left out at the source, the check is in no list, count or light the
// console draws. `bintrail doctor` and the watch preflight keep it.
func ForConsole() BuildOption {
	return func(c *buildConfig) { c.console = true }
}

// snapshotState is what the index says about its first schema snapshot.
// metadata.EnsureResolver takes that snapshot when schema_snapshots holds
// none. Since #3369 it leaves out a table without a primary key (or not on
// InnoDB) and captures the rest, like every later snapshot, so the state
// matters for one case only: when NO table in scope can be captured, the
// first snapshot refuses and capture never starts (#1766 graded every finding
// a FAIL here, when the first snapshot still refused whole).
type snapshotState int

const (
	snapshotUnknown snapshotState = iota // no index to ask, or asking failed
	snapshotPending                      // the first snapshot is still to be taken
	snapshotTaken                        // the index already holds one
)

// firstSnapshotState asks the index whether its first schema snapshot is still
// to be taken, with EnsureResolver's own question. An index database that does
// not exist yet (1049), or has no schema_snapshots table (1146), is pending:
// init creates both and the first snapshot follows. Anything else it cannot
// answer is unknown, which grades the missing-key finding a warning, as before.
func firstSnapshotState(ctx context.Context, indexDSN string) snapshotState {
	cfg, err := mysql.ParseDSN(indexDSN)
	if err != nil || cfg.DBName == "" {
		return snapshotUnknown
	}
	db, err := config.Connect(indexDSN)
	if err != nil {
		if isUnknownDatabaseErr(err) {
			return snapshotPending
		}
		return snapshotUnknown
	}
	defer db.Close()
	return snapshotStateOn(ctx, db)
}

func snapshotStateOn(ctx context.Context, db *sql.DB) snapshotState {
	var id int64
	err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&id)
	var me *mysql.MySQLError
	switch {
	case errors.As(err, &me) && me.Number == 1146:
		return snapshotPending
	case err != nil:
		return snapshotUnknown
	case id == 0:
		return snapshotPending
	}
	return snapshotTaken
}

func Build(parent context.Context, sourceDSN, indexDSN, schemasCSV string, indexRetain time.Duration, opts ...BuildOption) *Report {
	var cfg buildConfig
	for _, o := range opts {
		o(&cfg)
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()

	report := &Report{}
	schemas := cliutil.ParseSchemaList(schemasCSV)

	// ── Source MySQL checks ──────────────────────────────────────────────────
	// A TLS setting that cannot be used is a local problem: say which one,
	// before any connection attempt, instead of the network advice below.
	if cfg.sourceSSL != nil {
		s := *cfg.sourceSSL
		if _, err := config.BuildTLSConfig(s.Mode, s.CA, s.Cert, s.Key, config.DSNHost(sourceDSN)); err != nil {
			c := CheckResult{Name: SourceConnectionCheckName, Status: StatusFail, Detail: err.Error()}
			if detail, fix, ok := TLSSettingsText(err); ok {
				c.Detail, c.Remediation = detail, fix
			}
			report.add(c)
			return report
		}
	}
	sourceDB, err := cfg.openSource(sourceDSN)
	if err != nil {
		c := CheckResult{
			Name:   SourceConnectionCheckName,
			Status: StatusFail,
			Detail: err.Error(),
			Kind:   ClassifyConnectError(err),
			// Worded for both the terminal and the console (#1783): the
			// console has no --source-dsn to fix, and the port is whatever
			// the source uses, not 3306.
			Remediation: "Check that your MySQL answers from the machine DBTrail runs on:\n\n" +
				"  mysql -h <host> -P <port> -u <user> -p\n\n" +
				"On RDS or Aurora, its security group must allow inbound connections from that machine on the database's port.",
		}
		if alt := proveLoopback(sourceDSN, c.Kind, cfg.loopbackRetry); alt != "" {
			c.Kind = KindLoopbackInContainer
			c.Detail += "; a MySQL server answered at " + alt + " instead"
			c.Remediation = loopbackRemediation(sourceDSN, alt)
		}
		if refusesUnencrypted(err) {
			c.Detail, c.Remediation = unencryptedRefusal(sourceDSN, cfg.sourceSSL)
		}
		report.add(c)
		return report
	}
	defer sourceDB.Close()

	conn, version := checkSourceConnection(ctx, sourceDB)
	report.add(conn)
	if c, ok := checkMariaDBVersion(version); ok {
		report.add(c)
	}
	// MariaDB has no SET PERSIST (#3764): the fixes below give it SET GLOBAL
	// and the configuration file line. An unread version keeps the MySQL text.
	// A new check whose fix says SET PERSIST must take this flag too, and get
	// a row in TestSetPersistFixes_MariaDB_3764.
	mariadb := isMariaDB(version)
	for _, check := range []func() CheckResult{
		func() CheckResult { return checkLogBin(ctx, sourceDB) },
		func() CheckResult { return checkBinlogFormat(ctx, sourceDB, mariadb) },
		func() CheckResult { return checkBinlogRowImage(ctx, sourceDB, mariadb) },
	} {
		report.add(rdsBinlogFix(ctx, sourceDB, sourceDSN, check()))
	}
	report.add(checkBinlogRetention(ctx, sourceDB, mariadb))
	report.add(checkSyncBinlog(ctx, sourceDB, mariadb))
	if c, ok := checkGaleraGTID(ctx, sourceDB); ok {
		report.add(c)
	}
	report.add(checkStatementCapture(ctx, sourceDB))
	report.add(checkRowMetadata(ctx, sourceDB, mariadb))
	report.add(checkBinlogRowValueOptions(ctx, sourceDB))
	report.add(checkReplicationGrants(ctx, sourceDB))
	report.add(cfg.fullReadLockGrants(ctx, sourceDB, config.DSNHost(sourceDSN), schemas))
	report.add(checkServerIDCollision(ctx, sourceDB, sourceDSN, indexDSN))
	if !cfg.console {
		report.add(checkFKCascades(sourceDB, schemas))
	}
	report.add(checkSchemaVisibility(ctx, sourceDB, schemas))
	snapshot := cfg.snapshot
	if snapshot == snapshotUnknown && indexDSN != "" {
		snapshot = firstSnapshotState(ctx, indexDSN)
	}
	report.add(checkPrimaryKeys(sourceDB, schemas, snapshot))
	report.add(checkInnoDB(sourceDB, schemas, snapshot))
	report.add(checkExtensionTypes(sourceDB, schemas, snapshot))

	// ── Index MySQL checks (optional) ─────────────────────────────────────────
	if cfg.sourceOnly {
		return report
	}
	if indexDSN != "" {
		indexCfg, parseErr := mysql.ParseDSN(indexDSN)
		if parseErr != nil {
			report.add(CheckResult{
				Name:        "Index DSN parse",
				Status:      StatusFail,
				Detail:      parseErr.Error(),
				Remediation: `Expected DSN format: user:pass@tcp(host:port)/binlog_index`,
			})
		} else if indexCfg.DBName == "" {
			report.add(CheckResult{
				Name:        "Index DSN database name",
				Status:      StatusFail,
				Detail:      "DSN does not include a database name",
				Remediation: "Add a database name to the DSN, e.g. user:pass@tcp(host:3306)/binlog_index",
			})
		} else {
			report.add(checkSourceIndexColocation(sourceDSN, indexDSN))
			report.add(checkIndexConnection(ctx, indexDSN, indexCfg.DBName))
			report.add(checkIndexWriteAccess(ctx, indexDSN, indexCfg.DBName))
			report.add(checkIndexCapacity(ctx, indexDSN, indexCfg.DBName, indexRetain, cfg.retainNote, cfg.dropsPaused))
			report.add(checkIndexBufferPool(ctx, indexDSN))
		}
	} else {
		report.add(CheckResult{
			Name:   "Index database",
			Status: StatusSkip,
			Detail: "--index-dsn not provided",
		})
	}

	return report
}

// checkSourceConnection also returns the VERSION() it read ("" on failure), so
// the MariaDB version row needs no query of its own.
func checkSourceConnection(ctx context.Context, db *sql.DB) (CheckResult, string) {
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return CheckResult{
			Name:   SourceConnectionCheckName,
			Status: StatusFail,
			Detail: err.Error(),
			Remediation: "The connection opened but SELECT VERSION() failed. Common causes:\n" +
				"  - Transient network issue: retry once before investigating further\n" +
				"  - Server restarted mid-handshake: wait and retry",
		}, ""
	}
	return CheckResult{
		Name:   SourceConnectionCheckName,
		Status: StatusPass,
		Detail: sourceDescription(ctx, db, version),
	}, version
}

func checkLogBin(ctx context.Context, db *sql.DB) CheckResult {
	var val string
	err := db.QueryRowContext(ctx, "SELECT @@log_bin").Scan(&val)
	if err != nil {
		return CheckResult{
			Name:        "log_bin enabled",
			Status:      StatusFail,
			Detail:      err.Error(),
			Remediation: queryErrorRemediation("@@log_bin"),
		}
	}
	if val != "1" && !strings.EqualFold(val, "ON") {
		return CheckResult{
			Name:     "log_bin enabled",
			Status:   StatusFail,
			Detail:   fmt.Sprintf("log_bin=%q (binary logging is OFF)", val),
			Kind:     KindBinlogSettings,
			Subjects: []string{"log_bin"},
			Remediation: "Binary logging is disabled. Set in my.cnf and restart MySQL:\n\n" +
				"  [mysqld]\n" +
				"  log_bin = mysql-bin\n" +
				"  server_id = 1\n\n" +
				"Then restart MySQL. log_bin cannot be enabled at runtime.",
		}
	}
	return CheckResult{Name: "log_bin enabled", Status: StatusPass, Detail: "ON"}
}

// isMariaDB is whether the VERSION() Build read names MariaDB; false when it
// could not be read.
func isMariaDB(version string) bool {
	return metadata.ClassifyVersion(version) == metadata.FlavorMariaDB
}

// mariadbNoPersist is the one sentence of a MariaDB fix that names SET
// PERSIST, to say there is none.
const mariadbNoPersist = "MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):"

// mariadbSetting is how a MariaDB source, which has no SET PERSIST (#3764),
// changes a global variable for good: SET GLOBAL now, and the line for the
// server's configuration file so the value survives a restart. sqlValue is the
// value as SQL writes it, cnfValue as my.cnf does.
func mariadbSetting(variable, sqlValue, cnfValue string) string {
	return "  SET GLOBAL " + variable + " = " + sqlValue + ";\n\n" +
		mariadbNoPersist + "\n\n" +
		"  [mysqld]\n" +
		"  " + variable + " = " + cnfValue
}

func checkBinlogFormat(ctx context.Context, db *sql.DB, mariadb bool) CheckResult {
	err := metadata.ValidateBinlogFormatContext(ctx, db)
	if err != nil {
		var kind string
		var subjects []string
		if fe := (*metadata.BinlogFormatError)(nil); errors.As(err, &fe) {
			kind, subjects = KindBinlogSettings, []string{"binlog_format"}
		}
		fix := "Set on the source MySQL (MySQL 8.0+ — survives restart without editing my.cnf):\n\n" +
			"  SET PERSIST binlog_format = 'ROW';\n\n" +
			"On MySQL 5.7 use SET GLOBAL and also add to my.cnf:\n\n" +
			"  [mysqld]\n" +
			"  binlog_format = ROW"
		if mariadb {
			fix = "Set on the source MariaDB:\n\n" + mariadbSetting("binlog_format", "'ROW'", "ROW")
		}
		return CheckResult{
			Name:        "binlog_format=ROW",
			Status:      StatusFail,
			Detail:      err.Error(),
			Kind:        kind,
			Subjects:    subjects,
			Remediation: fix,
		}
	}
	return CheckResult{Name: "binlog_format=ROW", Status: StatusPass, Detail: "ROW"}
}

// rowImageWhy closes both binlog_row_image fixes.
const rowImageWhy = "Without FULL, UPDATE/DELETE binlog events omit unchanged columns, " +
	"so bintrail cannot reconstruct full before/after images for recovery."

func checkBinlogRowImage(ctx context.Context, db *sql.DB, mariadb bool) CheckResult {
	err := metadata.ValidateBinlogRowImageContext(ctx, db)
	if err != nil {
		var kind string
		var subjects []string
		if ie := (*metadata.RowImageError)(nil); errors.As(err, &ie) {
			kind, subjects = KindBinlogSettings, []string{"binlog_row_image"}
		}
		fix := "Set on the source MySQL (MySQL 8.0+ — survives restart):\n\n" +
			"  SET PERSIST binlog_row_image = 'FULL';\n\n" +
			"On MySQL 5.7 use SET GLOBAL and also add to my.cnf:\n\n" +
			"  [mysqld]\n" +
			"  binlog_row_image = FULL\n\n" +
			rowImageWhy
		if mariadb {
			fix = "Set on the source MariaDB:\n\n" + mariadbSetting("binlog_row_image", "'FULL'", "FULL") + "\n\n" + rowImageWhy
		}
		return CheckResult{
			Name:        "binlog_row_image=FULL",
			Status:      StatusFail,
			Detail:      err.Error(),
			Kind:        kind,
			Subjects:    subjects,
			Remediation: fix,
		}
	}
	return CheckResult{Name: "binlog_row_image=FULL", Status: StatusPass, Detail: "FULL"}
}

// checkBinlogRowValueOptions warns when the source sets
// binlog_row_value_options=PARTIAL_JSON. With that option MySQL logs partial
// JSON updates (JSON_SET/JSON_REPLACE/JSON_REMOVE) as compact diff fragments in
// the row image rather than the full column value; bintrail's parser cannot
// apply those partial diffs and skips the affected JSON updates at runtime with
// only a log warning — a silent capture gap for JSON columns (#777). Advisory
// only (WARN, never FAIL): the option is harmless on sources with no
// partially-updated JSON columns and is the operator's binlog-size tradeoff, but
// they must know it can drop JSON updates. Absent variable (MySQL <8.0, MariaDB)
// → SKIP; empty value (the default) → PASS.
func checkBinlogRowValueOptions(ctx context.Context, db *sql.DB) CheckResult {
	const name = "binlog_row_value_options (JSON capture)"
	var val string
	if err := db.QueryRowContext(ctx, "SELECT @@binlog_row_value_options").Scan(&val); err != nil {
		// MySQL error 1193 (unknown system variable) means the server predates
		// the option or is a flavor that lacks it — nothing to check, not a fault.
		var myErr *mysql.MySQLError
		if errors.As(err, &myErr) && myErr.Number == 1193 {
			return CheckResult{Name: name, Status: StatusSkip, Detail: "binlog_row_value_options is not available on this server"}
		}
		return CheckResult{Name: name, Status: StatusWarn, Detail: "could not read binlog_row_value_options: " + err.Error()}
	}
	up := strings.ToUpper(strings.TrimSpace(val))
	if up == "" {
		return CheckResult{Name: name, Status: StatusPass, Detail: "full JSON row images"}
	}
	if strings.Contains(up, "PARTIAL_JSON") {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("binlog_row_value_options=%q — partial JSON updates are logged as diffs bintrail cannot apply, so those JSON updates are skipped at capture (silent for JSON columns)", val),
			Remediation: "Disable partial-JSON binlog logging on the source so JSON updates are captured in full:\n\n" +
				"  SET PERSIST binlog_row_value_options = '';\n\n" +
				"This makes JSON UPDATEs log the whole column value (larger binlog) instead of an unappliable partial diff.",
		}
	}
	// Any other non-empty value is unrecognized. A doctor check whose job is to
	// surface capture gaps must not paint an unknown setting green — WARN rather
	// than fall through to a reassuring PASS.
	return CheckResult{
		Name:   name,
		Status: StatusWarn,
		Detail: fmt.Sprintf("binlog_row_value_options=%q is unrecognized — verify it does not enable partial JSON row logging, or JSON updates may be skipped at capture", val),
		Remediation: "If you did not set this deliberately, clear it for full JSON row images:\n\n" +
			"  SET PERSIST binlog_row_value_options = '';",
	}
}

// checkBinlogRetention emits a WARN (not FAIL) when binlog retention is below
// the 2-day recommendation in docs/streaming.md — short windows can leave
// bintrail unable to fill gaps after a restart.
func checkBinlogRetention(ctx context.Context, db *sql.DB, mariadb bool) CheckResult {
	// On RDS/Aurora the effective retention is governed by the
	// mysql.rds_configuration 'binlog retention hours' setting, NOT by
	// @@binlog_expire_logs_seconds (which reports the engine default and can
	// paint a green PASS while RDS purges binlogs as soon as replication no
	// longer needs them — #812). When that row is queryable, base the verdict
	// on it. Absent table/row (non-RDS) → fall through to the standard probe.
	rdsRaw, isRDS, probeErr := rdsBinlogRetentionHours(ctx, db)
	switch {
	case probeErr != nil && !deniedOffRDS(ctx, db, probeErr):
		// A permission/transient failure reading mysql.rds_configuration must not
		// be laundered into "not RDS" (which would fall through to the engine
		// variable and paint a misleading PASS). Surface it, unless it is a
		// refusal on a server whose own paths show it is not RDS (#3452).
		return rdsProbeErrorCheck(ctx, db, probeErr)
	case isRDS:
		return rdsBinlogRetentionVerdict("Binlog retention >= 2 days", rdsRaw)
	}

	var raw string
	// binlog_expire_logs_seconds is MySQL 8.0+; older servers use expire_logs_days.
	err := db.QueryRowContext(ctx, "SELECT @@binlog_expire_logs_seconds").Scan(&raw)
	if err != nil {
		// Try the legacy variable.
		var days string
		if dErr := db.QueryRowContext(ctx, "SELECT @@expire_logs_days").Scan(&days); dErr == nil {
			d, parseErr := strconv.Atoi(days)
			if parseErr != nil {
				return CheckResult{
					Name:   "Binlog retention >= 2 days",
					Status: StatusWarn,
					Detail: fmt.Sprintf("could not parse expire_logs_days=%q: %v", days, parseErr),
				}
			}
			if d < 2 {
				fix := "  SET PERSIST expire_logs_days = 2;"
				if mariadb {
					fix = mariadbSetting("expire_logs_days", "2", "2")
				}
				return CheckResult{
					Name:        "Binlog retention >= 2 days",
					Status:      StatusWarn,
					Detail:      fmt.Sprintf("expire_logs_days=%d (legacy variable)", d),
					Remediation: "Set retention to at least 2 days so bintrail can fill gaps after a restart:\n\n" + fix,
				}
			}
			return CheckResult{Name: "Binlog retention >= 2 days", Status: StatusPass, Detail: days + " days"}
		}
		return CheckResult{
			Name:   "Binlog retention >= 2 days",
			Status: StatusWarn,
			Detail: "could not read binlog retention setting: " + err.Error(),
		}
	}
	seconds, parseErr := strconv.Atoi(raw)
	if parseErr != nil {
		return CheckResult{
			Name:   "Binlog retention >= 2 days",
			Status: StatusWarn,
			Detail: fmt.Sprintf("could not parse binlog_expire_logs_seconds=%q: %v", raw, parseErr),
		}
	}
	if seconds == 0 {
		// 0 = never expire; harmless for bintrail (retention is effectively infinite).
		return CheckResult{
			Name:   "Binlog retention >= 2 days",
			Status: StatusWarn,
			Detail: "binlog_expire_logs_seconds=0 (no automatic expiration)",
		}
	}
	if seconds < binlogRetentionMinSeconds {
		fix := fmt.Sprintf("  SET PERSIST binlog_expire_logs_seconds = %d;", binlogRetentionMinSeconds)
		if mariadb {
			secs := strconv.Itoa(binlogRetentionMinSeconds)
			fix = mariadbSetting("binlog_expire_logs_seconds", secs, secs)
		}
		return CheckResult{
			Name:   "Binlog retention >= 2 days",
			Status: StatusWarn,
			Detail: fmt.Sprintf("binlog_expire_logs_seconds=%d (%dh)", seconds, seconds/3600),
			Remediation: fmt.Sprintf("Set retention to at least 2 days (%ds) so bintrail can fill gaps after a restart:\n\n",
				binlogRetentionMinSeconds) + fix,
		}
	}
	return CheckResult{
		Name:   "Binlog retention >= 2 days",
		Status: StatusPass,
		Detail: fmt.Sprintf("%dh", seconds/3600),
	}
}

// rdsProbeErrorCheck is the warning for a failed read of
// mysql.rds_configuration on a server that may be RDS or Aurora: the engine
// variable could overstate the retention there, so it is not consulted.
func rdsProbeErrorCheck(ctx context.Context, db *sql.DB, probeErr error) CheckResult {
	return CheckResult{
		Name:   "Binlog retention >= 2 days",
		Status: StatusWarn,
		Detail: "could not read mysql.rds_configuration ('binlog retention hours'): " + probeErr.Error() +
			" — if this is RDS/Aurora, the engine variable below can overstate the real retention",
		Remediation: "On RDS/Aurora, grant the check user read access so bintrail can verify the managed retention:\n\n" +
			"  GRANT SELECT ON mysql.rds_configuration TO " + currentAccount(ctx, db) + ";",
	}
}

// serverPathsQuery reads where the server runs from and keeps its data. Both
// are global variables any account may read: no privilege is needed.
const serverPathsQuery = "SELECT @@basedir, @@datadir"

// deniedOffRDS reports whether probeErr, the failed read of
// mysql.rds_configuration, is a permission refusal on a server that is not
// RDS or Aurora, where the table does not exist and the refusal says nothing
// (#3452). MySQL checks the privilege before it looks for the table, so an
// account with SELECT on its own schema only, as the Quick Start grants, gets
// 1142 on a self-hosted server too: the error alone cannot tell the two
// apart.
//
// The host name cannot either. doctor.ManagedFromHost recognizes an
// *.rds.amazonaws.com endpoint, but RDS is also reached by IP, through an
// SSH tunnel on 127.0.0.1, or under a CNAME of the operator's own: a host
// that does not look like RDS proves nothing, and silencing the warning on
// it would hide a real RDS problem. The server's own paths do not depend on
// how it is reached: RDS and Aurora run from /rdsdbbin/ and keep their data
// under /rdsdbdata/.
//
// So true only when every part of that answer was read: the error is 1142,
// both paths came back non-empty, and neither has an RDS shape. Any other
// error (a lost connection, a lock wait) and any failed, NULL or empty answer
// keep the warning. An RDS shape in either path keeps it too: a warning too
// many is the safe side of this guess.
func deniedOffRDS(ctx context.Context, db *sql.DB, probeErr error) bool {
	var myErr *mysql.MySQLError
	if !errors.As(probeErr, &myErr) || myErr.Number != 1142 {
		return false
	}
	var basedir, datadir sql.NullString
	if err := db.QueryRowContext(ctx, serverPathsQuery).Scan(&basedir, &datadir); err != nil {
		slog.Debug("doctor: could not read the server's paths; keeping the RDS retention warning", "error", err)
		return false
	}
	for _, p := range []sql.NullString{basedir, datadir} {
		if !p.Valid || strings.TrimSpace(p.String) == "" || isRDSPath(p.String) {
			return false
		}
	}
	return true
}

// placeholderAccount is what a GRANT names when the real account is unknown.
const placeholderAccount = "'<user>'@'%'"

// currentAccount is the account this connection authenticated as, from
// CURRENT_USER() on the same pool, ready to paste into a GRANT. It falls back
// to placeholderAccount when the query fails or grantAccount cannot name the
// answer safely: a fix with a placeholder is still a fix, a wrong account is
// not.
func currentAccount(ctx context.Context, db *sql.DB) string {
	var cu string
	if err := db.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&cu); err != nil {
		slog.Debug("doctor: CURRENT_USER() failed; the GRANT keeps a placeholder", "error", err)
		return placeholderAccount
	}
	if a := grantAccount(cu); a != "" {
		return a
	}
	return placeholderAccount
}

// grantAccount turns CURRENT_USER()'s user@host into `user`@`host`. The split
// is at the LAST @: a host never holds one, a user name may. Each part is
// quoted with status.QuoteIdentifier, the quoting doctor already uses for the
// table statements (backquotes, a backquote inside doubled); MySQL accepts
// backquoted account parts, and unlike single quotes their escaping does not
// depend on NO_BACKSLASH_ESCAPES. "" when there is nothing safe to name: no
// @, an empty user (the anonymous account) or host, or a line break, which
// would split the statement across the fix's code block.
func grantAccount(currentUser string) string {
	i := strings.LastIndexByte(currentUser, '@')
	if i <= 0 || i == len(currentUser)-1 || strings.ContainsAny(currentUser, "\r\n") {
		return ""
	}
	return status.QuoteIdentifier(currentUser[:i]) + "@" + status.QuoteIdentifier(currentUser[i+1:])
}

// rdsBinlogRetentionHours reads the RDS/Aurora-managed binlog retention from
// mysql.rds_configuration, distinguishing three outcomes so a permission failure
// is never mistaken for "not RDS" (#812):
//   - row read (value may be NULL, the RDS default) → isRDS=true, probeErr=nil.
//   - sql.ErrNoRows (table exists, row unset) → still RDS → isRDS=true so the
//     caller WARNs rather than trusting the engine variable.
//   - 1146 no-such-table → a self-managed server, genuinely not RDS → isRDS=false.
//   - any other error (1142 permission, transient) → probeErr set, so the caller
//     surfaces it instead of falling back to the misleading engine-variable PASS
//     (except a 1142 on a server deniedOffRDS shows is not RDS, #3452).
func rdsBinlogRetentionHours(ctx context.Context, db *sql.DB) (raw sql.NullString, isRDS bool, probeErr error) {
	var v sql.NullString
	err := db.QueryRowContext(ctx,
		"SELECT value FROM mysql.rds_configuration WHERE name = 'binlog retention hours'").Scan(&v)
	switch {
	case err == nil:
		return v, true, nil
	case errors.Is(err, sql.ErrNoRows):
		return sql.NullString{}, true, nil
	default:
		var myErr *mysql.MySQLError
		if errors.As(err, &myErr) && myErr.Number == 1146 {
			return sql.NullString{}, false, nil
		}
		return sql.NullString{}, false, err
	}
}

// rdsBinlogRetentionVerdict turns the RDS-managed 'binlog retention hours'
// value into a check result. NULL (the RDS default) or a sub-2-day value →
// WARN with the CALL mysql.rds_set_configuration remediation; >= 2 days → PASS.
func rdsBinlogRetentionVerdict(name string, raw sql.NullString) CheckResult {
	const minHours = binlogRetentionMinSeconds / 3600 // 48
	setRemediation := fmt.Sprintf(
		"Set RDS/Aurora binlog retention to at least 2 days so bintrail can fill gaps after a restart:\n\n"+
			"  CALL mysql.rds_set_configuration('binlog retention hours', %d);", minHours)

	if !raw.Valid {
		return CheckResult{
			Name:        name,
			Status:      StatusWarn,
			Detail:      "RDS/Aurora 'binlog retention hours' is NULL (the default) — RDS purges binlogs as soon as replication no longer needs them, regardless of binlog_expire_logs_seconds",
			Remediation: setRemediation,
		}
	}
	hours, parseErr := strconv.Atoi(strings.TrimSpace(raw.String))
	if parseErr != nil {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("could not parse RDS 'binlog retention hours'=%q: %v", raw.String, parseErr),
		}
	}
	if hours*3600 < binlogRetentionMinSeconds {
		return CheckResult{
			Name:        name,
			Status:      StatusWarn,
			Detail:      fmt.Sprintf("RDS 'binlog retention hours'=%d (below 2 days) — this, not binlog_expire_logs_seconds, governs binlog retention on RDS/Aurora", hours),
			Remediation: setRemediation,
		}
	}
	return CheckResult{
		Name:   name,
		Status: StatusPass,
		Detail: fmt.Sprintf("%dh (RDS binlog retention hours)", hours),
	}
}

// checkServerIDCollision warns when the replication server-id capture will use
// (serverid.DeriveForInstall: the source's host:user:dbname and this
// installation's index) collides with the source's own @@server_id (#819): a
// 1/2^32 hash collision that would kick the source off its own replica
// identity. With the index's identity in the id, two installations capturing
// the same source no longer derive the same one; when the index cannot be
// asked (no index DSN, or it does not answer) the id shown is the source-only
// one, which capture will not use, and the detail says so. Advisory only (WARN,
// never FAIL): a topology property to surface, not to block boot on.
func checkServerIDCollision(ctx context.Context, db *sql.DB, sourceDSN, indexDSN string) CheckResult {
	const name = "Replication server-id collision"
	derived, sourceOnly, err := installid.DeriveForInstall(ctx, sourceDSN, indexDSN)
	if err != nil {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: "could not derive replication server-id from the source connection: " + err.Error(),
		}
	}
	var srcRaw string
	if err := db.QueryRowContext(ctx, "SELECT @@server_id").Scan(&srcRaw); err != nil {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: "could not read @@server_id: " + err.Error(),
		}
	}
	srcID, parseErr := strconv.ParseUint(strings.TrimSpace(srcRaw), 10, 64)
	if parseErr != nil {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("could not parse @@server_id=%q: %v", srcRaw, parseErr),
		}
	}
	if srcID == uint64(derived) {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("derived replication server-id %d equals the source's own @@server_id — the replication connection would collide and MySQL would reject or flap the stream", derived),
			Remediation: "The server-id is derived from the source connection's host, user and database. " +
				"Connect with a different user, or a different spelling of the host, to move it off the source's @@server_id. " +
				"On the command line, --server-id sets one explicitly.",
		}
	}
	detail := fmt.Sprintf("derived server-id %d (source @@server_id=%d)", derived, srcID)
	if sourceOnly != nil {
		// Not the id capture will use: capture adds its index, which this
		// run could not ask. Said, so the number is not copied as the one
		// in use.
		detail = fmt.Sprintf("derived server-id %d from the source connection alone (source @@server_id=%d); capture also uses the index it writes to, so the id in use is another one, shown when this check is run with that index", derived, srcID)
	}
	return CheckResult{Name: name, Status: StatusPass, Detail: detail}
}

// checkSyncBinlog warns when the source's sync_binlog is not 1: with
// sync_binlog=0 (or N>1), an OS crash can drop committed transactions from the
// binlog tail before bintrail's stream ever reads them — a fundamental,
// source-side loss no amount of gap-detection on the index side can recover,
// because the data never reached the binlog at all. This is advisory only
// (never FAIL): it is the source operator's durability tradeoff, and the
// cheapest thing bintrail can do is make sure they know about it.
func checkSyncBinlog(ctx context.Context, db *sql.DB, mariadb bool) CheckResult {
	const name = "Source sync_binlog=1 (crash-safety)"
	var val string
	if err := db.QueryRowContext(ctx, "SELECT @@sync_binlog").Scan(&val); err != nil {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			Detail: "could not read @@sync_binlog: " + err.Error(),
		}
	}
	if val == "1" {
		return CheckResult{Name: name, Status: StatusPass, Detail: "sync_binlog=1"}
	}
	fix := "  SET PERSIST sync_binlog = 1;"
	if mariadb {
		fix = mariadbSetting("sync_binlog", "1", "1")
	}
	return CheckResult{
		Name:   name,
		Status: StatusWarn,
		Detail: fmt.Sprintf("sync_binlog=%s — an OS crash can drop the binlog's tail of already-committed transactions before bintrail ever streams them; this loss happens upstream of bintrail and cannot be detected until a later `bintrail verify` reports a MISMATCH", val),
		Remediation: "Set sync_binlog=1 on the source for crash-safe binary logging (fsyncs the binlog on every " +
			"commit — a throughput/durability tradeoff you may already be making deliberately):\n\n" +
			fix + "\n\n" +
			"If you keep sync_binlog at a weaker setting for throughput reasons, be aware that a source crash can " +
			"silently lose committed data bintrail never had a chance to capture.",
	}
}

// checkStatementCapture reports whether the source logs the original SQL
// statement alongside each row event (#699): MySQL's
// binlog_rows_query_log_events or MariaDB's binlog_annotate_row_events. The
// capture is OPTIONAL — it feeds the query_text/query_hash forensics columns —
// so this check never FAILs: ON → PASS, OFF → WARN marked Optional with an enable suggestion
// (validate, never set), variable absent on both probes → SKIP. Both probes use
// SELECT @@var, which errors (MySQL 1193) rather than returning rows for a
// variable the flavor doesn't have — the checkBinlogRetention fallback pattern.
func checkStatementCapture(ctx context.Context, db *sql.DB) CheckResult {
	const name = "Statement capture (query_text)"
	isOn := func(val string) bool { return val == "1" || strings.EqualFold(val, "ON") }
	// Only MySQL error 1193 (unknown system variable) means the variable is
	// genuinely absent; any other failure is a read problem and must surface
	// the real error rather than a fabricated flavor diagnosis.
	isUnknownVar := func(err error) bool {
		var myErr *mysql.MySQLError
		return errors.As(err, &myErr) && myErr.Number == 1193
	}

	var val string
	err := db.QueryRowContext(ctx, "SELECT @@binlog_rows_query_log_events").Scan(&val)
	if err == nil {
		if isOn(val) {
			return CheckResult{Name: name, Status: StatusPass, Detail: "binlog_rows_query_log_events=ON"}
		}
		return CheckResult{
			Name:     name,
			Status:   StatusWarn,
			Optional: true,
			Detail:   "binlog_rows_query_log_events=OFF",
			// Not retroactive (#1437): the last sentence is what stops a
			// search by statement over a window that can never match.
			Remediation: "Show the SQL statement behind each change. To turn it on:\n\n" +
				"  SET PERSIST binlog_rows_query_log_events = ON;\n\n" +
				statementCaptureNotRetroactive,
		}
	}
	if !isUnknownVar(err) {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			// Not optional: "could not tell" is not an improvement to offer.
			Detail: "could not read binlog_rows_query_log_events: " + err.Error(),
		}
	}

	// MariaDB names the same capability binlog_annotate_row_events
	// (default ON since 10.2.4). Stream capture requests ANNOTATE events when
	// it runs as mariadb, which it does when it detects a MariaDB server.
	err = db.QueryRowContext(ctx, "SELECT @@binlog_annotate_row_events").Scan(&val)
	if err == nil {
		if isOn(val) {
			return CheckResult{
				Name:   name,
				Status: StatusPass,
				Detail: "binlog_annotate_row_events=ON (MariaDB)",
			}
		}
		return CheckResult{
			Name:     name,
			Status:   StatusWarn,
			Optional: true,
			Detail:   "binlog_annotate_row_events=OFF",
			Remediation: "Show the SQL statement behind each change. To turn it on:\n\n" +
				"  SET GLOBAL binlog_annotate_row_events = ON;\n\n" +
				"To keep it after a restart, add binlog_annotate_row_events=ON under [mysqld] in my.cnf. " +
				statementCaptureNotRetroactive,
		}
	}
	if !isUnknownVar(err) {
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			// Not optional: "could not tell" is not an improvement to offer.
			Detail: "could not read binlog_annotate_row_events: " + err.Error(),
		}
	}

	return CheckResult{
		Name:   name,
		Status: StatusSkip,
		Detail: "neither binlog_rows_query_log_events nor binlog_annotate_row_events is available on this server",
	}
}

// checkRowMetadata reports whether the source embeds column names in every
// binlog TABLE_MAP event (#700): binlog_row_metadata=FULL (MySQL 8.0+,
// MariaDB 10.5+) lets bintrail cross-check the schema snapshot against
// per-event ground truth and fail loud on a stale snapshot — including the
// same-column-count drift (a rename, or a DROP+ADD in one ALTER) that the
// count guard cannot see and that would otherwise index values under the
// wrong column names. The setting is OPTIONAL, so this check never FAILs:
// FULL → PASS, MINIMAL → WARN marked Optional with an enable suggestion (validate, never
// set), variable absent → SKIP.
func checkRowMetadata(ctx context.Context, db *sql.DB, mariadb bool) CheckResult {
	const name = "Schema-drift detection (binlog_row_metadata)"
	var val string
	if err := db.QueryRowContext(ctx, "SELECT @@binlog_row_metadata").Scan(&val); err != nil {
		// Only MySQL error 1193 (unknown system variable) means the server
		// genuinely lacks the variable (MySQL 5.7, MariaDB <10.5). Any other
		// failure is a read problem — surface the real error instead of a
		// fabricated version diagnosis (unlike checkBinlogRetention, which
		// treats any error on the modern variable as absent and falls back).
		var myErr *mysql.MySQLError
		if errors.As(err, &myErr) && myErr.Number == 1193 {
			return CheckResult{
				Name:   name,
				Status: StatusSkip,
				Detail: "binlog_row_metadata is not available on this server (needs MySQL 8.0+ or MariaDB 10.5+)",
			}
		}
		return CheckResult{
			Name:   name,
			Status: StatusWarn,
			// Not optional: "could not tell" is not an improvement to offer.
			Detail: "could not read binlog_row_metadata: " + err.Error(),
		}
	}
	if strings.EqualFold(val, "FULL") {
		return CheckResult{Name: name, Status: StatusPass, Detail: "binlog_row_metadata=FULL"}
	}
	const why = "Notice if someone renames a column. Without it, the column can keep its old name\n" +
		"in saved changes, with no error. To turn it on:\n\n"
	// On MySQL, or with no version read, both ways stay named, as before #3764.
	fix := why +
		"  SET PERSIST binlog_row_metadata = 'FULL';\n\n" +
		"On MariaDB 10.5+, which has no SET PERSIST, run this and add it under [mysqld] in my.cnf:\n\n" +
		"  SET GLOBAL binlog_row_metadata = 'FULL';"
	if mariadb {
		fix = why + mariadbSetting("binlog_row_metadata", "'FULL'", "FULL")
	}
	return CheckResult{
		Name:        name,
		Status:      StatusWarn,
		Optional:    true,
		Detail:      "binlog_row_metadata=" + val,
		Remediation: fix,
	}
}

// statementCaptureNotRetroactive closes both statement-capture fixes: turning
// it on does not reach back, so a search by statement over earlier changes
// finds nothing (#1437).
const statementCaptureNotRetroactive = "Only changes made after this carry it."

func checkReplicationGrants(ctx context.Context, db *sql.DB) CheckResult {
	rows, err := db.QueryContext(ctx, "SHOW GRANTS")
	if err != nil {
		return CheckResult{
			Name:        ReplicationGrantsCheckName,
			Status:      StatusFail,
			Detail:      err.Error(),
			Remediation: queryErrorRemediation("SHOW GRANTS"),
		}
	}
	defer rows.Close()

	var grants []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return CheckResult{
				Name:        ReplicationGrantsCheckName,
				Status:      StatusFail,
				Detail:      err.Error(),
				Remediation: queryErrorRemediation("SHOW GRANTS"),
			}
		}
		grants = append(grants, g)
	}

	if err := rows.Err(); err != nil {
		return CheckResult{
			Name:        ReplicationGrantsCheckName,
			Status:      StatusFail,
			Detail:      err.Error(),
			Remediation: queryErrorRemediation("SHOW GRANTS"),
		}
	}

	slave, client := metadata.HasReplPrivileges(grants)
	if !client && metadata.CanListBinaryLogs(ctx, db) {
		client = true
	}
	if slave && client {
		return CheckResult{
			Name:   ReplicationGrantsCheckName,
			Status: StatusPass,
			Detail: "REPLICATION SLAVE, REPLICATION CLIENT",
		}
	}

	var missing []string
	if !slave {
		missing = append(missing, "REPLICATION SLAVE")
	}
	if !client {
		missing = append(missing, "REPLICATION CLIENT")
	}

	// Try to extract the user from the first grant line to make remediation concrete.
	user := "<bintrail-user>"
	if len(grants) > 0 {
		if u := extractGrantUser(grants[0]); u != "" {
			user = u
		}
	}

	return CheckResult{
		Name:     ReplicationGrantsCheckName,
		Status:   StatusFail,
		Detail:   "missing: " + strings.Join(missing, ", "),
		Kind:     KindMissingPrivilege,
		Subjects: missing,
		Remediation: fmt.Sprintf("Run on the source as a user that can grant privileges (root, or the master user on RDS and Aurora):\n\n"+
			"  GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO %s;\n"+
			"  FLUSH PRIVILEGES;\n\n"+
			"REPLICATION SLAVE lets bintrail stream binlog events.\n"+
			"REPLICATION CLIENT lets it run SHOW BINARY LOGS / SHOW MASTER STATUS for gap detection.\n"+
			"MariaDB 10.5+ accepts the same GRANT and shows REPLICATION CLIENT as BINLOG MONITOR.", user),
	}
}

// extractGrantUser pulls the "user@host" out of a SHOW GRANTS line like
// `GRANT USAGE ON *.* TO 'bintrail'@'%'` so we can render the GRANT remediation
// with the actual user instead of a placeholder. Returns empty when the format
// is unfamiliar — the caller falls back to a placeholder.
func extractGrantUser(grant string) string {
	upper := strings.ToUpper(grant)
	i := strings.Index(upper, " TO ")
	if i < 0 {
		return ""
	}
	rest := strings.TrimSpace(grant[i+4:])
	// Strip trailing clauses like " IDENTIFIED BY ..." (older MySQL).
	if j := strings.IndexAny(rest, " "); j > 0 {
		// Keep only the user@host token, unless it contains spaces inside quotes.
		// Safe heuristic: if the first char is a quote, take until matching close + @host.
		if rest[0] == '\'' || rest[0] == '`' {
			// Find the next quote after position 1, then the @, then take until end-of-token.
			closing := rest[0]
			k := strings.IndexByte(rest[1:], closing)
			if k > 0 {
				end := 1 + k + 1
				// Append @host segment if present.
				if end < len(rest) && rest[end] == '@' {
					rest2 := rest[end+1:]
					if len(rest2) > 0 && (rest2[0] == '\'' || rest2[0] == '`') {
						closing2 := rest2[0]
						m := strings.IndexByte(rest2[1:], closing2)
						if m > 0 {
							return rest[:end+1+m+2]
						}
					}
				}
				return rest[:end]
			}
		}
		return rest[:j]
	}
	return rest
}

// FKCascadeCheckName is the check that lists the source's foreign keys whose
// ON DELETE or ON UPDATE rule is CASCADE or SET NULL. It names what it looks
// at, not a rule: such keys are supported, they only change how a delete on
// the parent table is undone.
const FKCascadeCheckName = "Foreign keys that cascade"

// fkCascadeAdvice is the note under a cascade finding. It is command-line
// wording only: the web console leaves the check out (ForConsole), because
// its Restore already brings the child rows back when the parent table is
// picked, so a console user has nothing to act on. Nothing here suggests
// changing the foreign keys: they are the user's design, and supported.
const fkCascadeAdvice = "Capture works normally. Each foreign key above is listed as child table → parent\n" +
	"table. When a parent row is deleted or its key changes, the server also changes the\n" +
	"matching child rows, and MariaDB and MySQL before 9.6 do not write those child\n" +
	"changes to the binary log.\n" +
	"\n" +
	"To undo a delete or key change on a parent table, run `bintrail recover-cascade`:\n" +
	"it includes the child rows, and says so when some may be missing. A plain\n" +
	"`bintrail recover` does not include them."

// rootCause drops the wrapping prefixes of err, so a detail that already says
// what failed does not say it twice.
func rootCause(err error) error {
	for {
		inner := errors.Unwrap(err)
		if inner == nil {
			return err
		}
		err = inner
	}
}

func checkFKCascades(db *sql.DB, schemas []string) CheckResult {
	found, err := metadata.FindFKCascades(db, schemas)
	if err != nil {
		// A failed read is not a finding: say what failed, without the
		// cascade advice that would read as if cascades had been found.
		return CheckResult{
			Name:   FKCascadeCheckName,
			Status: StatusWarn,
			Detail: "could not read the foreign keys: " + rootCause(err).Error(),
		}
	}
	if len(found) == 0 {
		// Without a detail a pass line reads "✓ Foreign keys that cascade",
		// which says the opposite of what was found.
		return CheckResult{Name: FKCascadeCheckName, Status: StatusPass, Detail: "none found"}
	}
	subjects := make([]string, len(found))
	for i, c := range found {
		subjects[i] = c.String()
	}
	return CheckResult{
		Name:        FKCascadeCheckName,
		Status:      StatusWarn,
		Detail:      metadata.DescribeFKCascades(found, metadata.FKCascadeListLimit),
		Subjects:    subjects,
		Remediation: fkCascadeAdvice,
	}
}

// pkNameLimit caps how many table names a missing-primary-key finding prints
// before it falls back to counting. A schema converted from MyISAM can have
// hundreds, and a wall of names is read as noise where a count plus a query
// is read as a task.
const pkNameLimit = 10

// PrimaryKeyCheckName is the check that reports tables with no primary key.
// Its FAIL (only while the first snapshot is pending AND no table in scope is
// left to capture) refuses boot in both daemons, like any other FAIL: the
// stream would refuse a moment later anyway. Otherwise it is a WARN, and
// capture starts for the other tables (#3369).
const PrimaryKeyCheckName = "Every table has a PRIMARY KEY"

// checkPrimaryKeys reports tables the snapshot will not capture for lack of a
// primary key.
//
// It calls metadata.TablesWithoutPrimaryKey, which is the snapshot's OWN
// classifier, rather than asking information_schema a similar question. That
// is the whole design: a preflight that predicts the pipeline with a second
// implementation drifts from it, and both directions of drift were measured on
// live servers before this landed. A TABLE_CONSTRAINTS-shaped question warns
// about a UNIQUE NOT NULL table that MySQL marks COLUMN_KEY = 'PRI' and the
// product keys perfectly well, and a TABLE_TYPE = 'BASE TABLE' filter misses
// MariaDB's SYSTEM VERSIONED tables, which is the one shape where the data
// loss is total (#1272).
//
// A finding is a WARN: every snapshot, the first included since #3369, leaves
// the table out and captures the rest. It is a FAIL only while the index's
// first snapshot is still to be taken AND no table in scope is left to capture
// once the refused ones are out, counted over BOTH kinds (a MyISAM table and a
// key-less one are, together, a whole scope that neither check sees alone):
// that first snapshot then refuses, and a warning would let the web interface
// say "started" over a stream that never would. Unknown (no index to ask)
// stays a WARN, and so does this check's own query error: a transient
// information_schema error must not stop capture on a healthy source, the
// trade checkIndexCapacity already refused to make.
func checkPrimaryKeys(db *sql.DB, schemas []string, snapshot snapshotState) CheckResult {
	scope, err := metadata.SnapshotTables(db, schemas)
	refused := scope.Refused
	// Only the tables that need a KEY are this check's; one that is merely on
	// the wrong engine is checkInnoDB's. A table that is both is named here,
	// and its statement fixes both, exactly as the Overview card's does.
	var tables, statements []string
	for _, rt := range refused {
		if !rt.NoPrimaryKey {
			continue
		}
		tables = append(tables, rt.Schema+"."+rt.Table)
		statements = append(statements, primaryKeyStatement(rt))
	}
	switch {
	case errors.Is(err, metadata.ErrNoColumnsVisible):
		// Not a pass. Schema visibility has its own check and has already
		// spoken; this one simply has no evidence, and saying "every table
		// has a primary key" on no evidence is the failure it exists to break.
		return CheckResult{
			Name:   PrimaryKeyCheckName,
			Status: StatusSkip,
			Detail: "no tables are visible in the requested scope, so this was not checked",
		}
	case err != nil:
		return CheckResult{
			Name:   PrimaryKeyCheckName,
			Status: StatusWarn,
			Detail: "could not be checked: " + err.Error(),
			Remediation: "This check is advisory and does not block capture. The snapshot applies the\n" +
				"same rule itself and leaves out a table with no primary key when it runs,\n" +
				"so the gap is reported either way, later and less conveniently.\n\n" +
				"The account needs to read information_schema.COLUMNS and\n" +
				"information_schema.TABLES for the monitored schemas.",
		}
	case len(tables) == 0:
		return CheckResult{Name: PrimaryKeyCheckName, Status: StatusPass}
	}

	names := tables
	if len(names) > pkNameLimit {
		names = names[:pkNameLimit]
	}
	detail := fmt.Sprintf("%d table(s) without a primary key: %s", len(tables), strings.Join(names, ", "))
	if len(tables) > len(names) {
		detail += fmt.Sprintf(", and %d more", len(tables)-len(names))
	}
	scopeFlag := ""
	if len(schemas) > 0 {
		scopeFlag = " --schemas " + strings.Join(schemas, ",")
	}
	status, verdict := firstSnapshotVerdict(snapshot, scope.Capturable)
	return CheckResult{
		Name:       PrimaryKeyCheckName,
		Status:     status,
		Detail:     detail,
		Kind:       KindNoPrimaryKey,
		Subjects:   tables,
		Statements: statements,
		// States what HAPPENS, not what degrades. An earlier draft of this said
		// the tables were captured but could not be addressed by row, which is
		// wrong in the reassuring direction: the operator reads it as degraded
		// recovery over data they still hold, and they hold none.
		Remediation: "These tables are NOT captured. bintrail identifies a row by its primary key,\n" +
			"and a table without one is left out rather than captured without identity:\n" +
			"the schema snapshot records it as left out and its row events are skipped.\n\n" +
			"So this is not degraded recovery for those tables. There is no history for\n" +
			"them at all, and none of it can be recovered later by adding the key: only\n" +
			"changes made AFTER the key exists are captured.\n\n" +
			"Give each table a primary key. Any existing column that is UNIQUE and\n" +
			"NOT NULL will do:\n\n" +
			"  ALTER TABLE <schema>.<table> ADD PRIMARY KEY (<unique, NOT NULL column>);\n\n" +
			"When no column qualifies, add a surrogate key, which is what InnoDB is\n" +
			"already keeping internally and invisibly:\n\n" +
			"  ALTER TABLE <schema>.<table> ADD COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST;\n\n" +
			"Once a table has its key, a running capture reads the ALTER TABLE, takes a\n" +
			"new schema snapshot by itself and captures the table from its next change.\n" +
			"With nothing capturing, run `bintrail snapshot` again.\n\n" +
			"To list them all yourself, in the same scope this check used:\n\n" +
			"  bintrail doctor --source-dsn <dsn>" + scopeFlag + "\n\n" +
			verdict,
	}
}

// firstSnapshotVerdict grades a finding the snapshot leaves out (a table with
// no primary key, a table not on InnoDB) by where the index stands and by how
// many tables are left to capture (#3369), and says why in the remediation's
// last lines. capturable counts the base tables in scope that are refused for
// NEITHER reason.
func firstSnapshotVerdict(snapshot snapshotState, capturable int) (CheckStatus, string) {
	if capturable == 0 {
		switch snapshot {
		case snapshotPending:
			return StatusFail, "Capture cannot start: no table in scope can be captured. This index has no\n" +
				"schema snapshot yet, and the first one refuses when it would capture\n" +
				"nothing. Fix at least one table, or capture schemas that hold such a table."
		case snapshotTaken:
			return StatusWarn, "No table in scope can be captured. This index already has a schema\n" +
				"snapshot, so this does not stop a running capture, but nothing new is captured."
		}
		return StatusWarn, "No table in scope can be captured. This check is advisory: it does not block\n" +
			"anything. The first schema snapshot refuses, when it runs."
	}
	return StatusWarn, "This does not stop capture: the schema snapshot leaves these tables out and\n" +
		"every other table is captured."
}

// InnoDBCheckName is the check that reports tables not on InnoDB, the other
// kind the snapshot refuses beside a missing primary key.
const InnoDBCheckName = "Every table uses InnoDB"

// checkInnoDB reports tables the snapshot leaves out for not being on InnoDB,
// graded like checkPrimaryKeys (#3369): a FAIL only while the first snapshot
// is pending and no table in scope is left to capture, a WARN otherwise, and a
// WARN on its own query error. Same classifier as the snapshot, for the same
// reason.
func checkInnoDB(db *sql.DB, schemas []string, snapshot snapshotState) CheckResult {
	scope, err := metadata.SnapshotTables(db, schemas)
	refused := scope.Refused
	// Every table not on InnoDB, keyed or not, with the Overview card's own
	// statement for it (#1803): engine only when the key is already there,
	// engine and key in one statement when it is not.
	var tables, statements []string
	for _, rt := range refused {
		if !rt.NotInnoDB {
			continue
		}
		tables = append(tables, rt.Schema+"."+rt.Table)
		statements = append(statements, primaryKeyStatement(rt))
	}
	switch {
	case errors.Is(err, metadata.ErrNoColumnsVisible):
		return CheckResult{Name: InnoDBCheckName, Status: StatusSkip,
			Detail: "no tables are visible in the requested scope, so this was not checked"}
	case err != nil:
		return CheckResult{Name: InnoDBCheckName, Status: StatusWarn,
			Detail: "could not be checked: " + err.Error(),
			Remediation: "The account needs to read information_schema.COLUMNS and\n" +
				"information_schema.TABLES for the monitored schemas."}
	case len(tables) == 0:
		return CheckResult{Name: InnoDBCheckName, Status: StatusPass}
	}
	names := tables
	if len(names) > pkNameLimit {
		names = names[:pkNameLimit]
	}
	detail := fmt.Sprintf("%d table(s) not on InnoDB: %s", len(tables), strings.Join(names, ", "))
	if len(tables) > len(names) {
		detail += fmt.Sprintf(", and %d more", len(tables)-len(names))
	}
	status, verdict := firstSnapshotVerdict(snapshot, scope.Capturable)
	return CheckResult{
		Name:       InnoDBCheckName,
		Status:     status,
		Detail:     detail,
		Kind:       KindNotInnoDB,
		Subjects:   tables,
		Statements: statements,
		Remediation: "These tables are NOT captured: bintrail reads row changes from InnoDB tables\n" +
			"only. Convert each one (it rewrites the table, so pick a quiet moment):\n\n" +
			"  ALTER TABLE <schema>.<table> ENGINE=InnoDB;\n\n" +
			"Once a table is on InnoDB, a running capture reads the ALTER TABLE, takes a\n" +
			"new schema snapshot by itself and captures the table from its next change.\n\n" +
			verdict,
	}
}

// ExtensionTypeCheckName is the check that reports tables with a column of a
// type a server extension defines (#3467), the third kind the snapshot leaves
// out beside a missing primary key and a table not on InnoDB.
const ExtensionTypeCheckName = "No column of an extension type"

// checkExtensionTypes reports the tables the snapshot leaves out for a column
// of a type a server extension defines (VillageSQL's vsql_uuid.uuid and the
// like), naming each column and its type. Graded like checkPrimaryKeys: a
// FAIL only while the first snapshot is pending and no table in scope is left
// to capture, a WARN otherwise, a WARN on its own query error. The same
// classifier call as the snapshot, so the two cannot disagree.
func checkExtensionTypes(db *sql.DB, schemas []string, snapshot snapshotState) CheckResult {
	scope, err := metadata.SnapshotTables(db, schemas)
	var tables, described []string
	for _, rt := range scope.Refused {
		if len(rt.ExtensionColumns) == 0 {
			continue
		}
		tables = append(tables, rt.Schema+"."+rt.Table)
		described = append(described, rt.Schema+"."+rt.Table+" ("+metadata.DescribeExtensionColumns(rt.ExtensionColumns)+")")
	}
	switch {
	case errors.Is(err, metadata.ErrNoColumnsVisible):
		return CheckResult{Name: ExtensionTypeCheckName, Status: StatusSkip,
			Detail: "no tables are visible in the requested scope, so this was not checked"}
	case err != nil:
		return CheckResult{Name: ExtensionTypeCheckName, Status: StatusWarn,
			Detail: "could not be checked: " + err.Error(),
			Remediation: "The account needs to read information_schema.COLUMNS and\n" +
				"information_schema.TABLES for the monitored schemas."}
	case len(tables) == 0:
		return CheckResult{Name: ExtensionTypeCheckName, Status: StatusPass}
	}
	names := described
	if len(names) > pkNameLimit {
		names = names[:pkNameLimit]
	}
	detail := fmt.Sprintf("%d table(s) with a column of a type a server extension defines: %s", len(tables), strings.Join(names, "; "))
	if len(tables) > len(names) {
		detail += fmt.Sprintf("; and %d more", len(tables)-len(names))
	}
	status, verdict := firstSnapshotVerdict(snapshot, scope.Capturable)
	return CheckResult{
		Name:     ExtensionTypeCheckName,
		Status:   status,
		Detail:   detail,
		Subjects: tables,
		Remediation: "These tables are NOT captured and are not in the copy. Their columns above have\n" +
			"a type a server extension defines (for example VillageSQL's vsql_uuid.uuid).\n" +
			"The binary log carries such a value as bytes DBTrail cannot turn back into\n" +
			"the value, so DBTrail leaves the whole table out rather than keep wrong data.\n\n" +
			"There is no statement to run for it. A table stops being left out when it no\n" +
			"longer has such a column: a running capture reads that ALTER TABLE, takes a\n" +
			"new schema snapshot by itself and captures the table from its next change.\n\n" +
			verdict,
	}
}

// checkSchemaVisibility queries information_schema to ensure bintrail can see
// at least one table in the target schemas. A pass here means the snapshot
// step will succeed.
func checkSchemaVisibility(ctx context.Context, db *sql.DB, schemas []string) CheckResult {
	var query string
	var args []any
	if len(schemas) > 0 {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		query = fmt.Sprintf(`SELECT COUNT(*), COUNT(DISTINCT TABLE_SCHEMA)
			FROM information_schema.TABLES
			WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA IN (%s)`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	} else {
		query = `SELECT COUNT(*), COUNT(DISTINCT TABLE_SCHEMA)
			FROM information_schema.TABLES
			WHERE TABLE_TYPE = 'BASE TABLE'
			  AND TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')`
	}

	var tableCount, schemaCount int
	if err := db.QueryRowContext(ctx, query, args...).Scan(&tableCount, &schemaCount); err != nil {
		return CheckResult{
			Name:        "Schema visibility",
			Status:      StatusFail,
			Detail:      err.Error(),
			Remediation: queryErrorRemediation("information_schema.TABLES"),
		}
	}

	if tableCount == 0 {
		filter := "user schemas"
		if len(schemas) > 0 {
			filter = strings.Join(schemas, ", ")
		}
		// Zero tables has two very different causes: the schema genuinely
		// has no tables yet (fix: create one) vs. bintrail cannot see it at
		// all (fix: grants / schema-name typo). Telling the operator to
		// GRANT when the schema is simply empty sends them down the wrong
		// path (#402).
		n, probeErr := countVisibleSchemas(ctx, db, schemas)
		if probeErr == nil && n > 0 {
			return CheckResult{
				Name:   "Schema visibility",
				Status: StatusFail,
				Detail: "schema visible but contains no tables yet: " + filter,
				Remediation: "Bintrail snapshots table schemas when monitoring starts and cannot monitor\n" +
					"an empty schema. Create at least one table first:\n\n" +
					"  CREATE TABLE <schema>.<table> (id INT PRIMARY KEY, ...);\n\n" +
					"Then start monitoring again.",
			}
		}
		if probeErr != nil {
			// The probe that tells "empty" from "invisible" failed, so this
			// is NOT a verified grants problem: keep the visibility name (it
			// grades config_invalid, not db_permission, for usage telemetry)
			// and show the probe's error instead of swallowing it. The grants
			// advice stays, since that is still the likeliest cause.
			return CheckResult{
				Name:        "Schema visibility",
				Status:      StatusFail,
				Detail:      "no tables visible in " + filter + " (schema probe failed: " + probeErr.Error() + ")",
				Remediation: schemaGrantsRemediation(ctx, db, schemas),
			}
		}
		return CheckResult{
			Name:        SchemaAccessCheckName,
			Status:      StatusFail,
			Detail:      "no tables visible in " + filter,
			Remediation: schemaGrantsRemediation(ctx, db, schemas),
		}
	}
	out := CheckResult{
		Name:   "Schema visibility",
		Status: StatusPass,
		Detail: fmt.Sprintf("%d tables across %d schemas", tableCount, schemaCount),
	}
	if len(schemas) == 0 {
		return out
	}
	// Some of the list is there. The rest is named: nothing of it is recorded,
	// and every other surface shows the list as saved (#3780).
	unseen, err := schemasNotSeen(ctx, db, schemas)
	switch {
	case err != nil:
		out.Status = StatusWarn
		out.Detail += "; whether every schema of the list is visible could not be checked: " + err.Error()
		out.Remediation = queryErrorRemediation("information_schema.SCHEMATA")
	case len(unseen) > 0:
		out.Status = StatusWarn
		out.Detail += "; not visible, so not recorded: " + strings.Join(unseen, ", ")
		out.Remediation = "These schemas are on the list and the source shows none of that name to this\n" +
			"user. Names are compared with their case. A schema that is not there yet is\n" +
			"recorded from its first table on. For one that exists:\n\n" +
			schemaGrantsRemediation(ctx, db, unseen) +
			"\n\nThen stop and start the recording of this server."
	}
	return out
}

// schemasNotSeen are the names of schemas the source lists no schema of for
// this user, compared byte for byte, as capture compares them.
func schemasNotSeen(ctx context.Context, db *sql.DB, schemas []string) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		seen[n] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []string
	for _, n := range schemas {
		if !seen[n] {
			seen[n] = true // a name given twice is said once
			out = append(out, n)
		}
	}
	return out, nil
}

// countVisibleSchemas reports how many of the requested schemas exist and are
// visible to the doctor's connection (all non-system schemas when the filter
// is empty). It distinguishes "schema is empty" from "schema is invisible"
// in checkSchemaVisibility.
func countVisibleSchemas(ctx context.Context, db *sql.DB, schemas []string) (int, error) {
	var query string
	var args []any
	if len(schemas) > 0 {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(schemas)), ",")
		query = fmt.Sprintf(`SELECT COUNT(*) FROM information_schema.SCHEMATA
			WHERE SCHEMA_NAME IN (%s)`, placeholders)
		for _, s := range schemas {
			args = append(args, s)
		}
	} else {
		query = `SELECT COUNT(*) FROM information_schema.SCHEMATA
			WHERE SCHEMA_NAME NOT IN ('information_schema','performance_schema','mysql','sys')`
	}
	var n int
	err := db.QueryRowContext(ctx, query, args...).Scan(&n)
	return n, err
}

func checkIndexConnection(ctx context.Context, dsn, dbName string) CheckResult {
	db, err := config.Connect(dsn)
	if err != nil {
		// Error 1049 means only the DATABASE is absent — init creates it,
		// so verify the SERVER is reachable instead of failing (#384).
		if isUnknownDatabaseErr(err) {
			serverDB, serverErr := connectWithoutDB(dsn)
			if serverErr == nil {
				defer serverDB.Close()
				var version string
				vErr := serverDB.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version)
				if vErr == nil {
					return CheckResult{
						Name:   IndexConnectionCheckName,
						Status: StatusPass,
						Detail: fmt.Sprintf("MySQL %s, database=%s (does not exist yet; the console creates it when capture starts, and `bintrail init` or `bintrail up` on the command line)", version, dbName),
					}
				}
				serverErr = vErr
			}
			// The database is absent AND the server-level probe failed too.
			// Surface BOTH errors: 1049 alone would mislead — its remediation
			// says the database will be created — when the real, newer problem is
			// e.g. max_user_connections, a timeout, or the server going away
			// between the two connects. A diagnostic must not swallow the
			// diagnostic.
			err = fmt.Errorf("%w (server-level probe also failed: %v)", err, serverErr)
		}
		return CheckResult{
			Name:   IndexConnectionCheckName,
			Status: StatusFail,
			Detail: err.Error(),
			Remediation: "Check that the index server answers from the machine DBTrail runs on. " +
				"The index database does not need to exist yet: the console creates it when capture starts, " +
				"and on the command line `bintrail init` or `bintrail up` does. Either way the user needs CREATE DATABASE.",
		}
	}
	defer db.Close()
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return CheckResult{
			Name:        IndexConnectionCheckName,
			Status:      StatusFail,
			Detail:      err.Error(),
			Remediation: queryErrorRemediation("VERSION()"),
		}
	}
	return CheckResult{
		Name:   IndexConnectionCheckName,
		Status: StatusPass,
		Detail: fmt.Sprintf("MySQL %s, database=%s", version, dbName),
	}
}

// checkIndexWriteAccess verifies the user can CREATE TABLE in the target index
// database. Opens its own connection; delegates to checkIndexWriteAccessOn for
// the actual probing so the IO and the logic can be tested independently.
func checkIndexWriteAccess(ctx context.Context, dsn, dbName string) CheckResult {
	db, err := config.Connect(dsn)
	if err != nil {
		// Error 1049: the database is absent. Probe at the server level —
		// checkIndexWriteAccessOn's SCHEMATA lookup then exercises the
		// CREATE DATABASE privilege path this check exists to verify (#384).
		if isUnknownDatabaseErr(err) {
			serverDB, serverErr := connectWithoutDB(dsn)
			if serverErr == nil {
				defer serverDB.Close()
				return checkIndexWriteAccessOn(ctx, serverDB, dbName)
			}
			// Surface both errors — see checkIndexConnection for why 1049
			// alone would mislead here.
			err = fmt.Errorf("%w (server-level probe also failed: %v)", err, serverErr)
		}
		return CheckResult{
			Name:   IndexWriteAccessCheckName,
			Status: StatusFail,
			Detail: err.Error(),
			Remediation: "Could not connect to the index server. Check its host, port and user, " +
				"and that the user may connect. The index database does not need to exist yet: " +
				"the console creates it when capture starts, and on the command line `bintrail init` " +
				"or `bintrail up` does. Either way the user needs CREATE DATABASE.",
		}
	}
	defer db.Close()
	return checkIndexWriteAccessOn(ctx, db, dbName)
}

// checkIndexWriteAccessOn runs the actual SCHEMATA/CREATE/DROP probe sequence
// against an already-open *sql.DB.
func checkIndexWriteAccessOn(ctx context.Context, db *sql.DB, dbName string) CheckResult {
	// First ensure the database exists. If it doesn't, we need CREATE DATABASE privilege.
	createdByProbe := false
	var dbExists string
	dbErr := db.QueryRowContext(ctx,
		"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
		dbName).Scan(&dbExists)
	if errors.Is(dbErr, sql.ErrNoRows) {
		// Attempt CREATE DATABASE to see if we have the privilege.
		_, createErr := db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", dbName))
		if createErr != nil {
			return CheckResult{
				Name:   IndexWriteAccessCheckName,
				Status: StatusFail,
				Detail: fmt.Sprintf("database %q does not exist and user cannot CREATE DATABASE: %v", dbName, createErr),
				Remediation: fmt.Sprintf("Either create the database manually as a privileged user:\n\n"+
					"  CREATE DATABASE `%s` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;\n\n"+
					"Or grant CREATE on it to the bintrail user:\n\n"+
					"  GRANT ALL PRIVILEGES ON `%s`.* TO <bintrail-user>;", dbName, dbName),
			}
		}
		createdByProbe = true
		// A diagnostic must not leave server state behind: best-effort drop
		// of the probe-created database on exit (#384). A drop failure is
		// logged, not surfaced — it can only happen when the user also
		// lacks DROP, which the table probe below already reports as FAIL —
		// and init re-creates the database for real (CREATE DATABASE IF NOT
		// EXISTS), so a leftover costs nothing.
		defer func() {
			if _, dropErr := db.ExecContext(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", dbName)); dropErr != nil {
				slog.Warn("doctor: could not drop probe-created database", "database", dbName, "error", dropErr)
			}
		}()
	} else if dbErr != nil {
		return CheckResult{
			Name:        IndexWriteAccessCheckName,
			Status:      StatusFail,
			Detail:      dbErr.Error(),
			Remediation: queryErrorRemediation("information_schema.SCHEMATA"),
		}
	}

	// Test CREATE TABLE / DROP TABLE in the target database.
	probeTable := fmt.Sprintf("`%s`.`_bintrail_doctor_probe`", dbName)
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+probeTable+" (id INT)"); err != nil {
		return CheckResult{
			Name:   IndexWriteAccessCheckName,
			Status: StatusFail,
			Detail: "cannot CREATE TABLE: " + err.Error(),
			Remediation: fmt.Sprintf("Grant table-creation privileges on the index database:\n\n"+
				"  GRANT ALL PRIVILEGES ON `%s`.* TO <bintrail-user>;\n"+
				"  FLUSH PRIVILEGES;", dbName),
		}
	}
	if _, err := db.ExecContext(ctx, "DROP TABLE "+probeTable); err != nil {
		// FAIL, not WARN: bintrail's rotate/partition-management code needs DROP
		// (drop p_future, drop old partitions). A user with CREATE but no DROP
		// passes here and then fails at runtime during `rotate` — worse than
		// failing now.
		return CheckResult{
			Name:   IndexWriteAccessCheckName,
			Status: StatusFail,
			Detail: "user has CREATE but not DROP TABLE: " + err.Error(),
			Remediation: fmt.Sprintf("Grant DROP — bintrail rotates partitions and needs it at runtime:\n\n"+
				"  GRANT ALL PRIVILEGES ON `%s`.* TO <bintrail-user>;\n"+
				"  FLUSH PRIVILEGES;\n\n"+
				"Also clean up the probe table left behind:\n\n"+
				"  DROP TABLE %s;", dbName, probeTable),
		}
	}
	// Deliberately no "(probe database dropped)" claim here: the deferred
	// drop runs AFTER this return value is built, so the Detail cannot
	// honestly assert the drop happened.
	detail := "CREATE/DROP TABLE OK"
	if createdByProbe {
		detail = fmt.Sprintf("database %q does not exist yet — CREATE DATABASE privilege verified; CREATE/DROP TABLE OK", dbName)
	}
	return CheckResult{
		Name:   IndexWriteAccessCheckName,
		Status: StatusPass,
		Detail: detail,
	}
}

// checkSourceIndexColocation warns when the index resolves to the same
// host:port as the source being captured (#978). bintrail's index is
// self-contained by design — recovery never needs the original binlog files —
// but that guarantee only holds if the index's disk can outlive the source's.
// Co-locating them puts both on the same failure domain: if that disk dies,
// the index dies with the source it exists to protect. Pure DSN parsing, no
// live query needed — advisory only (never FAIL, and a garbage DSN degrades
// to SKIP rather than panicking): a single-host demo or dev box is a
// legitimate, deliberate choice bintrail can only flag, not block.
func checkSourceIndexColocation(sourceDSN, indexDSN string) CheckResult {
	const name = "Index co-located with source"
	srcCfg, err := mysql.ParseDSN(sourceDSN)
	if err != nil {
		return CheckResult{Name: name, Status: StatusSkip, Detail: "could not parse --source-dsn: " + err.Error()}
	}
	idxCfg, err := mysql.ParseDSN(indexDSN)
	if err != nil {
		return CheckResult{Name: name, Status: StatusSkip, Detail: "could not parse --index-dsn: " + err.Error()}
	}
	if !strings.EqualFold(srcCfg.Addr, idxCfg.Addr) {
		return CheckResult{
			Name:   name,
			Status: StatusPass,
			Detail: fmt.Sprintf("source %s, index %s — separate hosts", srcCfg.Addr, idxCfg.Addr),
		}
	}
	return CheckResult{
		Name:   name,
		Status: StatusWarn,
		Detail: fmt.Sprintf("source and index both resolve to %s — they share a disk, so if it dies the index dies along with the source it was meant to protect, defeating the recovery safety net", srcCfg.Addr),
		Remediation: "Run the index database on a separate MySQL instance from the source: " +
			"docs/deployment.md#separate-server-recommended.",
	}
}

// ─── Report tabulation and output ────────────────────────────────────────────

func (r *Report) add(c CheckResult) {
	r.Checks = append(r.Checks, c)
	switch c.Status {
	case StatusPass:
		r.Passed++
	case StatusFail:
		r.Failed++
	case StatusWarn:
		if c.Optional {
			r.Optional++
		} else {
			r.Warnings++
		}
	case StatusSkip:
		r.Skipped++
	default:
		// Unknown status — log so a regression in a caller is visible instead of
		// silently miscounting. We still append to Checks so the JSON output is
		// complete and operators can see the malformed entry.
		slog.Warn("doctor: check produced unknown status", "name", c.Name, "status", c.Status)
	}
}

// Write renders the report to w. format is "text" (default) or "json".
func (r *Report) Write(w io.Writer, format string) error {
	if format == "json" {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(r)
	}

	for _, c := range r.Checks {
		var mark string
		switch c.Status {
		case StatusPass:
			mark = "✓"
		case StatusFail:
			mark = "✗"
		case StatusWarn:
			mark = "!"
		case StatusSkip:
			mark = "-"
		default:
			mark = "?"
		}
		name := c.Name
		if c.Status == StatusWarn && c.Optional {
			mark, name = "~", name+" [optional]"
		}
		if c.Detail != "" {
			fmt.Fprintf(w, "%s %s (%s)\n", mark, name, c.Detail)
		} else {
			fmt.Fprintf(w, "%s %s\n", mark, name)
		}
		if c.Remediation != "" {
			for _, line := range strings.Split(c.Remediation, "\n") {
				fmt.Fprintf(w, "    %s\n", line)
			}
		}
	}
	fmt.Fprintln(w)
	// The optional count is appended only when there is one, so a report
	// without optional items prints the summary line it always printed.
	summary := fmt.Sprintf("Passed: %d  Failed: %d  Warnings: %d  Skipped: %d",
		r.Passed, r.Failed, r.Warnings, r.Skipped)
	if r.Optional > 0 {
		summary += fmt.Sprintf("  Optional: %d", r.Optional)
	}
	fmt.Fprintln(w, summary)
	ready := r.ReadyFooter
	if ready == "" {
		ready = "Ready to stream. Run `bintrail up --source-dsn ... --index-dsn ...` to start."
	}
	fix := r.FixFooter
	if fix == "" {
		fix = "Fix the failures above, then re-run `bintrail doctor` to verify."
	}
	if r.Failed == 0 {
		fmt.Fprintln(w, "\n"+ready)
	} else {
		fmt.Fprintln(w, "\n"+fix)
	}
	return nil
}

// Err returns a non-nil error when any required check failed, so the CLI exits
// non-zero for CI/scripting use cases. Warnings and optional improvements do
// not cause failure.
func (r *Report) Err() error {
	return r.ErrExcluding()
}

// Names of the checks whose failure means something other than "a setting on
// the server is wrong". PreflightError.TelemetryClass keys on them, so they
// are constants shared with the producers (pgstreamrun's doctor included)
// rather than literals that could drift apart.
const (
	SourceConnectionCheckName   = "Source MySQL connection"
	IndexConnectionCheckName    = "Index MySQL connection"
	PGSourceConnectionCheckName = "Source PostgreSQL connection"
	ReplicationGrantsCheckName  = "REPLICATION SLAVE + CLIENT grants"
	IndexWriteAccessCheckName   = "Index write access"
	// SchemaAccessCheckName is the schema-visibility probe's grants branch:
	// no tables visible at all, whose remediation is GRANT SELECT. The
	// empty-schema branch keeps the "Schema visibility" name — it is not a
	// permission problem, and telling the operator to GRANT there sends
	// them down the wrong path (#402) — and so do the probe's query-error
	// branches, which grade config_invalid; an unreachable source is caught
	// by the connection check ahead of them. An extension check that reused
	// one of these names would be classified as if it were the built-in.
	SchemaAccessCheckName = "Schema access"
	// ExtensionPanicCheckName is the FAIL cliapp records when a registered
	// extension check panics: a bug, not a setting, so it classifies as
	// internal.
	ExtensionPanicCheckName = "extension doctor checks"
)

// PreflightError is the typed form of "N preflight check(s) failed", so a
// consumer can recognise a preflight refusal with errors.As instead of by its
// text. It carries the failing checks' NAMES only (the fixed check names such
// as "binlog_format=ROW"; extensions registered through cliapp add their own)
// — never a Detail, which quotes server variables, grants and hostnames. The
// message bytes are the ones the untyped error used to print.
type PreflightError struct {
	// Checks lists the failing checks' names in report order, after the
	// caller's exclusions (Err: all of them; ErrExcluding: minus the named
	// advisory checks). The count in the message is derived from it, so the
	// two cannot disagree.
	Checks []string
}

func (e *PreflightError) Error() string {
	return fmt.Sprintf("%d preflight check(s) failed", len(e.Checks))
}

// TelemetryClass implements telemetry.Classed, deriving the class from WHICH
// checks failed rather than reporting every refusal as one bucket:
// db_connection when the source or the index could not be reached,
// db_permission for grants, index write access or schema access, internal
// when a registered extension check panicked, and config_invalid for
// everything else — binlog_format, row image, log_bin, a malformed index DSN,
// an extension's own check, and on standalone `doctor` (which excludes
// nothing) the disk-capacity check: a setting the operator has to change.
// Keyed on the check NAME, so a check whose probe query itself failed grades
// as that check (config_invalid), not as the query's cause; an unreachable
// source is caught by the connection check ahead of it. Precedence when
// several fail together: connection, then internal,
// then permission, then configuration — a connection failure is the root of
// whatever failed after it (the index checks run in that order, so a
// connect failure fails both the connection and the write-access check).
// One imprecision is deliberate: the connection checks record a wrong
// password as a connection failure (the cause is stringified into Detail),
// so db_connection here reads as "could not connect as configured".
func (e *PreflightError) TelemetryClass() string {
	best, bestRank := "config_invalid", 0
	for _, name := range e.Checks {
		class, rank := checkClass(name)
		if rank > bestRank {
			best, bestRank = class, rank
		}
	}
	return best
}

// checkClass maps a failing check's name to its telemetry class and the
// class's precedence (higher wins when several checks fail together).
func checkClass(name string) (string, int) {
	switch name {
	case SourceConnectionCheckName, IndexConnectionCheckName, PGSourceConnectionCheckName:
		return "db_connection", 3
	case ExtensionPanicCheckName:
		return "internal", 2
	case ReplicationGrantsCheckName, IndexWriteAccessCheckName, SchemaAccessCheckName, FullReadLockGrantsCheckName:
		return "db_permission", 1
	}
	return "config_invalid", 0
}

// BootRefusal is the error a daemon exits with when the preflight refuses
// boot; `up` and `bintrail-console watch` share it. The %w is load-bearing:
// it keeps the *PreflightError reachable, so the refusal keeps its
// usage-telemetry class (config_invalid, db_connection, ...) instead of
// collapsing to unknown.
func BootRefusal(fatal error) error {
	return fmt.Errorf("preflight failed (use --skip-doctor to bypass at your own risk): %w", fatal)
}

// ErrExcluding is Err but ignoring failures of the named advisory checks.
// `up`'s preflight uses it for the capacity projection: refusing to boot the
// stream over a disk forecast would manufacture the very forensic gap the
// check warns about — an unattended host reboot would crash-loop instead of
// capturing while there is still room. The standalone `doctor` command keeps
// full FAIL semantics (CI smoke tests SHOULD go red on a capacity overrun).
func (r *Report) ErrExcluding(advisory ...string) error {
	var failing []string
	for _, c := range r.Checks {
		if c.Status != StatusFail || slices.Contains(advisory, c.Name) {
			continue
		}
		failing = append(failing, c.Name)
	}
	if len(failing) == 0 {
		return nil
	}
	return &PreflightError{Checks: failing}
}
