package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
)

const (
	levelRequired    = "required"
	levelRecommended = "recommended"

	probeTimeout = 5 * time.Second

	// The binary logs should outlive a DBTrail restart or a long first copy.
	minBinlogExpireSeconds = 172800

	// notFullShown is how many tables the REPLICA IDENTITY check names.
	notFullShown = 5
)

// check is one setting capture needs. The plugin only reads it: Fix says
// what to change, and nothing here changes it.
type check struct {
	Name  string `json:"name"`
	Have  string `json:"have"`
	Want  string `json:"want"`
	Level string `json:"level"`
	OK    bool   `json:"ok"`
	Fix   string `json:"fix,omitempty"`
	// NA: the setting does not exist on this server's version, so there is
	// nothing to change (OK, so ready() is not held back by it).
	NA bool `json:"na,omitempty"`
	// Unchecked: the check was not judged, because the database it lives in
	// is not known (pgDatabaseUnknown). Not OK, so ready() is held back, and
	// with no Fix.
	Unchecked bool `json:"unchecked,omitempty"`
}

// notAvailableHave is what a check says of a setting its server's version
// does not have.
const notAvailableHave = "not available on this version"

// notAvailable turns c into a setting the server's version does not have.
func notAvailable(c check) check {
	c.Have, c.OK, c.NA, c.Fix = notAvailableHave, true, true, ""
	return c
}

// ready says whether every required check passed.
func ready(checks []check) bool {
	for _, c := range checks {
		if c.Level == levelRequired && !c.OK {
			return false
		}
	}
	return true
}

// onlyUnchecked says whether every required check that is not OK is one that
// was not judged: nothing judged failed, but the checks are not all done.
func onlyUnchecked(checks []check) bool {
	some := false
	for _, c := range checks {
		if c.Level == levelRequired && !c.OK {
			if !c.Unchecked {
				return false
			}
			some = true
		}
	}
	return some
}

const notReported = "(not reported)"

func have(vars map[string]string, name string) (string, bool) {
	v, ok := vars[name]
	if !ok {
		return notReported, false
	}
	return v, true
}

// setting is a check that the value of a server setting is want (case does
// not matter, MySQL and PostgreSQL both report these in either case).
func setting(vars map[string]string, name, want, level string) check {
	v, ok := have(vars, name)
	return check{
		Name:  name,
		Have:  v,
		Want:  want,
		Level: level,
		OK:    ok && strings.EqualFold(strings.TrimSpace(v), want),
		Fix:   fmt.Sprintf("%s = %s", name, want),
	}
}

// evalMySQL judges the variables of a MySQL server. XtraDB Cluster needs
// GTIDs: without them a capture restart on another node loses its place.
func evalMySQL(vars map[string]string, provider string) []check {
	gtidLevel := levelRecommended
	if provider == "percona-xtradb-cluster" {
		gtidLevel = levelRequired
	}
	checks := []check{
		setting(vars, "log_bin", "ON", levelRequired),
		setting(vars, "binlog_format", "ROW", levelRequired),
		setting(vars, "binlog_row_image", "FULL", levelRequired),
		setting(vars, "gtid_mode", "ON", gtidLevel),
		setting(vars, "enforce_gtid_consistency", "ON", gtidLevel),
	}
	// MariaDB has no gtid_mode or enforce_gtid_consistency: its GTIDs are
	// always on. Said so, rather than advising a setting it does not have.
	// Only when the server does not report them: a MySQL that does not is
	// still "(not reported)".
	if provider == "mariadb" || strings.Contains(strings.ToLower(vars["version"]), "mariadb") {
		for i := 3; i <= 4; i++ {
			if _, ok := vars[checks[i].Name]; !ok {
				checks[i] = notAvailable(checks[i])
			}
		}
	}
	// SHOW VARIABLES says ON; SELECT @@log_bin says 1.
	if v, ok := vars["log_bin"]; ok && strings.TrimSpace(v) == "1" {
		checks[0].OK = true
	}

	expire := check{
		Name:  "binlog_expire_logs_seconds",
		Want:  fmt.Sprintf("0 (never) or %d or more", minBinlogExpireSeconds),
		Level: levelRecommended,
		Fix:   fmt.Sprintf("binlog_expire_logs_seconds = %d", minBinlogExpireSeconds),
	}
	v, ok := have(vars, "binlog_expire_logs_seconds")
	expire.Have = v
	if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); ok && err == nil {
		expire.OK = n == 0 || n >= minBinlogExpireSeconds
	}
	return append(checks, expire)
}

// atLeastOne is a check that an integer setting is 1 or more.
func atLeastOne(vars map[string]string, name, level string) check {
	v, ok := have(vars, name)
	n, err := strconv.Atoi(strings.TrimSpace(v))
	return check{
		Name:  name,
		Have:  v,
		Want:  "1 or more",
		Level: level,
		OK:    ok && err == nil && n >= 1,
		Fix:   fmt.Sprintf("%s = 10", name),
	}
}

// pgIdent quotes a PostgreSQL identifier.
func pgIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// pgProbe is what probePostgres reads.
type pgProbe struct {
	vars map[string]string
	// pubExists says whether the publication exists, and pubTables how many
	// tables it has.
	pubExists bool
	pubTables int
	// notFull are the tables in it whose REPLICA IDENTITY is not FULL.
	notFull []string
}

// evalPostgres judges the settings of a PostgreSQL server, the publication
// capture reads, and the tables in it whose REPLICA IDENTITY is not FULL
// (without it an UPDATE or DELETE carries no full before image).
func evalPostgres(p pgProbe, publication string) []check {
	return append(pgServerChecks(p.vars), pgDatabaseChecks(p, publication)...)
}

// pgDatabaseUnknown is evalPostgres when the database DBTrail records is not
// known: the settings of the whole server are judged, and the publication and
// the REPLICA IDENTITY of its tables, which live in one database, are not.
// Judged in another database they would say the publication is missing, and
// advise creating it there.
func pgDatabaseUnknown(p pgProbe, publication string) []check {
	unchecked := func(name, want string) check {
		return check{Name: name, Have: "not checked", Want: want, Level: levelRequired, Unchecked: true}
	}
	return append(pgServerChecks(p.vars),
		unchecked("publication "+publication, "exists, with the tables to record"),
		unchecked("REPLICA IDENTITY FULL", "every table in "+publication))
}

// pgServerChecks judges the settings of the whole PostgreSQL server, the
// same in every database.
func pgServerChecks(vars map[string]string) []check {
	checks := []check{
		setting(vars, "wal_level", "logical", levelRequired),
		atLeastOne(vars, "max_replication_slots", levelRequired),
		atLeastOne(vars, "max_wal_senders", levelRequired),
	}

	// -1 lets a slot keep WAL without limit: a stopped capture can fill the
	// database's disk. PostgreSQL before 13 has no such setting.
	keep := check{
		Name:  "max_slot_wal_keep_size",
		Want:  "a limit, not -1",
		Level: levelRecommended,
		Fix:   "max_slot_wal_keep_size = 10GB",
	}
	v, ok := have(vars, "max_slot_wal_keep_size")
	keep.Have = v
	if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); ok && err == nil {
		keep.OK = n >= 0
	}
	if ver, err := strconv.Atoi(strings.TrimSpace(vars["server_version_num"])); !ok && err == nil && ver < 130000 {
		keep = notAvailable(keep)
	}
	return append(checks, keep)
}

// pgDatabaseChecks judges the publication and the REPLICA IDENTITY of its
// tables, in the database the probe read.
func pgDatabaseChecks(p pgProbe, publication string) []check {
	var checks []check
	pub := check{
		Name:  "publication " + publication,
		Want:  "exists, with the tables to record",
		Level: levelRequired,
	}
	switch {
	case !p.pubExists:
		pub.Have = "missing"
		pub.Fix = fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE <the tables to record>;", pgIdent(publication))
	case p.pubTables == 0:
		// A publication with no tables records nothing.
		pub.Have = "exists, with no tables"
		pub.Fix = fmt.Sprintf("ALTER PUBLICATION %s ADD TABLE <the tables to record>;", pgIdent(publication))
	default:
		pub.Have = fmt.Sprintf("exists, %d table(s)", p.pubTables)
		pub.OK = true
	}
	checks = append(checks, pub)
	if !p.pubExists || p.pubTables == 0 {
		return checks
	}

	notFull := p.notFull
	ri := check{
		Name:  "REPLICA IDENTITY FULL",
		Want:  "every table in " + publication,
		Level: levelRequired,
		OK:    len(notFull) == 0,
		Have:  "every table",
	}
	if len(notFull) > 0 {
		shown := notFull
		if len(shown) > notFullShown {
			shown = shown[:notFullShown]
		}
		ri.Have = "not on " + strings.Join(shown, ", ")
		if more := len(notFull) - len(shown); more > 0 {
			ri.Have += fmt.Sprintf(" and %d more", more)
		}
		ri.Fix = fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL;", notFull[0])
	}
	return append(checks, ri)
}

// mysqlVariables are the variables evalMySQL reads.
var mysqlVariables = []string{
	"log_bin", "binlog_format", "binlog_row_image", "gtid_mode",
	"enforce_gtid_consistency", "binlog_expire_logs_seconds", "version",
}

// pgSettings are the settings evalPostgres reads.
var pgSettings = []string{"wal_level", "max_replication_slots", "max_wal_senders", "max_slot_wal_keep_size", "server_version_num"}

// tlsSeq names each TLS config registered with the MySQL driver.
var tlsSeq atomic.Uint64

// The checks send the database's password, so they never connect in plain
// text. Verified (the default) checks the server against the CA the
// database publishes; with no CA there is nothing to verify against and
// they do not connect. Encrypt (databaseTLS: encrypt) requires TLS and does
// not verify the server.

// errNoCA is a database that publishes no CA while the checks verify.
var errNoCA = errors.New("the database publishes no CA certificate to verify its server, so its settings were not read; " +
	"set databaseTLS: encrypt in the plugin's values to read them over TLS without verifying the server")

// errBadCA is a CA the database publishes that does not parse. Turning off
// verification is no answer to it: the CA itself is broken.
var errBadCA = errors.New("the CA certificate this database publishes does not parse, so its settings were not read")

// caPool parses the CA a database publishes.
func caPool(pem string) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(pem)) {
		return nil, errBadCA
	}
	return pool, nil
}

// mysqlDSN builds the driver config for conn. Verified, it registers a TLS
// config with the driver and returns its name, to deregister after use (the
// driver keeps them in a global map). Encrypted, it uses the driver's
// skip-verify: TLS, never plain. The mysql_clear_password plugin is off
// either way, but over TLS the driver still sends the password itself to a
// caching_sha2_password full authentication: unverified, a server in the
// middle can take it. That is the price of encrypt, said in the README.
func mysqlDSN(conn *connection, encrypt bool) (dsn, tlsName string, err error) {
	cfg := mysql.NewConfig()
	cfg.User = conn.Username
	cfg.Passwd = conn.Password
	cfg.Net = "tcp"
	port := conn.Port
	if port == "" {
		port = "3306"
	}
	cfg.Addr = net.JoinHostPort(conn.Host, port)
	cfg.Timeout = probeTimeout
	cfg.ReadTimeout = probeTimeout
	cfg.AllowCleartextPasswords = false
	// The checks never load a local file: the server may not ask for one.
	cfg.AllowAllFiles = false
	if encrypt {
		cfg.TLSConfig = "skip-verify"
		return cfg.FormatDSN(), "", nil
	}
	if conn.CA == "" {
		return "", "", errNoCA
	}
	pool, err := caPool(conn.CA)
	if err != nil {
		return "", "", err
	}
	tlsName = fmt.Sprintf("openeverest-%d", tlsSeq.Add(1))
	if err := mysql.RegisterTLSConfig(tlsName, &tls.Config{RootCAs: pool, ServerName: conn.Host, MinVersion: tls.VersionTLS12}); err != nil {
		return "", "", err
	}
	cfg.TLSConfig = tlsName
	return cfg.FormatDSN(), tlsName, nil
}

// probeMySQL reads the variables capture needs. Read only.
func probeMySQL(ctx context.Context, conn *connection, encrypt bool) (map[string]string, error) {
	dsn, tlsName, err := mysqlDSN(conn, encrypt)
	if err != nil {
		return nil, err
	}
	if tlsName != "" {
		defer mysql.DeregisterTLSConfig(tlsName)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	query := "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('" + strings.Join(mysqlVariables, "','") + "')"
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	vars := map[string]string{}
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, err
		}
		vars[strings.ToLower(name)] = value
	}
	return vars, rows.Err()
}

// listDatabases reads the names of the databases the instance has, for Turn
// on DBTrail to offer (databaseOffer): on MySQL and MariaDB every schema but
// the system ones, on PostgreSQL every database the published account may
// connect to, templates left out. It connects as the checks do. Read only.
func listDatabases(ctx context.Context, conn *connection, encrypt bool, family string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var names []string
	if family == familyPostgres {
		cfg, err := pgConfig(conn, encrypt)
		if err != nil {
			return nil, err
		}
		pg, err := pgConnect(ctx, cfg)
		if err != nil {
			return nil, err
		}
		defer func() {
			cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
			defer ccancel()
			_ = pg.Close(cctx)
		}()
		tx, err := pgBegin(ctx, pg)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // read only
		rows, err := tx.Query(ctx, `
SELECT d.datname::pg_catalog.text, d.datistemplate, d.datallowconn, pg_catalog.has_database_privilege(d.oid, 'CONNECT')
FROM pg_catalog.pg_database d ORDER BY 1`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var all []pgCatalogDatabase
		for rows.Next() {
			var d pgCatalogDatabase
			if err := rows.Scan(&d.name, &d.template, &d.allowConn, &d.connect); err != nil {
				return nil, err
			}
			all = append(all, d)
		}
		return pgListable(all), rows.Err()
	}
	dsn, tlsName, err := mysqlDSN(conn, encrypt)
	if err != nil {
		return nil, err
	}
	if tlsName != "" {
		defer mysql.DeregisterTLSConfig(tlsName)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	rows, err := db.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return mysqlUserSchemas(names), rows.Err()
}

// pgCatalogDatabase is one row of pg_database as listDatabases reads it.
type pgCatalogDatabase struct {
	name                         string
	template, allowConn, connect bool
}

// pgListable are the databases a PostgreSQL account may record: not a
// template, open to connections, and with CONNECT for the account.
func pgListable(all []pgCatalogDatabase) []string {
	var names []string
	for _, d := range all {
		if !d.template && d.allowConn && d.connect {
			names = append(names, d.name)
		}
	}
	return names
}

// mysqlUserSchemas are the schemas of a MySQL or MariaDB server but the
// system ones, whatever their case.
func mysqlUserSchemas(all []string) []string {
	var names []string
	for _, name := range all {
		if !slices.Contains(mysqlSystemSchemas, strings.ToLower(name)) {
			names = append(names, name)
		}
	}
	return names
}

// pgURL builds the connection URL for conn, on database: verify-full, or
// require when encrypted, and never clear-text password authentication.
func pgURL(conn *connection, database string, encrypt bool) string {
	port := conn.Port
	if port == "" {
		port = "5432"
	}
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(conn.Username, conn.Password),
		Host:   net.JoinHostPort(conn.Host, port),
		Path:   "/" + database,
	}
	q := url.Values{}
	if encrypt {
		// The server is not verified: whoever answers may be someone else,
		// so neither the password nor its md5 hash (replayable) is sent.
		// Channel binding ties SCRAM to this TLS session, so a server in the
		// middle cannot relay the exchange and keep the session. It needs
		// SCRAM-SHA-256-PLUS end to end: no pgBouncer in between.
		q.Set("sslmode", "require")
		q.Set("require_auth", "!password,!md5")
		q.Set("channel_binding", "require")
	} else {
		q.Set("sslmode", "verify-full")
		q.Set("require_auth", "!password")
	}
	q.Set("connect_timeout", strconv.Itoa(int(probeTimeout/time.Second)))
	q.Set("application_name", "openeverest-dbtrail-plugin")
	u.RawQuery = q.Encode()
	return u.String()
}

// publishedDatabase is the database name OpenEverest publishes for the
// instance, "" when it publishes none or only spaces.
func publishedDatabase(conn *connection) string {
	if strings.TrimSpace(conn.Database) == "" {
		return ""
	}
	return conn.Database
}

// pgDatabase is the database the PostgreSQL checks run in: the one the
// instance publishes, else postgres. Publications live in one database.
func pgDatabase(conn *connection) string {
	if d := publishedDatabase(conn); d != "" {
		return d
	}
	return "postgres"
}

// pgConfig is the connection config of the checks: TLS on every attempt
// (no plain-text fallback), verified against the database's CA unless
// encrypt.
func pgConfig(conn *connection, encrypt bool) (*pgx.ConnConfig, error) {
	if !encrypt && conn.CA == "" {
		return nil, errNoCA
	}
	cfg, err := pgx.ParseConfig(pgURL(conn, pgDatabase(conn), encrypt))
	if err != nil {
		return nil, err
	}
	if !encrypt {
		pool, err := caPool(conn.CA)
		if err != nil {
			return nil, err
		}
		cfg.TLSConfig = &tls.Config{RootCAs: pool, ServerName: conn.Host, MinVersion: tls.VersionTLS12}
	}
	// require and verify-full leave pgx no fallback to plain text.
	if cfg.TLSConfig == nil {
		return nil, errors.New("no TLS configured for the checks")
	}
	return cfg, nil
}

// pgSearchPath is the search_path of every session the plugin opens: the
// system catalog, and temporary objects last. Nothing a user of the database
// creates in a schema of its own can then stand in for a function, operator
// or table the plugin's queries name, in a session that may be a
// superuser's.
const pgSearchPath = "pg_catalog, pg_temp"

// pgConnect connects. Every PostgreSQL session of the plugin opens through
// here, and every query of the plugin runs inside pgBegin's transaction.
func pgConnect(ctx context.Context, cfg *pgx.ConnConfig) (*pgx.Conn, error) {
	return pgx.ConnectConfig(ctx, cfg)
}

// pgBegin begins a transaction whose first statement pins search_path for
// that transaction only. Not for the session: behind a pgBouncer in
// transaction mode the session is a pool's, and a session setting would
// stay on a server connection that the database's own clients use next. Not
// as a startup parameter either, which a pgBouncer refuses unless it is told
// to ignore it.
func pgBegin(ctx context.Context, pg *pgx.Conn) (pgx.Tx, error) {
	tx, err := pg.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_catalog.set_config('search_path', $1::pg_catalog.text, true)", pgSearchPath); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return nil, err
	}
	return tx, nil
}

// probePostgres reads the settings, whether the publication exists and how
// many tables it has, and the tables in it without REPLICA IDENTITY FULL.
// Read only.
func probePostgres(ctx context.Context, conn *connection, publication string, encrypt bool) (pgProbe, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var p pgProbe
	cfg, err := pgConfig(conn, encrypt)
	if err != nil {
		return p, err
	}
	pg, err := pgConnect(ctx, cfg)
	if err != nil {
		return p, err
	}
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
		defer ccancel()
		_ = pg.Close(cctx)
	}()

	tx, err := pgBegin(ctx, pg)
	if err != nil {
		return p, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // read only

	p.vars = map[string]string{}
	rows, err := tx.Query(ctx, "SELECT name, setting FROM pg_catalog.pg_settings WHERE name = ANY($1::pg_catalog.text[])", pgSettings)
	if err != nil {
		return p, err
	}
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			rows.Close()
			return p, err
		}
		p.vars[name] = value
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return p, err
	}

	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1::pg_catalog.text)", publication).Scan(&p.pubExists); err != nil {
		return p, err
	}
	if !p.pubExists {
		return p, nil
	}
	if err := tx.QueryRow(ctx, "SELECT pg_catalog.count(*) FROM pg_catalog.pg_publication_tables WHERE pubname = $1::pg_catalog.text", publication).Scan(&p.pubTables); err != nil {
		return p, err
	}

	rows, err = tx.Query(ctx, `
SELECT pg_catalog.format('%I.%I', pt.schemaname, pt.tablename)
FROM pg_catalog.pg_publication_tables pt
JOIN pg_catalog.pg_namespace n ON n.nspname = pt.schemaname
JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
WHERE pt.pubname = $1::pg_catalog.text AND c.relreplident <> 'f'
ORDER BY 1`, publication)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return p, err
		}
		p.notFull = append(p.notFull, name)
	}
	return p, rows.Err()
}

// publicationName is what a DBTrail publication may be called here: the
// name the DBTrail docs use, or one like it. Checked at start, since it is
// put into the fix text.
var publicationName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
