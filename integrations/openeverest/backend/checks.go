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

// evalPostgres judges the settings of a PostgreSQL server, the publication
// capture reads, and the tables in it whose REPLICA IDENTITY is not FULL
// (without it an UPDATE or DELETE carries no full before image).
func evalPostgres(vars map[string]string, publication string, pubExists bool, notFull []string) []check {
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
	checks = append(checks, keep)

	pub := check{
		Name:  "publication " + publication,
		Want:  "exists",
		Level: levelRequired,
		OK:    pubExists,
		Fix:   fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE <the tables to record>;", pgIdent(publication)),
	}
	if pubExists {
		pub.Have = "exists"
		pub.Fix = ""
	} else {
		pub.Have = "missing"
	}
	checks = append(checks, pub)
	if !pubExists {
		return checks
	}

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
	"enforce_gtid_consistency", "binlog_expire_logs_seconds",
}

// pgSettings are the settings evalPostgres reads.
var pgSettings = []string{"wal_level", "max_replication_slots", "max_wal_senders", "max_slot_wal_keep_size"}

// tlsSeq names each TLS config registered with the MySQL driver.
var tlsSeq atomic.Uint64

// mysqlDSN builds the driver config for conn. With a CA it verifies the
// server, under a TLS config registered with the driver whose name it
// returns (to deregister after use: the driver keeps them in a global map).
// Without one it asks for TLS and falls back to none, as a client with no
// CA file does.
func mysqlDSN(conn *connection) (dsn, tlsName string, err error) {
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
	cfg.TLSConfig = "preferred"
	if conn.CA != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(conn.CA)) {
			return "", "", errors.New("the instance's CA certificate does not parse")
		}
		tlsName = fmt.Sprintf("openeverest-%d", tlsSeq.Add(1))
		if err := mysql.RegisterTLSConfig(tlsName, &tls.Config{RootCAs: pool, ServerName: conn.Host, MinVersion: tls.VersionTLS12}); err != nil {
			return "", "", err
		}
		cfg.TLSConfig = tlsName
	}
	return cfg.FormatDSN(), tlsName, nil
}

// probeMySQL reads the variables capture needs. Read only.
func probeMySQL(ctx context.Context, conn *connection) (map[string]string, error) {
	dsn, tlsName, err := mysqlDSN(conn)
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

// pgURL builds the connection URL for conn, on database.
func pgURL(conn *connection, database string) string {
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
	q.Set("sslmode", "prefer")
	q.Set("connect_timeout", strconv.Itoa(int(probeTimeout/time.Second)))
	q.Set("application_name", "openeverest-dbtrail-plugin")
	u.RawQuery = q.Encode()
	return u.String()
}

// pgDatabase is the database the PostgreSQL checks run in: the one the
// instance publishes, else postgres. Publications live in one database.
func pgDatabase(conn *connection) string {
	if conn.Database != "" {
		return conn.Database
	}
	return "postgres"
}

// probePostgres reads the settings, whether the publication exists, and the
// tables in it without REPLICA IDENTITY FULL. Read only.
func probePostgres(ctx context.Context, conn *connection, publication string) (map[string]string, bool, []string, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	cfg, err := pgx.ParseConfig(pgURL(conn, pgDatabase(conn)))
	if err != nil {
		return nil, false, nil, err
	}
	if conn.CA != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(conn.CA)) {
			return nil, false, nil, errors.New("the instance's CA certificate does not parse")
		}
		cfg.TLSConfig = &tls.Config{RootCAs: pool, ServerName: conn.Host, MinVersion: tls.VersionTLS12}
		cfg.Fallbacks = nil
	}
	pg, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, false, nil, err
	}
	defer pg.Close(context.Background())

	vars := map[string]string{}
	rows, err := pg.Query(ctx, "SELECT name, setting FROM pg_settings WHERE name = ANY($1)", pgSettings)
	if err != nil {
		return nil, false, nil, err
	}
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			rows.Close()
			return nil, false, nil, err
		}
		vars[name] = value
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, nil, err
	}

	var pubExists bool
	if err := pg.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)", publication).Scan(&pubExists); err != nil {
		return nil, false, nil, err
	}
	if !pubExists {
		return vars, false, nil, nil
	}

	var notFull []string
	rows, err = pg.Query(ctx, `
SELECT format('%I.%I', pt.schemaname, pt.tablename)
FROM pg_publication_tables pt
JOIN pg_namespace n ON n.nspname = pt.schemaname
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
WHERE pt.pubname = $1 AND c.relreplident <> 'f'
ORDER BY 1`, publication)
	if err != nil {
		return nil, false, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, false, nil, err
		}
		notFull = append(notFull, name)
	}
	return vars, true, notFull, rows.Err()
}

// publicationName is what a DBTrail publication may be called here: the
// name the DBTrail docs use, or one like it. Checked at start, since it is
// put into the fix text.
var publicationName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
