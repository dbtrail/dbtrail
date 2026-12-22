package main

// The database side of the own-login button (ownlogin.go): what the account
// OpenEverest publishes can see and do, the account the plugin creates for
// DBTrail, and the check of that account from a session of its own.
//
// CREATE USER, ALTER USER and CREATE ROLE take no parameters, so their SQL is
// written here. Every value put into it comes from a closed alphabet: the
// account name ([a-z0-9_]), the password (passwordAlphabet), the owner mark
// (DNS names the plugin validated) and, quoted as identifiers, the names of
// databases, schemas and tables. sqlLiteral refuses a quote, a backslash or a
// control character before anything runs.

import (
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
)

// ownLoginDBTimeout bounds the work in the database of one click.
const ownLoginDBTimeout = 10 * time.Second

// The password's alphabet: the one of the web interface's generator, with no
// quote, backslash, @, colon or slash, so it is the same text in SQL, a DSN
// and a URL. Letters that read alike (l, I, O) and the digits 0 and 1 are out.
const (
	pwLower = "abcdefghijkmnopqrstuvwxyz"
	pwUpper = "ABCDEFGHJKLMNPQRSTUVWXYZ"
	pwDigit = "23456789"
	pwSym   = "-_."
	// passwordAlphabet is every character a generated password has.
	passwordAlphabet = pwLower + pwUpper + pwDigit + pwSym
	// passwordLength is 28: one of each class, and 24 more.
	passwordLength = 28
)

// newPassword makes the new account's password. A var for tests.
var newPassword = generatePassword

func generatePassword() (string, error) {
	pick := func(set string) (byte, error) {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(set))))
		if err != nil {
			return 0, err
		}
		return set[n.Int64()], nil
	}
	b := make([]byte, 0, passwordLength)
	for _, set := range []string{pwLower, pwUpper, pwDigit, pwSym} {
		c, err := pick(set)
		if err != nil {
			return "", err
		}
		b = append(b, c)
	}
	for len(b) < passwordLength {
		c, err := pick(passwordAlphabet)
		if err != nil {
			return "", err
		}
		b = append(b, c)
	}
	// Shuffled, so the classes are not always in the first four places.
	for i := len(b) - 1; i > 0; i-- {
		j, err := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
		if err != nil {
			return "", err
		}
		b[i], b[j.Int64()] = b[j.Int64()], b[i]
	}
	return string(b), nil
}

// sqlLiteral quotes s as an SQL string, for MySQL and PostgreSQL alike. It
// refuses what could end the string or be read as an escape: the callers only
// ever pass values of a closed alphabet, so a refusal is a bug, not input.
func sqlLiteral(s string) (string, error) {
	for _, r := range s {
		if r == '\'' || r == '\\' || r < ' ' || r == 0x7f {
			return "", errors.New("a value for the SQL has a quote, a backslash or a control character")
		}
	}
	return "'" + s + "'", nil
}

// accountName is what an own account may be called: the prefix and the
// characters ownAccountName makes.
var accountName = regexp.MustCompile(`^dbtrail_[a-z0-9_]+$`)

// The longest user name of each engine: 32 characters in MySQL, 63 bytes in
// PostgreSQL.
const (
	mysqlUserMax = 32
	pgRoleMax    = 63
)

// ownAccountName is the account the plugin creates for DBTrail on an
// instance: dbtrail_ and the instance's name, every character other than a
// lower-case letter or a digit turned into _, cut to the engine's limit. An
// instance name is a DNS name, so it never makes an empty one. Two instances
// are two database servers, so a name cut to the same text names accounts on
// different servers; the owner mark tells a cut name apart anyway.
func ownAccountName(instance, family string) string {
	limit := mysqlUserMax
	if family == familyPostgres {
		limit = pgRoleMax
	}
	var b strings.Builder
	b.WriteString("dbtrail_")
	for _, c := range strings.ToLower(instance) {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteRune(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()[:min(b.Len(), limit)]
}

// ownerKey is the key of the MySQL attribute that marks an account as the
// plugin's, and pgOwnerPrefix the start of the PostgreSQL comment that does.
const (
	ownerKey      = "dbtrail_openeverest"
	pgOwnerPrefix = "dbtrail-openeverest "
)

// ownerMark is what ownerOf may hold: the instance's names are DNS names
// (parseInstanceRef), so the mark goes into SQL text as it is.
var ownerMark = regexp.MustCompile(`^[a-z0-9.-]+/[a-z0-9-]+/[a-z0-9.-]+$`)

// ownerOf is the mark's value for an instance: its cluster, namespace and
// name, which together name it in OpenEverest.
func ownerOf(ref instanceRef) string {
	return ref.k8sCluster + "/" + ref.namespace + "/" + ref.name
}

// mysqlOwnerAttribute is the ATTRIBUTE of a new MySQL account.
func mysqlOwnerAttribute(ref instanceRef) string {
	b, _ := json.Marshal(map[string]string{ownerKey: ownerOf(ref)})
	return string(b)
}

// mysqlOwner reads the mark out of an account's ATTRIBUTE, "" without one.
// MySQL keeps the JSON in its own spelling, so it is parsed, not compared.
func mysqlOwner(attribute sql.NullString) string {
	if !attribute.Valid {
		return ""
	}
	var m map[string]any
	if json.Unmarshal([]byte(attribute.String), &m) != nil {
		return ""
	}
	v, _ := m[ownerKey].(string)
	return v
}

// pgOwner reads the mark out of a role's comment, "" without one.
func pgOwner(comment *string) string {
	if comment == nil {
		return ""
	}
	v, ok := strings.CutPrefix(strings.TrimSpace(*comment), pgOwnerPrefix)
	if !ok {
		return ""
	}
	return v
}

// mysqlIdent quotes a MySQL identifier.
func mysqlIdent(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

// pgTable is a published table.
type pgTable struct{ schema, table string }

func (t pgTable) quoted() string { return pgIdent(t.schema) + "." + pgIdent(t.table) }

// ownFacts is what the account OpenEverest publishes reads of the database
// for a plan. Nothing in it is a password.
type ownFacts struct {
	// engine is mysql, mariadb or postgres, version the server's.
	engine, version string
	// marks: the server keeps an owner mark on an account (MySQL 8.0.21 and
	// later, any PostgreSQL). Without it the plugin creates nothing.
	marks bool
	// admin is the account the facts were read as; missing what it lacks to
	// create the account and grant what DBTrail needs.
	admin   string
	missing []string

	// The account of the plan: whether it exists, and its owner mark ("" for
	// none). otherHosts, on MySQL, are hosts an account of that name exists
	// for besides '%'. mayAlter, on PostgreSQL: the admin may change it.
	exists     bool
	owner      string
	otherHosts []string
	mayAlter   bool

	// MySQL: the databases there are (the system ones left out), and the
	// tables and views of each recorded one, -1 for one that does not exist.
	databases []string
	tables    map[string]int

	// PostgreSQL: the database, whether the publication exists, its tables,
	// and whether every role may connect to the database without a GRANT
	// (PUBLIC has CONNECT). grantConnect: the admin may grant CONNECT.
	database     string
	pubExists    bool
	published    []pgTable
	publicCanUse bool
	grantConnect bool
}

// adminSession is a session of the account OpenEverest publishes, held for
// a whole click: the lock it takes lasts as long as the session.
type adminSession interface {
	inspect(ctx context.Context, account string, schemas []string, publication string) (ownFacts, error)
	// lock takes the lock of account's change in the database, false when
	// another session holds it.
	lock(ctx context.Context, account string) (bool, error)
	// exec runs the statements in order, inside one transaction where the
	// engine has transactional DDL (PostgreSQL).
	exec(ctx context.Context, stmts []string) error
	close()
}

// lockName is the name of the lock of account's change: one per account, so
// two plugin pods never write the same account at once.
func lockName(account string) string { return "dbtrail_own_login:" + account }

// openAdmin opens a session as the account OpenEverest publishes, with the
// TLS the checks use. Replaced in tests.
func openAdmin(ctx context.Context, conn *connection, encrypt bool, family string) (adminSession, error) {
	if family == familyPostgres {
		cfg, err := pgConfig(conn, encrypt)
		if err != nil {
			return nil, err
		}
		pg, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return &pgAdmin{pg: pg}, nil
	}
	db, tlsName, err := openMySQL(conn, encrypt)
	if err != nil {
		return nil, err
	}
	c, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		if tlsName != "" {
			mysql.DeregisterTLSConfig(tlsName)
		}
		return nil, err
	}
	return &mysqlAdmin{db: db, c: c, tlsName: tlsName}, nil
}

// openMySQL opens a pool of one connection for conn.
func openMySQL(conn *connection, encrypt bool) (*sql.DB, string, error) {
	dsn, tlsName, err := mysqlDSN(conn, encrypt)
	if err != nil {
		return nil, "", err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		if tlsName != "" {
			mysql.DeregisterTLSConfig(tlsName)
		}
		return nil, "", err
	}
	db.SetMaxOpenConns(1)
	return db, tlsName, nil
}

type mysqlAdmin struct {
	db      *sql.DB
	c       *sql.Conn
	tlsName string
}

func (m *mysqlAdmin) close() {
	_ = m.c.Close()
	_ = m.db.Close()
	if m.tlsName != "" {
		mysql.DeregisterTLSConfig(m.tlsName)
	}
}

// mysqlGlobalGrants are the privileges DBTrail's account gets ON *.*, in the
// order of the web interface's GRANT lines (grantBlocks in
// internal/console/assets/app.js); mysqlSchemaGrants the ones it gets on each
// recorded database. MariaDB has no BACKUP_ADMIN.
var (
	mysqlGlobalGrants   = []string{"REPLICATION SLAVE", "REPLICATION CLIENT", "RELOAD", "BACKUP_ADMIN", "PROCESS"}
	mariadbGlobalGrants = []string{"REPLICATION SLAVE", "REPLICATION CLIENT", "RELOAD", "PROCESS"}
	mysqlSchemaGrants   = []string{"SELECT", "SHOW VIEW"}
)

// mysqlSystemSchemas are left out of the databases a plan suggests.
var mysqlSystemSchemas = []string{"mysql", "sys", "information_schema", "performance_schema"}

// mysqlVersionAtLeast compares the start of a MySQL VERSION() with want.
func mysqlVersionAtLeast(version string, want ...int) bool {
	head, _, _ := strings.Cut(version, "-")
	parts := strings.Split(head, ".")
	for i, w := range want {
		if i >= len(parts) {
			return false
		}
		n, err := strconv.Atoi(parts[i])
		if err != nil {
			return false
		}
		if n != w {
			return n > w
		}
	}
	return true
}

// mysqlGrantee is CURRENT_USER() (user@host) as information_schema writes a
// grantee: 'user'@'host'.
func mysqlGrantee(current string) string {
	i := strings.LastIndex(current, "@")
	if i < 0 {
		return "'" + current + "'@'%'"
	}
	return "'" + current[:i] + "'@'" + current[i+1:] + "'"
}

func (m *mysqlAdmin) inspect(ctx context.Context, account string, schemas []string, _ string) (ownFacts, error) {
	var f ownFacts
	if err := m.c.QueryRowContext(ctx, "SELECT VERSION(), CURRENT_USER()").Scan(&f.version, &f.admin); err != nil {
		return f, err
	}
	f.engine = familyMySQL
	// The databases there are, for the plan that has none to name.
	rows, err := m.c.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")
	if err != nil {
		return f, err
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return f, err
		}
		if !slices.Contains(mysqlSystemSchemas, strings.ToLower(s)) {
			f.databases = append(f.databases, s)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return f, err
	}
	if strings.Contains(strings.ToLower(f.version), "mariadb") {
		f.engine = "mariadb"
		return f, nil
	}
	if f.marks = mysqlVersionAtLeast(f.version, 8, 0, 21); !f.marks {
		return f, nil
	}
	grantee := mysqlGrantee(f.admin)
	global := map[string]bool{} // privilege -> grantable
	rows, err = m.c.QueryContext(ctx, "SELECT PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.USER_PRIVILEGES WHERE GRANTEE = ?", grantee)
	if err != nil {
		return f, err
	}
	for rows.Next() {
		var p, g string
		if err := rows.Scan(&p, &g); err != nil {
			rows.Close()
			return f, err
		}
		global[strings.ToUpper(p)] = strings.EqualFold(g, "YES")
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return f, err
	}
	onSchema := map[string]map[string]bool{} // schema -> privilege -> grantable
	rows, err = m.c.QueryContext(ctx, "SELECT TABLE_SCHEMA, PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.SCHEMA_PRIVILEGES WHERE GRANTEE = ?", grantee)
	if err != nil {
		return f, err
	}
	for rows.Next() {
		var s, p, g string
		if err := rows.Scan(&s, &p, &g); err != nil {
			rows.Close()
			return f, err
		}
		if onSchema[s] == nil {
			onSchema[s] = map[string]bool{}
		}
		onSchema[s][strings.ToUpper(p)] = strings.EqualFold(g, "YES")
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return f, err
	}
	if _, ok := global["CREATE USER"]; !ok {
		f.missing = append(f.missing, "CREATE USER")
	}
	// To grant a privilege, an account needs it and GRANT OPTION.
	for _, p := range mysqlGlobalGrants {
		if !global[p] {
			f.missing = append(f.missing, p+" ON *.* WITH GRANT OPTION")
		}
	}
	for _, s := range schemas {
		for _, p := range mysqlSchemaGrants {
			if !global[p] && !onSchema[s][p] {
				f.missing = append(f.missing, p+" ON "+mysqlIdent(s)+".* WITH GRANT OPTION")
			}
		}
	}

	rows, err = m.c.QueryContext(ctx, "SELECT HOST, ATTRIBUTE FROM information_schema.USER_ATTRIBUTES WHERE USER = ? ORDER BY HOST", account)
	if err != nil {
		return f, err
	}
	for rows.Next() {
		var host string
		var attr sql.NullString
		if err := rows.Scan(&host, &attr); err != nil {
			rows.Close()
			return f, err
		}
		if host == "%" {
			f.exists, f.owner = true, mysqlOwner(attr)
		} else {
			f.otherHosts = append(f.otherHosts, host)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return f, err
	}

	f.tables = map[string]int{}
	for _, s := range schemas {
		if !slices.Contains(f.databases, s) {
			f.tables[s] = -1
			continue
		}
		var n int
		if err := m.c.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", s).Scan(&n); err != nil {
			return f, err
		}
		f.tables[s] = n
	}
	return f, nil
}

func (m *mysqlAdmin) lock(ctx context.Context, account string) (bool, error) {
	var got sql.NullInt64
	if err := m.c.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", lockName(account)).Scan(&got); err != nil {
		return false, err
	}
	return got.Valid && got.Int64 == 1, nil
}

func (m *mysqlAdmin) exec(ctx context.Context, stmts []string) error {
	for _, q := range stmts {
		if _, err := m.c.ExecContext(ctx, strings.TrimSuffix(q, ";")); err != nil {
			return err
		}
	}
	return nil
}

type pgAdmin struct{ pg *pgx.Conn }

func (p *pgAdmin) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = p.pg.Close(ctx)
}

func (p *pgAdmin) inspect(ctx context.Context, account string, _ []string, publication string) (ownFacts, error) {
	f := ownFacts{engine: familyPostgres, marks: true}
	var num int
	var super, createRole, replication bool
	if err := p.pg.QueryRow(ctx, `SELECT current_user, current_setting('server_version'), current_setting('server_version_num')::int,
       r.rolsuper, r.rolcreaterole, r.rolreplication, current_database()
FROM pg_roles r WHERE r.rolname = current_user`).Scan(&f.admin, &f.version, &num, &super, &createRole, &replication, &f.database); err != nil {
		return f, err
	}
	switch {
	case super:
	case num < 160000:
		// Before 16, CREATEROLE cannot make a role with REPLICATION.
		f.missing = append(f.missing, "SUPERUSER (before PostgreSQL 16, only a superuser creates a role with REPLICATION)")
	default:
		if !createRole {
			f.missing = append(f.missing, "CREATEROLE")
		}
		if !replication {
			f.missing = append(f.missing, "REPLICATION (needed to give it)")
		}
	}

	if err := p.pg.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)", publication).Scan(&f.pubExists); err != nil {
		return f, err
	}
	if f.pubExists {
		rows, err := p.pg.Query(ctx, `SELECT schemaname, tablename,
       has_table_privilege(format('%I.%I', schemaname, tablename), 'SELECT WITH GRANT OPTION')
FROM pg_publication_tables WHERE pubname = $1 ORDER BY 1, 2`, publication)
		if err != nil {
			return f, err
		}
		var noGrant []string
		for rows.Next() {
			var t pgTable
			var ok bool
			if err := rows.Scan(&t.schema, &t.table, &ok); err != nil {
				rows.Close()
				return f, err
			}
			f.published = append(f.published, t)
			if !ok {
				noGrant = append(noGrant, t.quoted())
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return f, err
		}
		if len(noGrant) > 0 {
			f.missing = append(f.missing, fmt.Sprintf("SELECT WITH GRANT OPTION on %d published table(s), such as %s", len(noGrant), noGrant[0]))
		}
		for _, s := range pgSchemas(f.published) {
			var ok bool
			if err := p.pg.QueryRow(ctx, "SELECT has_schema_privilege($1::text, 'USAGE WITH GRANT OPTION')", s).Scan(&ok); err != nil {
				return f, err
			}
			if !ok {
				f.missing = append(f.missing, "USAGE WITH GRANT OPTION on schema "+pgIdent(s))
			}
		}
	}
	if err := p.pg.QueryRow(ctx, `SELECT has_database_privilege(current_database(), 'CONNECT WITH GRANT OPTION'),
       d.datacl IS NULL OR EXISTS (SELECT 1 FROM aclexplode(d.datacl) a WHERE a.grantee = 0 AND a.privilege_type = 'CONNECT')
FROM pg_database d WHERE d.datname = current_database()`).Scan(&f.grantConnect, &f.publicCanUse); err != nil {
		return f, err
	}
	if !f.grantConnect && !f.publicCanUse {
		f.missing = append(f.missing, "CONNECT WITH GRANT OPTION on database "+pgIdent(f.database))
	}

	var comment *string
	err := p.pg.QueryRow(ctx, `SELECT shobj_description(oid, 'pg_authid'), pg_has_role(current_user, oid, 'MEMBER WITH ADMIN OPTION')
FROM pg_roles WHERE rolname = $1`, account).Scan(&comment, &f.mayAlter)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return f, err
	default:
		f.exists, f.owner = true, pgOwner(comment)
		f.mayAlter = f.mayAlter || super
	}
	return f, nil
}

// pgSchemas are the schemas of tables, in order, once each.
func pgSchemas(tables []pgTable) []string {
	var out []string
	for _, t := range tables {
		if !slices.Contains(out, t.schema) {
			out = append(out, t.schema)
		}
	}
	return out
}

func (p *pgAdmin) lock(ctx context.Context, account string) (bool, error) {
	var got bool
	if err := p.pg.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtext($1::text))", lockName(account)).Scan(&got); err != nil {
		return false, err
	}
	return got, nil
}

func (p *pgAdmin) exec(ctx context.Context, stmts []string) error {
	tx, err := p.pg.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, q := range stmts {
		if _, err := tx.Exec(ctx, strings.TrimSuffix(q, ";")); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// scramVerifier is what PostgreSQL stores for a SCRAM-SHA-256 password
// (RFC 5802 and 7677, as libpq's PQencryptPasswordConn writes it): the
// password itself never reaches the server, so no statement log can hold
// it. The password is ASCII, which SASLprep leaves as it is.
func scramVerifier(password string) (string, error) {
	const iterations = 4096
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return "", err
	}
	mac := func(key []byte, msg string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(msg))
		return h.Sum(nil)
	}
	stored := sha256.Sum256(mac(salted, "Client Key"))
	server := mac(salted, "Server Key")
	b64 := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", iterations, b64(salt), b64(stored[:]), b64(server)), nil
}

// verifyOwnLogin logs in with the new account, with the TLS the checks use,
// and asks the server what that session may do. DBTrail's own checks do not
// ask all of it: on MySQL not SELECT on each recorded database, SHOW VIEW or
// BACKUP_ADMIN; on PostgreSQL not REPLICATION, and SELECT only as a warning.
// Replaced in tests.
var verifyOwnLogin = verifyLogin

func verifyLogin(ctx context.Context, conn *connection, encrypt bool, p ownLoginPlan, f ownFacts) error {
	ctx, cancel := context.WithTimeout(ctx, ownLoginDBTimeout)
	defer cancel()
	if p.family == familyPostgres {
		return verifyPostgres(ctx, conn, encrypt, p, f)
	}
	return verifyMySQL(ctx, conn, encrypt, p, f)
}

// missingGrants is a verification that found grants the new session lacks.
type missingGrants []string

func (m missingGrants) Error() string { return strings.Join(m, "; ") }

func verifyMySQL(ctx context.Context, conn *connection, encrypt bool, p ownLoginPlan, f ownFacts) error {
	db, tlsName, err := openMySQL(conn, encrypt)
	if err != nil {
		return err
	}
	defer func() {
		db.Close()
		if tlsName != "" {
			mysql.DeregisterTLSConfig(tlsName)
		}
	}()
	var current string
	if err := db.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&current); err != nil {
		return err
	}
	var miss missingGrants
	if current != p.Account+"@%" {
		miss = append(miss, fmt.Sprintf("the server logged it in as %s, not %s@%%", current, p.Account))
	}
	have := map[string]bool{}
	rows, err := db.QueryContext(ctx, "SELECT PRIVILEGE_TYPE FROM information_schema.USER_PRIVILEGES WHERE GRANTEE = ?", mysqlGrantee(current))
	if err != nil {
		return err
	}
	for rows.Next() {
		var priv string
		if err := rows.Scan(&priv); err != nil {
			rows.Close()
			return err
		}
		have[strings.ToUpper(priv)] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, priv := range mysqlGlobalGrants {
		if !have[priv] {
			miss = append(miss, priv+" ON *.*")
		}
	}
	// What the privileges let it do, where trying is harmless.
	var mysqlErr *mysql.MySQLError
	if _, err := db.ExecContext(ctx, "SHOW BINARY LOGS"); err != nil && !(errors.As(err, &mysqlErr) && mysqlErr.Number == 1381) {
		// 1381: binary logging is off, which DBTrail's checks report.
		miss = append(miss, "SHOW BINARY LOGS (REPLICATION CLIENT): "+err.Error())
	}
	replicas := "SHOW REPLICAS"
	if !mysqlVersionAtLeast(f.version, 8, 0, 22) {
		replicas = "SHOW SLAVE HOSTS"
	}
	if _, err := db.ExecContext(ctx, replicas); err != nil {
		miss = append(miss, replicas+" (REPLICATION SLAVE): "+err.Error())
	}
	onSchema := map[string]map[string]bool{}
	rows, err = db.QueryContext(ctx, "SELECT TABLE_SCHEMA, PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES WHERE GRANTEE = ?", mysqlGrantee(current))
	if err != nil {
		return err
	}
	for rows.Next() {
		var s, priv string
		if err := rows.Scan(&s, &priv); err != nil {
			rows.Close()
			return err
		}
		if onSchema[s] == nil {
			onSchema[s] = map[string]bool{}
		}
		onSchema[s][strings.ToUpper(priv)] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, s := range p.Schemas {
		for _, priv := range mysqlSchemaGrants {
			if !onSchema[s][priv] {
				miss = append(miss, priv+" ON "+mysqlIdent(s)+".*")
			}
		}
		// A database with tables the session does not see is one it cannot
		// read, whatever the grant tables say.
		if f.tables[s] > 0 {
			var n int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", s).Scan(&n); err != nil {
				return err
			}
			if n == 0 {
				miss = append(miss, "the tables of "+mysqlIdent(s)+" (it sees none)")
			}
		}
	}
	if len(miss) > 0 {
		return miss
	}
	return nil
}

func verifyPostgres(ctx context.Context, conn *connection, encrypt bool, p ownLoginPlan, f ownFacts) error {
	cfg, err := pgConfig(conn, encrypt)
	if err != nil {
		return err
	}
	pg, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
		defer ccancel()
		_ = pg.Close(cctx)
	}()
	var current string
	var replication, canLogin bool
	if err := pg.QueryRow(ctx, "SELECT current_user, rolreplication, rolcanlogin FROM pg_roles WHERE rolname = current_user").Scan(&current, &replication, &canLogin); err != nil {
		return err
	}
	var miss missingGrants
	if current != p.Account {
		miss = append(miss, fmt.Sprintf("the server logged it in as %s, not %s", current, p.Account))
	}
	if !replication {
		miss = append(miss, "REPLICATION")
	}
	if !canLogin {
		miss = append(miss, "LOGIN")
	}
	// Connected, so CONNECT is there. The tables as the server judges them
	// for this session, with every role it belongs to.
	rows, err := pg.Query(ctx, `SELECT format('%I.%I', schemaname, tablename),
       has_schema_privilege(schemaname, 'USAGE'), has_table_privilege(format('%I.%I', schemaname, tablename), 'SELECT')
FROM pg_publication_tables WHERE pubname = $1 ORDER BY 1`, p.Publication)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var name string
		var usage, sel bool
		if err := rows.Scan(&name, &usage, &sel); err != nil {
			return err
		}
		seen++
		switch {
		case !usage:
			miss = append(miss, "USAGE on the schema of "+name)
		case !sel:
			miss = append(miss, "SELECT on "+name)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if seen < len(f.published) {
		miss = append(miss, fmt.Sprintf("it sees %d of the publication's %d tables", seen, len(f.published)))
	}
	if len(miss) > 0 {
		return miss
	}
	return nil
}
