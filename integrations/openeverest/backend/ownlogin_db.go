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

// pgServerMargin is how much sooner than ownLoginDBTimeout the server gives
// up waiting in the change's transaction.
const pgServerMargin = 2 * time.Second

// pgLockWait is how long the change's transaction waits for a lock another
// transaction holds.
const pgLockWait = 5 * time.Second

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

// mysqlGrantDB is a database name as a GRANT ... ON <db>.* takes it, quoted.
// There _ and % match any character and any run of them, so shop_1 would
// cover shopA1 too: unless literal, they are escaped with a backslash (and a
// backslash with another), which is also the form
// information_schema.SCHEMA_PRIVILEGES lists the grant in. literal is for a
// MySQL with partial_revokes on, which reads the name as it is: escaped
// there, the grant would name a database called shop\_1.
func mysqlGrantDB(s string, literal bool) string {
	if !literal {
		s = mysqlGrantPattern(s)
	}
	return mysqlIdent(s)
}

// mysqlGrantPattern escapes the wildcards of a GRANT's database name.
func mysqlGrantPattern(s string) string {
	return strings.NewReplacer(`\`, `\\`, `_`, `\_`, `%`, `\%`).Replace(s)
}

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
	// literalDB: partial_revokes is on (MySQL 8.0.16 and later), so a
	// GRANT's database name has no wildcards (mysqlGrantDB).
	literalDB bool

	// PostgreSQL: the database, whether the publication exists, its tables,
	// and whether every role may connect to the database without a GRANT
	// (PUBLIC has CONNECT). grantConnect: the admin may grant CONNECT.
	database     string
	pubExists    bool
	published    []pgTable
	publicCanUse bool
	grantConnect bool
	// PostgreSQL, an existing role: how many objects it owns in any
	// database, and the sessions that may stream as it or as a role dropped
	// since (pgStreaming, read whether the role exists or not).
	owns    int
	senders pgSenders
}

// adminSession is a session of the account OpenEverest publishes, held for
// a whole click: the lock it takes lasts as long as the session.
type adminSession interface {
	inspect(ctx context.Context, account string, schemas []string, publication string) (ownFacts, error)
	// lock takes, or names for exec to take, the lock of account's change in
	// the database: false when another session holds it.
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
		pg, err := pgConnect(ctx, cfg)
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
	// Before the early return: the SQL shown to run by hand names the
	// databases the same way.
	if mysqlVersionAtLeast(f.version, 8, 0, 16) {
		var on int
		if err := m.c.QueryRowContext(ctx, "SELECT @@GLOBAL.partial_revokes").Scan(&on); err != nil {
			return f, err
		}
		f.literalDB = on != 0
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
	// SCHEMA_PRIVILEGES lists a grant by its pattern, so the admin's own
	// grant on a name is found under the form the new one is made with. A
	// grant of the admin's on a wider pattern is not looked into: the plugin
	// then shows the SQL instead.
	for _, s := range schemas {
		key := s
		if !f.literalDB {
			key = mysqlGrantPattern(s)
		}
		for _, p := range mysqlSchemaGrants {
			if !global[p] && !onSchema[key][p] {
				f.missing = append(f.missing, p+" ON "+mysqlGrantDB(s, f.literalDB)+".* WITH GRANT OPTION")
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

// lock takes GET_LOCK for the session, except on a Galera cluster (Percona
// XtraDB Cluster, wsrep_on): there, with pxc_strict_mode at its default
// (ENFORCING), the server refuses GET_LOCK, and where it allows it the lock
// holds on one node only. The plugin then relies on its own one click at a
// time per instance (turnOns), which holds since its chart runs one pod.
func (m *mysqlAdmin) lock(ctx context.Context, account string) (bool, error) {
	if galera, err := mysqlGalera(ctx, m.c); err != nil || galera {
		return galera, err
	}
	var got sql.NullInt64
	if err := m.c.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", lockName(account)).Scan(&got); err != nil {
		return false, err
	}
	if !got.Valid {
		// NULL: an error of the server's, not another holder.
		return false, errors.New("GET_LOCK returned NULL, an error of the server's")
	}
	return got.Int64 == 1, nil
}

func (m *mysqlAdmin) exec(ctx context.Context, stmts []string) error {
	for _, q := range stmts {
		if _, err := m.c.ExecContext(ctx, strings.TrimSuffix(q, ";")); err != nil {
			return err
		}
	}
	return nil
}

// pgAdmin is the admin session on PostgreSQL. account is the account lock
// named, and seen the role as inspect read it (pgRole.key).
type pgAdmin struct {
	pg            *pgx.Conn
	account, seen string
}

func (p *pgAdmin) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = p.pg.Close(ctx)
}

func (p *pgAdmin) inspect(ctx context.Context, account string, _ []string, publication string) (ownFacts, error) {
	f := ownFacts{engine: familyPostgres, marks: true}
	tx, err := pgBegin(ctx, p.pg)
	if err != nil {
		return f, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // read only
	var num int
	var super, createRole, replication bool
	// Every name is qualified, on top of the pinned search_path (pgBegin),
	// and privileges are asked by oid: by name, a schema the admin may not
	// use is an error instead of an answer.
	if err := tx.QueryRow(ctx, `SELECT CURRENT_USER::pg_catalog.text, pg_catalog.current_setting('server_version'),
       pg_catalog.current_setting('server_version_num')::pg_catalog.int4,
       r.rolsuper, r.rolcreaterole, r.rolreplication, pg_catalog.current_database()::pg_catalog.text
FROM pg_catalog.pg_roles r WHERE r.rolname = CURRENT_USER`).Scan(&f.admin, &f.version, &num, &super, &createRole, &replication, &f.database); err != nil {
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

	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1::pg_catalog.text)", publication).Scan(&f.pubExists); err != nil {
		return f, err
	}
	if f.pubExists {
		rows, err := tx.Query(ctx, pgPublishedTables+`, pg_catalog.has_table_privilege(c.oid, 'SELECT WITH GRANT OPTION'),
       pg_catalog.has_schema_privilege(n.oid, 'USAGE WITH GRANT OPTION')`+pgPublishedFrom, publication)
		if err != nil {
			return f, err
		}
		var noGrant, noUsage []string
		for rows.Next() {
			var t pgTable
			var sel, usage bool
			if err := rows.Scan(&t.schema, &t.table, &sel, &usage); err != nil {
				rows.Close()
				return f, err
			}
			f.published = append(f.published, t)
			if !sel {
				noGrant = append(noGrant, t.quoted())
			}
			if !usage && !slices.Contains(noUsage, t.schema) {
				noUsage = append(noUsage, t.schema)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return f, err
		}
		if len(noGrant) > 0 {
			f.missing = append(f.missing, fmt.Sprintf("SELECT WITH GRANT OPTION on %d published table(s), such as %s", len(noGrant), noGrant[0]))
		}
		for _, s := range noUsage {
			f.missing = append(f.missing, "USAGE WITH GRANT OPTION on schema "+pgIdent(s))
		}
	}
	if err := tx.QueryRow(ctx, `SELECT pg_catalog.has_database_privilege(d.oid, 'CONNECT WITH GRANT OPTION'),
       d.datacl IS NULL OR EXISTS (SELECT 1 FROM pg_catalog.aclexplode(d.datacl) a WHERE a.grantee = 0 AND a.privilege_type = 'CONNECT')
FROM pg_catalog.pg_database d WHERE d.datname = pg_catalog.current_database()`).Scan(&f.grantConnect, &f.publicCanUse); err != nil {
		return f, err
	}
	if !f.grantConnect && !f.publicCanUse {
		f.missing = append(f.missing, "CONNECT WITH GRANT OPTION on database "+pgIdent(f.database))
	}

	role, err := pgRoleOf(ctx, tx, account)
	if err != nil {
		return f, err
	}
	f.exists, f.owner, f.mayAlter = role.exists, role.owner, role.mayAlter
	f.owns, f.senders = role.owns, role.senders
	p.seen = role.key()
	return f, nil
}

// pgRole is what the plugin reads of the role it would create or replace.
type pgRole struct {
	exists   bool
	oid      uint32
	owner    string
	mayAlter bool
	owns     int
	senders  pgSenders
}

func (r pgRole) key() string {
	return fmt.Sprintf("%t|%d|%s|%t|%d|%+v", r.exists, r.oid, r.owner, r.mayAlter, r.owns, r.senders)
}

// pgRoleOf reads the role account. The plugin's mark is a comment, which any
// role with CREATEROLE can write on a role it creates, so the plugin never
// keeps an existing role: it drops it and creates it again (ownStatements). A
// new role has a new oid, so a session logged in as the old one, a role that
// had SET ROLE to it and the memberships of it gain nothing. A replication
// connection opened as the old role does keep streaming once it is dropped
// (seen on PostgreSQL 16), so senders counts them, with the role there or not.
func pgRoleOf(ctx context.Context, q pgx.Tx, account string) (pgRole, error) {
	var r pgRole
	var comment *string
	err := q.QueryRow(ctx, `SELECT r.oid, pg_catalog.shobj_description(r.oid, 'pg_authid'),
       pg_catalog.pg_has_role(CURRENT_USER, r.oid, 'MEMBER WITH ADMIN OPTION') OR a.rolsuper,
       (SELECT pg_catalog.count(*) FROM pg_catalog.pg_shdepend d
         WHERE d.refclassid = 'pg_catalog.pg_authid'::pg_catalog.regclass AND d.refobjid = r.oid AND d.deptype = 'o')
FROM pg_catalog.pg_roles r, pg_catalog.pg_roles a
WHERE r.rolname = $1::pg_catalog.text AND a.rolname = CURRENT_USER`, account).Scan(&r.oid, &comment, &r.mayAlter, &r.owns)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		r = pgRole{}
	case err != nil:
		return r, err
	default:
		r.exists, r.owner = true, pgOwner(comment)
	}
	r.senders, err = pgStreaming(ctx, q, r.oid)
	return r, err
}

// pgSenders counts the sessions that may stream a role's changes: n are
// replication connections, unseen are sessions whose kind the admin may not
// read (without pg_read_all_stats, backend_type is NULL for the sessions of
// other roles; usesysid is not).
type pgSenders struct{ n, unseen int }

func (s pgSenders) any() bool { return s.n > 0 || s.unseen > 0 }

// pgStreaming counts the sessions logged in as the role of oid (0: none), or
// as a role dropped since, that are replication connections or may be. Each
// look is the first read of the statistics in its transaction, so it sees
// them as they are then.
func pgStreaming(ctx context.Context, q pgx.Tx, oid uint32) (pgSenders, error) {
	var s pgSenders
	err := q.QueryRow(ctx, `SELECT pg_catalog.count(*) FILTER (WHERE a.backend_type = 'walsender'),
       pg_catalog.count(*) FILTER (WHERE a.backend_type IS NULL)
FROM pg_catalog.pg_stat_activity a
WHERE a.usesysid IS NOT NULL AND (a.backend_type = 'walsender' OR a.backend_type IS NULL)
  AND (a.usesysid = $1::pg_catalog.oid OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.oid = a.usesysid))`, oid).Scan(&s.n, &s.unseen)
	return s, err
}

// pgPublishedTables and pgPublishedFrom frame a query of a publication's
// tables, $1, with their oids at hand: the caller adds its own columns
// between them.
const (
	pgPublishedTables = `SELECT pt.schemaname::pg_catalog.text, pt.tablename::pg_catalog.text`
	pgPublishedFrom   = `
FROM pg_catalog.pg_publication_tables pt
JOIN pg_catalog.pg_namespace n ON n.nspname = pt.schemaname
JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
WHERE pt.pubname = $1::pg_catalog.text
ORDER BY 1, 2`
)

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

// lock names the account whose change exec locks. The lock itself is taken
// inside exec's transaction (pg_try_advisory_xact_lock): a lock of the session
// would stay behind a pgBouncer in transaction mode on a server connection
// that the pool hands to the database's own clients, until that connection
// closes. Behind the pgBouncer of a Percona instance the plugin logs in to the
// primary (ownLoginHost), but a published host may still be a pooler the
// instance does not declare, so the lock stays a transaction's.
func (p *pgAdmin) lock(_ context.Context, account string) (bool, error) {
	p.account = account
	return true, nil
}

// Errors of exec's lock: another session changes the account now, or the
// role is not what the plan read.
var (
	errOwnLockBusy = errors.New("another session holds the lock of this account's change")
	errOwnChanged  = errors.New("the role changed since the plan was read")
)

// errOwnStreaming: the transaction committed, and sessions that may stream
// remain logged in as the role it dropped (of oid) or another dropped role
// (senders), or err says why the
// plugin could not look.
type errOwnStreaming struct {
	senders pgSenders
	oid     uint32
	err     error
}

func (e errOwnStreaming) Error() string {
	if e.err != nil {
		return "the replication connections of the dropped role could not be looked for: " + e.err.Error()
	}
	return fmt.Sprintf("%d replication connection(s), and %d session(s) of an unknown kind, of a dropped role remain", e.senders.n, e.senders.unseen)
}

// exec runs the statements in one transaction that first takes the lock,
// then reads the role again: what was read before the lock (inspect) must
// still hold under it. A replication connection may log in as the old role
// while the transaction runs: it is looked for once the transaction
// committed, when the old role no longer logs in.
func (p *pgAdmin) exec(ctx context.Context, stmts []string) error {
	// Bounded like the rest of the click's work in the database, and in the
	// server too: a lock another transaction holds (on the role, a table, the
	// catalog) is waited for ownLoginDBTimeout at most, and the transaction
	// does not stay open behind it for the whole click.
	ctx, cancel := context.WithTimeout(ctx, ownLoginDBTimeout)
	defer cancel()
	tx, err := pgBegin(ctx, p.pg)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	// The server stops first, with its own error, before the context cuts
	// the session and leaves the outcome unknown: a wait for a lock at
	// pgLockWait (55P03), any statement at ownLoginDBTimeout-pgServerMargin
	// (57014).
	ms := func(d time.Duration) string { return strconv.Itoa(int(d/time.Millisecond)) + "ms" }
	if _, err := tx.Exec(ctx, `SELECT pg_catalog.set_config('lock_timeout', $1::pg_catalog.text, true),
       pg_catalog.set_config('statement_timeout', $2::pg_catalog.text, true)`, ms(pgLockWait), ms(ownLoginDBTimeout-pgServerMargin)); err != nil {
		return err
	}
	var old pgRole
	if p.account != "" {
		var got bool
		if err := tx.QueryRow(ctx, "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtext($1::pg_catalog.text))", lockName(p.account)).Scan(&got); err != nil {
			return err
		}
		if !got {
			return errOwnLockBusy
		}
		if old, err = pgRoleOf(ctx, tx, p.account); err != nil {
			return err
		}
		if old.key() != p.seen {
			return errOwnChanged
		}
	}
	for _, q := range stmts {
		if _, err := tx.Exec(ctx, strings.TrimSuffix(q, ";")); err != nil {
			return err
		}
	}
	pgBeforeCommit()
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	if !old.exists {
		return nil
	}
	check, err := pgBegin(ctx, p.pg)
	if err != nil {
		return errOwnStreaming{oid: old.oid, err: err}
	}
	defer func() { _ = check.Rollback(context.WithoutCancel(ctx)) }()
	senders, err := pgStreaming(ctx, check, old.oid)
	if err != nil {
		return errOwnStreaming{oid: old.oid, err: err}
	}
	if senders.any() {
		return errOwnStreaming{senders: senders, oid: old.oid}
	}
	return nil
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
		key := s // SCHEMA_PRIVILEGES lists the grant's pattern
		if !p.literalDB {
			key = mysqlGrantPattern(s)
		}
		for _, priv := range mysqlSchemaGrants {
			if !onSchema[key][priv] {
				miss = append(miss, priv+" ON "+mysqlGrantDB(s, p.literalDB)+".*")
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
	pg, err := pgConnect(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
		defer ccancel()
		_ = pg.Close(cctx)
	}()
	tx, err := pgBegin(ctx, pg)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // read only
	var current string
	var replication, canLogin bool
	if err := tx.QueryRow(ctx, "SELECT CURRENT_USER::pg_catalog.text, rolreplication, rolcanlogin FROM pg_catalog.pg_roles WHERE rolname = CURRENT_USER").Scan(&current, &replication, &canLogin); err != nil {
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
	rows, err := tx.Query(ctx, pgPublishedTables+`, pg_catalog.has_schema_privilege(n.oid, 'USAGE'),
       pg_catalog.has_table_privilege(c.oid, 'SELECT')`+pgPublishedFrom, p.Publication)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var t pgTable
		var usage, sel bool
		if err := rows.Scan(&t.schema, &t.table, &usage, &sel); err != nil {
			return err
		}
		name := t.quoted()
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

// mysqlGalera says whether the server is a Galera node: Percona XtraDB
// Cluster (pxc_strict_mode exists; ENFORCING, its default, refuses GET_LOCK
// even with wsrep off) or another one with wsrep_on. GET_LOCK takes a lock of
// one node only there, so the plugin relies on its own lock of the instance
// (turnOns), which holds as the chart runs one plugin pod.
func mysqlGalera(ctx context.Context, c *sql.Conn) (bool, error) {
	rows, err := c.QueryContext(ctx, "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('wsrep_on', 'pxc_strict_mode')")
	if err != nil {
		return false, err
	}
	defer rows.Close()
	galera := false
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return false, err
		}
		galera = galera || strings.EqualFold(name, "pxc_strict_mode") || strings.EqualFold(value, "ON")
	}
	return galera, rows.Err()
}

// pgBeforeCommit runs in exec just before the commit; a test opens a
// replication connection there, as one could while the change runs.
var pgBeforeCommit = func() {}
