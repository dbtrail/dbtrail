package main

import (
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The "Create DBTrail's user" button: one login for DBTrail on a database
// OpenEverest runs (and, on MySQL, the forwarding login of DBTrail's port),
// with the grants DBTrail's chart READMEs and "server add" ask for. Nothing
// else: no setting, no publication, no ALTER SYSTEM. The SQL is shown first
// with the passwords masked, and runs only with a confirmation that carries
// the digest of that exact SQL. The passwords are made here, written to
// DBTrail's logins Secret, and never sent to the browser or the log.
//
// One process: the chart runs one replica (deployment.yaml), and keyLocks
// refuses a second click on one database while one runs. The Secret's
// resourceVersion guards against any other writer.

const (
	captureUser = "dbtrail"
	forwardUser = "dbtrail_fwd"
	// passwordMask stands for a password in the SQL the tab shows.
	passwordMask = "<generated>"
	// scramIterations is PostgreSQL's default for SCRAM-SHA-256.
	scramIterations = 4096
	// sqlDeadline bounds the statements of one click, apart from the time
	// the answer has left: cutting them midway would leave an unknown state.
	sqlDeadline = 15 * time.Second
	// createDeadline bounds a whole click: the plan, the statements and a
	// restore of the Secret (a read and a write).
	createDeadline = statusDeadline + sqlDeadline + 3*k8sCallTimeout
)

var (
	// MySQL schema names the plugin accepts: no quoting needed.
	mysqlSchema = regexp.MustCompile(`^[A-Za-z0-9_$]{1,64}$`)
	// PostgreSQL schema names: lower case, as an unquoted name folds.
	pgSchema = regexp.MustCompile(`^[a-z_][a-z0-9_$]{0,62}$`)
	// MySQL account host patterns: an address, a name, or with %.
	mysqlHostPattern = regexp.MustCompile(`^[A-Za-z0-9.%_:-]{1,255}$`)
)

// loginRequest is what the tab sends.
type loginRequest struct {
	// Schemas are the schemas to read (MySQL databases, or PostgreSQL schemas).
	Schemas []string `json:"schemas"`
	// Rotate sets new passwords for logins that exist.
	Rotate bool `json:"rotate"`
	// RotateUnkept rotates although the Secret holds no password for this
	// database (the logins were made elsewhere): confirmed apart.
	RotateUnkept bool `json:"rotate_unkept"`
	// Confirm is the plan's digest the user confirmed (POST only).
	Confirm string `json:"confirm"`
}

// What a plan does.
const (
	actionCreate   = "create"   // no login yet
	actionComplete = "complete" // part of it exists: make what is missing
	actionNothing  = "nothing"  // all there
	actionRotate   = "rotate"   // new passwords for the logins
)

// loginPlan is what the tab shows before the click, and after it.
type loginPlan struct {
	// Key is the Secret key the logins go to: <namespace>.<instance>.
	Key    string `json:"key"`
	Secret string `json:"secret"`
	Action string `json:"action"`
	// Exists: the capture login already exists on the database.
	Exists bool `json:"exists"`
	// InSecret: the Secret already holds this database's logins.
	InSecret bool   `json:"in_secret"`
	Rotate   bool   `json:"rotate"`
	SQL      string `json:"sql"`
	// Digest is what a POST must send back to run exactly this SQL.
	Digest string `json:"digest"`
	// Command registers the database in DBTrail from the Secret.
	Command string `json:"command"`
	// Notes are caveats the tab shows with the plan, before the click.
	Notes []string `json:"notes,omitempty"`
	// Done is set after the click: what was run.
	Done string `json:"done,omitempty"`
}

// loginState is what exists on the database.
type loginState struct {
	// capHosts and fwdHosts are the hosts of the MySQL accounts dbtrail and
	// dbtrail_fwd ("" for PostgreSQL, where a role has none).
	capHosts []string
	fwdHosts []string
	// grantsOK: every grant the plan makes is there (at the configured host).
	grantsOK bool
	// replication: PostgreSQL's role has REPLICATION.
	replication bool
}

// loginDB runs the button's statements on the database.
type loginDB interface {
	// state reads which logins and grants exist, for these schemas.
	state(ctx context.Context, schemas []string) (loginState, error)
	// run executes the statements in order; ran says how many succeeded.
	// For PostgreSQL they are one transaction.
	run(ctx context.Context, stmts []string) (ran int, err error)
	close()
}

// stmt is one statement, and the login whose password it sets (if any).
type stmt struct {
	sql  string
	sets string
}

// mysqlDBPattern escapes a database name for a database-level GRANT, where
// _ and % are wildcards.
func mysqlDBPattern(name string) string {
	return strings.NewReplacer(`\`, `\\`, `_`, `\_`, `%`, `\%`).Replace(name)
}

// buildStatements is the SQL of a plan. pw maps a login to its password (or
// to passwordMask); missing are the logins to create on a "complete".
func buildStatements(family, action, mysqlHost, database string, schemas []string, st loginState, pw map[string]string) []stmt {
	var s []stmt
	add := func(sets, f string, a ...any) { s = append(s, stmt{sql: fmt.Sprintf(f, a...), sets: sets}) }
	switch family {
	case familyMySQL:
		acct := func(u string) string { return fmt.Sprintf("'%s'@'%s'", u, mysqlHost) }
		if action == actionRotate {
			add(captureUser, "ALTER USER %s IDENTIFIED BY '%s'", acct(captureUser), pw[captureUser])
			add(forwardUser, "ALTER USER %s IDENTIFIED BY '%s'", acct(forwardUser), pw[forwardUser])
			return s
		}
		create := "CREATE USER %s IDENTIFIED BY '%s'"
		if action == actionComplete {
			create = "CREATE USER IF NOT EXISTS %s IDENTIFIED BY '%s'"
		}
		if action == actionCreate || !slices.Contains(st.capHosts, mysqlHost) {
			add(captureUser, create, acct(captureUser), pw[captureUser])
		}
		add("", "GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO %s", acct(captureUser))
		for _, sc := range schemas {
			add("", "GRANT SELECT, SHOW VIEW ON `%s`.* TO %s", mysqlDBPattern(sc), acct(captureUser))
		}
		if action == actionCreate || !slices.Contains(st.fwdHosts, mysqlHost) {
			add(forwardUser, create, acct(forwardUser), pw[forwardUser])
		}
		for _, sc := range schemas {
			add("", "GRANT SELECT ON `%s`.* TO %s", mysqlDBPattern(sc), acct(forwardUser))
		}
	case familyPostgres:
		switch action {
		case actionRotate:
			add(captureUser, "ALTER ROLE %s WITH PASSWORD '%s'", captureUser, pw[captureUser])
			return s
		case actionCreate:
			add(captureUser, "CREATE ROLE %s WITH LOGIN REPLICATION PASSWORD '%s'", captureUser, pw[captureUser])
		case actionComplete:
			if !st.replication {
				add("", "ALTER ROLE %s WITH REPLICATION", captureUser)
			}
		}
		add("", "GRANT CONNECT ON DATABASE %s TO %s", pgIdent(database), captureUser)
		for _, sc := range schemas {
			add("", "GRANT USAGE ON SCHEMA %s TO %s", pgIdent(sc), captureUser)
			add("", "GRANT SELECT ON ALL TABLES IN SCHEMA %s TO %s", pgIdent(sc), captureUser)
		}
	}
	return s
}

func sqlText(ss []stmt) string {
	var b strings.Builder
	for _, x := range ss {
		b.WriteString(x.sql)
		b.WriteString(";\n")
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// planDigest binds a confirmation to everything the click acts on.
func planDigest(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:16])
}

// newPassword is 32 characters from crypto/rand, with upper and lower case
// letters, digits and a '-' or '.', which MySQL's validate_password asks
// for; none of them needs quoting in SQL, an option file or a shell.
func newPassword() (string, error) {
	pick := func(set string) (byte, error) {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(set))))
		if err != nil {
			return 0, err
		}
		return set[n.Int64()], nil
	}
	const (
		upper = "ABCDEFGHJKLMNPQRSTUVWXYZ"
		lower = "abcdefghijkmnopqrstuvwxyz"
		digit = "23456789"
		other = "-."
	)
	b := make([]byte, 0, 32)
	for _, set := range []string{upper, lower, digit, other} {
		c, err := pick(set)
		if err != nil {
			return "", err
		}
		b = append(b, c)
	}
	for len(b) < 32 {
		c, err := pick(upper + lower + digit)
		if err != nil {
			return "", err
		}
		b = append(b, c)
	}
	// Shuffle, so the four classes are not always first.
	for i := len(b) - 1; i > 0; i-- {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
		if err != nil {
			return "", err
		}
		j := n.Int64()
		b[i], b[j] = b[j], b[i]
	}
	return string(b), nil
}

// scramVerifier is the SCRAM-SHA-256 verifier PostgreSQL stores for a
// password, so the password itself never reaches the server (or its logs).
func scramVerifier(password string, salt []byte) (string, error) {
	salted, err := pbkdf2.Key(sha256.New, password, salt, scramIterations, 32)
	if err != nil {
		return "", err
	}
	mac := func(key []byte, msg string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(msg))
		return h.Sum(nil)
	}
	clientKey := mac(salted, "Client Key")
	stored := sha256.Sum256(clientKey)
	serverKey := mac(salted, "Server Key")
	b64 := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", scramIterations, b64(salt), b64(stored[:]), b64(serverKey)), nil
}

// defaultsFile is the option file "dbtrail server add --defaults-file"
// reads. pws holds the passwords known (a login without one gets no
// password line).
func defaultsFile(family string, conn *connection, pws map[string]string) ([]byte, error) {
	for _, r := range conn.Host + conn.Port {
		if r < 0x20 || r == 0x7f {
			return nil, errors.New("the database's host or port has a control character")
		}
	}
	port := conn.Port
	if port == "" {
		port = defaultPort(family)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "[client]\nhost=%s\nport=%s\nuser=%s\n", conn.Host, port, captureUser)
	if p := pws[captureUser]; p != "" {
		fmt.Fprintf(&b, "password=%s\n", p)
	}
	if family == familyMySQL {
		fmt.Fprintf(&b, "[dbtrail-forward]\nuser=%s\n", forwardUser)
		if p := pws[forwardUser]; p != "" {
			fmt.Fprintf(&b, "password=%s\n", p)
		}
	}
	return []byte(b.String()), nil
}

// keptPasswords reads the passwords of an option file defaultsFile wrote.
func keptPasswords(file []byte) map[string]string {
	out := map[string]string{}
	user := ""
	for _, line := range strings.Split(string(file), "\n") {
		if v, ok := strings.CutPrefix(line, "user="); ok {
			user = v
		}
		if v, ok := strings.CutPrefix(line, "password="); ok && user != "" {
			out[user] = v
		}
	}
	return out
}

// registerCommand reads the Secret key into "dbtrail server add".
func registerCommand(family, ns, release, secret, key, name, database string, schemas []string) string {
	if ns == "" {
		ns = "<namespace>"
	}
	jsonpath := "{.data." + strings.ReplaceAll(key, ".", `\.`) + "}"
	read := fmt.Sprintf("kubectl -n %s get secret %s -o jsonpath=%s | base64 -d", shellWord(ns), shellWord(secret), shellWord(jsonpath))
	add := fmt.Sprintf("kubectl -n %s exec -i %s-0 -c console -- dbtrail server add --defaults-file /dev/stdin --name %s",
		shellWord(ns), release, shellWord(name))
	if family == familyPostgres {
		add += " --flavor postgres -d " + shellWord(database) + " --publication <publication>"
	} else {
		add += " --schemas " + shellWord(strings.Join(schemas, ","))
	}
	return read + " | " + add
}

// checkSchemas validates the schemas the tab sent.
func checkSchemas(family string, schemas []string) error {
	if len(schemas) == 0 {
		return errors.New("name at least one schema to read")
	}
	if len(schemas) > 64 {
		return errors.New("too many schemas")
	}
	seen := map[string]bool{}
	for _, sc := range schemas {
		ok := mysqlSchema.MatchString(sc)
		if family == familyPostgres {
			ok = pgSchema.MatchString(sc)
		}
		if !ok {
			return fmt.Errorf("%q is not a plain schema name", sc)
		}
		if seen[sc] {
			return fmt.Errorf("%q is named twice", sc)
		}
		seen[sc] = true
	}
	return nil
}

// loginTarget is what both the plan and the click need.
type loginTarget struct {
	ref    instanceRef
	family string
	conn   *connection
	req    loginRequest
	key    string
}

// loginError is a refusal the tab shows as is, with its status.
func loginError(status int, msg string) error { return &statusError{status: status, message: msg} }

// secretTrouble turns a Secret error into what to do about it.
func (s *server) secretTrouble(err error) error {
	switch {
	case errors.Is(err, errSecretMissing):
		return loginError(http.StatusPreconditionFailed, fmt.Sprintf(
			"DBTrail's logins Secret %s does not exist. Turn it on in DBTrail's chart (helm upgrade %s <DBTrail's chart> -n %s --reuse-values --set openeverest.logins.enabled=true), "+
				"or check that the plugin's dbtrail.namespace and dbtrail.release name that installation.",
			s.logins.where(), s.release, s.namespace))
	case errors.Is(err, errSecretForbidden):
		return loginError(http.StatusPreconditionFailed, fmt.Sprintf(
			"the plugin may not read or change the Secret %s. Turn on dbtrail.logins.enabled in the plugin's chart, which adds that one permission, "+
				"and check that its dbtrail.namespace and dbtrail.release name DBTrail's installation.", s.logins.where()))
	case errors.Is(err, errSecretConflict), errors.Is(err, errKeyChanged):
		return loginError(http.StatusConflict, "DBTrail's logins Secret changed while this ran: look at the plan again")
	}
	return loginError(http.StatusBadGateway, err.Error())
}

// loginSetup reads and checks everything a plan needs.
func (s *server) loginSetup(r *http.Request, req loginRequest) (*loginTarget, error) {
	if s.logins == nil {
		return nil, loginError(http.StatusNotImplemented, "creating DBTrail's user is off: set dbtrail.logins.enabled in the plugin's chart")
	}
	token, err := userToken(r)
	if err != nil {
		return nil, err
	}
	ref, err := parseInstanceRef(r)
	if err != nil {
		return nil, err
	}
	if ref.k8sCluster != s.k8sCluster {
		return nil, loginError(http.StatusBadRequest, "this database runs in another cluster than the DBTrail this plugin uses")
	}
	in, err := s.everest.getInstance(r.Context(), token, ref)
	if err != nil {
		return nil, err
	}
	family := providerFamily(in.Spec.ProviderRef.Name)
	if family == "" {
		return nil, loginError(http.StatusBadRequest, "DBTrail does not record this kind of database")
	}
	if s.family != "" && s.family != family {
		return nil, loginError(http.StatusBadRequest, "this DBTrail installation records a different kind of database")
	}
	if err := checkSchemas(family, req.Schemas); err != nil {
		return nil, loginError(http.StatusBadRequest, err.Error())
	}
	// The connection details, as the user: read-connection decides.
	conn, err := s.everest.getConnection(r.Context(), token, ref)
	if err != nil {
		if isStatus(err, http.StatusForbidden) {
			return nil, loginError(http.StatusForbidden, "you may not read this database's connection details, which creating DBTrail's user needs")
		}
		return nil, err
	}
	if conn.Host == "" {
		return nil, loginError(http.StatusConflict, "the database publishes no host to connect to")
	}
	if !s.skipCAVerify && conn.CA == "" {
		return nil, loginError(http.StatusConflict, errNoCA.Error())
	}
	return &loginTarget{ref: ref, family: family, conn: conn, req: req, key: ref.namespace + "." + ref.name}, nil
}

// planned is a plan with what the click needs to run it.
type planned struct {
	plan  *loginPlan
	state loginState
	data  map[string][]byte
	rv    string
}

// plan builds what the tab shows: the SQL with masked passwords.
func (s *server) plan(ctx context.Context, t *loginTarget, db loginDB) (*planned, error) {
	data, rv, err := s.logins.get(ctx)
	if err != nil {
		return nil, s.secretTrouble(err)
	}
	st, err := db.state(ctx, t.req.Schemas)
	if err != nil {
		return nil, loginError(http.StatusBadGateway, "which of DBTrail's logins exist could not be read: "+probeFailure(err, !s.skipCAVerify, t.conn.Password))
	}
	host := s.mysqlUserHost
	if t.family == familyPostgres {
		host = ""
	}
	// MySQL: a dbtrail or dbtrail_fwd account for another host may be one
	// DBTrail already uses; this button does not touch it.
	var others []string
	for _, u := range []struct {
		name  string
		hosts []string
	}{{captureUser, st.capHosts}, {forwardUser, st.fwdHosts}} {
		for _, h := range u.hosts {
			if h != host {
				others = append(others, fmt.Sprintf("'%s'@'%s'", u.name, h))
			}
		}
	}
	if len(others) > 0 {
		return nil, loginError(http.StatusConflict, fmt.Sprintf(
			"the database has %s, for another host than this plugin's (%s): it may be a login DBTrail already uses, so this button does not touch it",
			strings.Join(others, ", "), host))
	}
	capAt, fwdAt := slices.Contains(st.capHosts, host), slices.Contains(st.fwdHosts, host)
	all := capAt && st.grantsOK && (t.family == familyPostgres || fwdAt)
	kept := keptPasswords(data[t.key])
	inSecret := kept[captureUser] != "" && (t.family == familyPostgres || kept[forwardUser] != "")

	action := actionCreate
	switch {
	case t.req.Rotate && !capAt:
		return nil, loginError(http.StatusConflict, "DBTrail's user does not exist on this database: create it first")
	case t.req.Rotate && t.family == familyMySQL && !fwdAt:
		return nil, loginError(http.StatusConflict, "dbtrail_fwd does not exist on this database: complete DBTrail's user first")
	case t.req.Rotate && !inSecret && !t.req.RotateUnkept:
		return nil, loginError(http.StatusConflict, "the Secret holds no password for this database's logins, so they were made elsewhere and something may use them: "+
			"rotating them breaks that. Confirm rotating logins the Secret does not hold to go on.")
	case t.req.Rotate:
		action = actionRotate
	case all:
		action = actionNothing
	case capAt || fwdAt:
		action = actionComplete
	}
	// A login that exists but whose password the Secret does not hold was
	// made elsewhere: giving it REPLICATION and the other grants would hand
	// them to an account someone else knows the password of.
	if action == actionComplete {
		var foreign []string
		if capAt && kept[captureUser] == "" {
			foreign = append(foreign, loginName(t.family, captureUser, host))
		}
		if fwdAt && kept[forwardUser] == "" {
			foreign = append(foreign, loginName(t.family, forwardUser, host))
		}
		if len(foreign) > 0 {
			return nil, loginError(http.StatusConflict, fmt.Sprintf(
				"%s already exists on this database and the Secret holds no password for it, so it was made elsewhere: this button does not give it grants. "+
					"Drop it and create DBTrail's user here, or give it the grants by hand.", strings.Join(foreign, " and ")))
		}
	}

	masked := map[string]string{captureUser: passwordMask, forwardUser: passwordMask}
	stmts := buildStatements(t.family, action, host, pgDatabase(t.conn), t.req.Schemas, st, masked)
	text := sqlText(stmts)
	if action == actionNothing {
		text = ""
	}
	p := &loginPlan{
		Key: t.key, Secret: s.logins.where(), Action: action, Exists: capAt, Rotate: t.req.Rotate,
		InSecret: inSecret, SQL: text,
		Digest: planDigest(t.ref.k8sCluster, t.key, t.conn.Host, t.conn.Port, action,
			fmt.Sprint(t.req.Rotate), fmt.Sprint(t.req.RotateUnkept), text),
		Command: registerCommand(t.family, s.namespace, s.release, s.loginsSecret, t.key, t.ref.name, pgDatabase(t.conn), t.req.Schemas),
	}
	if action == actionComplete {
		p.Notes = append(p.Notes, "DBTrail's user exists only in part on this database. The part that exists is taken as one this button made, because the Secret holds its password; that password is not checked against the database. If the login was made or changed by hand, drop it first. This makes only what is missing.")
	}
	if action == actionRotate {
		p.Notes = append(p.Notes, "New passwords lock DBTrail out until it gets them: change them in DBTrail too (dbtrail server edit, from the Secret), or capture stops at its next connection.")
		if t.family == familyPostgres {
			p.Notes = append(p.Notes, "PostgreSQL keeps open sessions; new ones need the new password.")
		}
	}
	if t.family == familyPostgres {
		p.Notes = append(p.Notes,
			"The password is sent as a SCRAM-SHA-256 verifier, not in clear text.",
			"GRANT SELECT ON ALL TABLES covers the tables that exist now; a table made later needs its own GRANT.",
			"Capture needs the primary, not a pooler: check the host in the Secret before adding the database.")
	}
	return &planned{plan: p, state: st, data: data, rv: rv}, nil
}

func parseLoginQuery(r *http.Request) loginRequest {
	q := r.URL.Query()
	req := loginRequest{Rotate: q.Get("rotate") == "1", RotateUnkept: q.Get("rotate_unkept") == "1"}
	for _, sc := range strings.Split(q.Get("schemas"), ",") {
		if sc = strings.TrimSpace(sc); sc != "" {
			req.Schemas = append(req.Schemas, sc)
		}
	}
	return req
}

// GET /api/logins?k8sCluster=&namespace=&instance=&schemas=a,b&rotate=1
func (s *server) handleLoginPlan(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	t, err := s.loginSetup(r.WithContext(ctx), parseLoginQuery(r))
	if err != nil {
		writeError(w, err)
		return
	}
	db, err := s.openLoginDB(ctx, t.family, t.conn, s.skipCAVerify, s.mysqlUserHost)
	if err != nil {
		writeError(w, loginError(http.StatusBadGateway, probeFailure(err, !s.skipCAVerify, t.conn.Password)))
		return
	}
	defer db.close()
	pl, err := s.plan(ctx, t, db)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, pl.plan)
}

// keyLocks holds one click per database within this process: a second
// click while one runs is refused, never queued.
var keyLocks sync.Map

func tryLockKey(key string) (unlock func(), ok bool) {
	m, _ := keyLocks.LoadOrStore(key, make(chan struct{}, 1))
	sem := m.(chan struct{})
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	default:
		return nil, false
	}
}

// unknownOutcome says whether a failed run may still have changed the
// database. PostgreSQL runs one transaction: only a failed COMMIT is
// unknown, anything before it rolled back. MySQL runs statement by
// statement: a connection lost or a deadline hit before the server
// answered leaves the statement in flight unknown.
func unknownOutcome(family string, err error) bool {
	if family == familyPostgres {
		// A server's answer to the COMMIT (a PgError) is a rollback.
		var pgErr *pgconn.PgError
		return errors.Is(err, errCommit) && !errors.As(err, &pgErr)
	}
	// Only a server's answer is definitive; anything else (a connection
	// lost, a deadline, a broken packet) may have come after it applied.
	var myErr *mysql.MySQLError
	return !errors.As(err, &myErr)
}

// noAnswer says whether a Secret write got no answer at all.
func noAnswer(err error) bool {
	var nerr net.Error
	return errors.Is(err, errK8sNoAnswer) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &nerr)
}

// errKeyChanged: the key of this database changed since it was read.
var errKeyChanged = errors.New("the key changed meanwhile")

// writeKey sets key to value if it still holds want (present or not, as
// hasWant says). The Secret's resourceVersion covers every key, so a
// conflict is checked again on this key alone, up to three times. rv ""
// reads the Secret first; a key that already holds value is left alone.
func (s *server) writeKey(ctx context.Context, rv, key string, want []byte, hasWant bool, value []byte) error {
	for attempt := 1; ; attempt++ {
		if rv == "" {
			data, r, err := s.logins.get(ctx)
			if err != nil {
				return err
			}
			cur, has := data[key]
			if has == (value != nil) && string(cur) == string(value) {
				return nil
			}
			if has != hasWant || string(cur) != string(want) {
				return errKeyChanged
			}
			rv = r
		}
		err := s.logins.set(ctx, rv, key, value)
		if !errors.Is(err, errSecretConflict) || attempt == 3 {
			return err
		}
		rv = ""
	}
}

// replanAdvice is what to do when the Secret may not match the database.
const replanAdvice = "Look at the plan again: it says whether to create DBTrail's user or rotate its passwords."

// errCommit marks a COMMIT that failed: whether it applied is unknown.
var errCommit = errors.New("COMMIT failed")

// POST /api/logins?k8sCluster=&namespace=&instance= with a loginRequest.
func (s *server) handleLoginCreate(w http.ResponseWriter, r *http.Request) {
	// The server's write timeout is shorter than the plan, the statements
	// and a restore of the Secret together.
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(createDeadline)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		log.Printf("logins: the answer's write deadline could not be extended: %v", err)
	}
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	var req loginRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeError(w, loginError(http.StatusBadRequest, "the request does not decode"))
		return
	}
	t, err := s.loginSetup(r.WithContext(ctx), req)
	if err != nil {
		writeError(w, err)
		return
	}
	unlock, ok := tryLockKey(t.key)
	if !ok {
		writeError(w, loginError(http.StatusConflict, "another click on this database is running: wait for it, then look at the plan again"))
		return
	}
	defer unlock()
	db, err := s.openLoginDB(ctx, t.family, t.conn, s.skipCAVerify, s.mysqlUserHost)
	if err != nil {
		writeError(w, loginError(http.StatusBadGateway, probeFailure(err, !s.skipCAVerify, t.conn.Password)))
		return
	}
	defer db.close()
	pl, err := s.plan(ctx, t, db)
	if err != nil {
		writeError(w, err)
		return
	}
	p := pl.plan
	if req.Confirm == "" || req.Confirm != p.Digest {
		writeError(w, loginError(http.StatusConflict, "the SQL to run is not the SQL you confirmed (the database or the request changed): look at it again"))
		return
	}
	if p.Action == actionNothing {
		p.Done = "DBTrail's user already exists on this database, with its grants: nothing was changed. To give it new passwords, rotate them."
		writeJSON(w, http.StatusOK, p)
		return
	}

	host := s.mysqlUserHost
	if t.family == familyPostgres {
		host = ""
	}
	// New passwords for the logins this run sets.
	newPW := map[string]string{}
	sqlPW := map[string]string{}
	for _, x := range buildStatements(t.family, p.Action, host, pgDatabase(t.conn), req.Schemas, pl.state, map[string]string{captureUser: "x", forwardUser: "x"}) {
		if x.sets == "" {
			continue
		}
		pw, err := newPassword()
		if err != nil {
			writeError(w, err)
			return
		}
		newPW[x.sets], sqlPW[x.sets] = pw, pw
		if t.family == familyPostgres {
			salt := make([]byte, 16)
			if _, err := rand.Read(salt); err != nil {
				writeError(w, err)
				return
			}
			if sqlPW[x.sets], err = scramVerifier(pw, salt); err != nil {
				writeError(w, err)
				return
			}
		}
	}
	stmts := buildStatements(t.family, p.Action, host, pgDatabase(t.conn), req.Schemas, pl.state, sqlPW)
	secrets := []string{t.conn.Password}
	for u := range newPW {
		secrets = append(secrets, newPW[u], sqlPW[u])
	}

	// The Secret first, against the resourceVersion the plan read: a
	// password the database has is never one nobody kept.
	old, had := pl.data[t.key]
	written := keptPasswords(old)
	for u, pw := range newPW {
		written[u] = pw
	}
	file, err := defaultsFile(t.family, t.conn, written)
	if err != nil {
		writeError(w, loginError(http.StatusConflict, err.Error()))
		return
	}
	restoreTo := old
	if !had {
		restoreTo = nil
	}
	if err := s.writeKey(ctx, pl.rv, t.key, old, had, file); err != nil {
		if errors.Is(err, errSecretConflict) || errors.Is(err, errKeyChanged) || errors.Is(err, errSecretForbidden) || errors.Is(err, errSecretMissing) {
			writeError(w, s.secretTrouble(err))
			return
		}
		// The write may have landed, or may land later. Nothing ran on the
		// database, so put the key back if it holds what this wrote.
		how := "failed"
		if noAnswer(err) {
			how = "did not answer"
		}
		msg := fmt.Sprintf("writing DBTrail's logins Secret %s (%v); nothing was run on the database.", how, err)
		if rerr := s.restoreSecret(t.key, file, restoreTo); rerr != nil {
			log.Printf("logins %s: the Secret could not be checked after a failed write: %v", t.key, rerr)
			msg += fmt.Sprintf(" The Secret key %s could not be checked or put back (%v): it may hold passwords the database does not have.", t.key, rerr)
		}
		msg += " A write that failed this way can still land: in a minute, " + strings.ToLower(replanAdvice[:1]) + replanAdvice[1:]
		writeError(w, loginError(http.StatusBadGateway, msg))
		return
	}

	// The statements get their own deadline: the answer running out of time
	// must not cut them midway.
	sqlCtx, sqlCancel := context.WithTimeout(context.WithoutCancel(ctx), sqlDeadline)
	defer sqlCancel()
	sqls := make([]string, len(stmts))
	for i, x := range stmts {
		sqls[i] = x.sql
	}
	ran, err := db.run(sqlCtx, sqls)
	if err == nil {
		p.InSecret, p.Exists = true, true
		switch p.Action {
		case actionRotate:
			p.Done = "New passwords were set and written to the Secret. Change them in DBTrail too (dbtrail server edit), or capture stops at its next connection."
		case actionComplete:
			p.Done = "What was missing of DBTrail's user was made, and the passwords set were written to the Secret."
		default:
			p.Done = "DBTrail's user was created and its password written to the Secret. Add the database to DBTrail with the command below."
		}
		log.Printf("logins %s: %d statement(s) ran (%s)", t.key, len(stmts), p.Action)
		writeJSON(w, http.StatusOK, p)
		return
	}

	failed := "COMMIT"
	if ran < len(stmts) {
		failed = sqlText([]stmt{buildStatements(t.family, p.Action, host, pgDatabase(t.conn), req.Schemas, pl.state,
			map[string]string{captureUser: passwordMask, forwardUser: passwordMask})[ran]})
	}
	reason := redactAll(err, secrets)
	msg := fmt.Sprintf("the login OpenEverest publishes for this database could not run %q: %s. The plugin does not try another account.", failed, reason)
	log.Printf("logins %s: statement %d failed: %s", t.key, ran+1, reason)

	// What the database may hold now decides what the Secret keeps: the
	// passwords of the statements that ran, and of the one in flight when
	// its outcome is unknown; the old ones for the rest.
	unknown := unknownOutcome(t.family, err)
	done := ran
	if t.family == familyPostgres {
		done = 0 // rolled back
		if unknown {
			done = len(stmts)
		}
	} else if unknown && ran < len(stmts) {
		done = ran + 1
	}
	keep, changed := keptPasswords(old), false
	for _, x := range stmts[:done] {
		if x.sets != "" {
			keep[x.sets], changed = newPW[x.sets], true
		}
	}
	switch {
	case unknown && t.family == familyPostgres:
		msg += " Whether the COMMIT applied is not known."
		if changed {
			msg += " The Secret keeps the new password, which the database may or may not have."
		}
		msg += " " + replanAdvice
	case unknown:
		if ran > 0 {
			msg += fmt.Sprintf(" The %d statement(s) before it ran.", ran)
		}
		msg += " Whether that statement was applied is not known."
		if x := stmts[min(ran, len(stmts)-1)]; ran < len(stmts) && x.sets != "" {
			msg += fmt.Sprintf(" The Secret keeps the new password of %s, which the database may or may not have.", loginName(t.family, x.sets, host))
		}
		msg += " " + replanAdvice
	case t.family == familyPostgres:
		msg += " Nothing was changed: the transaction was rolled back."
	case ran > 0:
		msg += fmt.Sprintf(" The %d statement(s) before it ran; the Secret keeps the passwords they set.", ran)
	}

	// Put the Secret back to what the database may hold, unless someone
	// else changed the key since this wrote it.
	restore := restoreTo
	if changed {
		f, ferr := defaultsFile(t.family, t.conn, keep)
		if ferr != nil {
			// Never remove the key on this: it keeps what this click wrote.
			log.Printf("logins %s: the Secret could not be rewritten: %v", t.key, ferr)
			msg += fmt.Sprintf(" The Secret key %s keeps what this click wrote (%v): it may hold a password the database does not have. %s", t.key, ferr, replanAdvice)
			writeError(w, loginError(http.StatusBadGateway, msg))
			return
		}
		restore = f
	}
	if rerr := s.restoreSecret(t.key, file, restore); rerr != nil {
		log.Printf("logins %s: the Secret could not be put back: %v", t.key, rerr)
		msg += fmt.Sprintf(" The Secret key %s could not be put back (%v): it may hold a password the database does not have. %s", t.key, rerr, replanAdvice)
	}
	writeError(w, loginError(http.StatusBadGateway, msg))
}

// restoreSecret sets key to value if it holds what this request wrote (or
// already holds value).
func (s *server) restoreSecret(key string, wrote, value []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*k8sCallTimeout)
	defer cancel()
	err := s.writeKey(ctx, "", key, wrote, true, value)
	if errors.Is(err, errKeyChanged) {
		return errors.New("the key holds neither what this click wrote nor what it should hold: someone changed it")
	}
	return err
}

// redactAll keeps every secret of a click out of a driver's message: the
// admin password, the new passwords and the verifiers.
func redactAll(err error, secrets []string) string {
	msg := err.Error()
	for _, sec := range secrets {
		if sec == "" || !strings.Contains(msg, sec) {
			continue
		}
		if len(sec) < minRedactable {
			out := "the driver's message is withheld because it could contain a password"
			if d := safeDetail(err); d != "" {
				out += " (" + d + ")"
			}
			return out
		}
		msg = strings.ReplaceAll(msg, sec, "[password]")
	}
	return msg
}

// mysqlLoginDB runs the button's statements on MySQL.
type mysqlLoginDB struct {
	db   *sql.DB
	host string
	tls  string
}

func (m *mysqlLoginDB) hosts(ctx context.Context, user string) ([]string, error) {
	rows, err := m.db.QueryContext(ctx, "SELECT host FROM mysql.user WHERE user = ? ORDER BY host", user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

func (m *mysqlLoginDB) state(ctx context.Context, schemas []string) (loginState, error) {
	var st loginState
	var err error
	if st.capHosts, err = m.hosts(ctx, captureUser); err != nil {
		return st, err
	}
	if st.fwdHosts, err = m.hosts(ctx, forwardUser); err != nil {
		return st, err
	}
	if !slices.Contains(st.capHosts, m.host) || !slices.Contains(st.fwdHosts, m.host) {
		return st, nil
	}
	// Every grant the plan makes, at the configured host.
	var n int
	if err := m.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM mysql.user WHERE user = ? AND host = ?
AND Repl_slave_priv = 'Y' AND Repl_client_priv = 'Y' AND Reload_priv = 'Y' AND Process_priv = 'Y'`, captureUser, m.host).Scan(&n); err != nil || n == 0 {
		return st, err
	}
	if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM mysql.global_grants WHERE USER = ? AND HOST = ? AND PRIV = 'BACKUP_ADMIN'", captureUser, m.host).Scan(&n); err != nil || n == 0 {
		return st, err
	}
	for _, sc := range schemas {
		db := mysqlDBPattern(sc)
		if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM mysql.db WHERE user = ? AND host = ? AND db = ? AND Select_priv = 'Y' AND Show_view_priv = 'Y'", captureUser, m.host, db).Scan(&n); err != nil || n == 0 {
			return st, err
		}
		if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM mysql.db WHERE user = ? AND host = ? AND db = ? AND Select_priv = 'Y'", forwardUser, m.host, db).Scan(&n); err != nil || n == 0 {
			return st, err
		}
	}
	st.grantsOK = true
	return st, nil
}

func (m *mysqlLoginDB) run(ctx context.Context, stmts []string) (int, error) {
	for i, st := range stmts {
		if _, err := m.db.ExecContext(ctx, st); err != nil {
			return i, err
		}
	}
	return len(stmts), nil
}

func (m *mysqlLoginDB) close() {
	m.db.Close()
	if m.tls != "" {
		mysql.DeregisterTLSConfig(m.tls)
	}
}

// pgLoginDB runs the button's statements on PostgreSQL, in one transaction.
type pgLoginDB struct{ c *pgx.Conn }

func (p *pgLoginDB) state(ctx context.Context, schemas []string) (loginState, error) {
	var st loginState
	var exists, repl, connect bool
	err := p.c.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1),
COALESCE((SELECT rolreplication FROM pg_roles WHERE rolname = $1), false),
COALESCE((SELECT has_database_privilege($1, current_database(), 'CONNECT') WHERE EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)), false)`, captureUser).Scan(&exists, &repl, &connect)
	if err != nil || !exists {
		return st, err
	}
	st.capHosts = []string{""}
	st.replication = repl
	if !repl || !connect {
		return st, nil
	}
	for _, sc := range schemas {
		var usage bool
		if err := p.c.QueryRow(ctx, "SELECT COALESCE((SELECT has_schema_privilege($1, nspname, 'USAGE') FROM pg_namespace WHERE nspname = $2), false)", captureUser, sc).Scan(&usage); err != nil || !usage {
			return st, err
		}
	}
	st.grantsOK = true
	return st, nil
}

func (p *pgLoginDB) run(ctx context.Context, stmts []string) (int, error) {
	return runInTx(ctx, p.c.Begin, stmts)
}

// runInTx runs the statements in one transaction. A COMMIT the server
// answered with an error, or pgx's ErrTxCommitRollback, rolled back; any
// other COMMIT failure is errCommit, an unknown outcome.
func runInTx(ctx context.Context, begin func(context.Context) (pgx.Tx, error), stmts []string) (int, error) {
	tx, err := begin(ctx)
	if err != nil {
		return 0, err
	}
	for i, st := range stmts {
		if _, err := tx.Exec(ctx, st); err != nil {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), probeTimeout)
			_ = tx.Rollback(rctx) // the server rolls back on its own too
			cancel()
			return i, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		var pgErr *pgconn.PgError
		if errors.Is(err, pgx.ErrTxCommitRollback) || errors.As(err, &pgErr) {
			return len(stmts), err
		}
		return len(stmts), fmt.Errorf("%w: %w", errCommit, err)
	}
	return len(stmts), nil
}

func (p *pgLoginDB) close() {
	cctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	_ = p.c.Close(cctx)
}

// openLoginDB connects as the login OpenEverest publishes, with the same
// TLS rules as the checks.
func openLoginDB(ctx context.Context, family string, conn *connection, encrypt bool, mysqlHost string) (loginDB, error) {
	switch family {
	case familyMySQL:
		dsn, tlsName, err := mysqlDSN(conn, encrypt)
		if err != nil {
			return nil, err
		}
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(1)
		if err := db.PingContext(ctx); err != nil {
			db.Close()
			if tlsName != "" {
				mysql.DeregisterTLSConfig(tlsName)
			}
			return nil, err
		}
		return &mysqlLoginDB{db: db, host: mysqlHost, tls: tlsName}, nil
	case familyPostgres:
		cfg, err := pgConfig(conn, encrypt)
		if err != nil {
			return nil, err
		}
		c, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return &pgLoginDB{c: c}, nil
	}
	return nil, errors.New("unknown database family")
}

// loginName is how the database names a login, for messages.
func loginName(family, user, host string) string {
	if family == familyMySQL {
		return fmt.Sprintf("'%s'@'%s'", user, host)
	}
	return "the role " + user
}
