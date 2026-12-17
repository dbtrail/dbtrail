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
	"net/http"
	"regexp"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
)

// The "Create DBTrail's user" button: one login for DBTrail on a database
// OpenEverest runs (and, on MySQL, the forwarding login of DBTrail's port),
// with the grants DBTrail's chart READMEs and "server add" ask for. Nothing
// else: no setting, no publication, no ALTER SYSTEM. The SQL is shown first
// with the password masked, and runs only after a confirmation that names
// that exact SQL. The passwords are made here, written to DBTrail's logins
// Secret, and never sent to the browser or the log.

const (
	captureUser = "dbtrail"
	forwardUser = "dbtrail_fwd"
	// passwordMask stands for a password in the SQL the tab shows.
	passwordMask = "<generated>"
	// scramIterations is PostgreSQL's default for SCRAM-SHA-256.
	scramIterations = 4096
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
	// Confirm is the plan's digest the user confirmed (POST only).
	Confirm string `json:"confirm"`
}

// loginPlan is what the tab shows before the click, and after it.
type loginPlan struct {
	// Key is the Secret key the logins go to: <namespace>.<instance>.
	Key    string `json:"key"`
	Secret string `json:"secret"`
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
	// Note is a caveat the tab shows with the plan.
	Note string `json:"note,omitempty"`
	// Done is set after the click: what was run.
	Done string `json:"done,omitempty"`
}

// loginDB runs the button's statements on the database.
type loginDB interface {
	// exists says whether the capture login exists.
	exists(ctx context.Context) (bool, error)
	// run executes the statements in order; ran says how many succeeded.
	run(ctx context.Context, stmts []string) (ran int, err error)
	close()
}

// loginStatements is the SQL for family, with passwords (masked when the
// passwords are passwordMask). database is PostgreSQL's database.
func loginStatements(family, mysqlHost, database string, schemas []string, rotate bool, capPW, fwdPW string) []string {
	var s []string
	switch family {
	case familyMySQL:
		cap := fmt.Sprintf("'%s'@'%s'", captureUser, mysqlHost)
		fwd := fmt.Sprintf("'%s'@'%s'", forwardUser, mysqlHost)
		if rotate {
			return []string{
				fmt.Sprintf("ALTER USER %s IDENTIFIED BY '%s'", cap, capPW),
				fmt.Sprintf("ALTER USER %s IDENTIFIED BY '%s'", fwd, fwdPW),
			}
		}
		s = append(s,
			fmt.Sprintf("CREATE USER %s IDENTIFIED BY '%s'", cap, capPW),
			fmt.Sprintf("GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO %s", cap))
		for _, sc := range schemas {
			s = append(s, fmt.Sprintf("GRANT SELECT, SHOW VIEW ON `%s`.* TO %s", sc, cap))
		}
		s = append(s, fmt.Sprintf("CREATE USER %s IDENTIFIED BY '%s'", fwd, fwdPW))
		for _, sc := range schemas {
			s = append(s, fmt.Sprintf("GRANT SELECT ON `%s`.* TO %s", sc, fwd))
		}
	case familyPostgres:
		if rotate {
			return []string{fmt.Sprintf("ALTER ROLE %s WITH PASSWORD '%s'", captureUser, capPW)}
		}
		s = append(s,
			fmt.Sprintf("CREATE ROLE %s WITH LOGIN REPLICATION PASSWORD '%s'", captureUser, capPW),
			fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", pgIdent(database), captureUser))
		for _, sc := range schemas {
			s = append(s,
				fmt.Sprintf("GRANT USAGE ON SCHEMA %s TO %s", pgIdent(sc), captureUser),
				fmt.Sprintf("GRANT SELECT ON ALL TABLES IN SCHEMA %s TO %s", pgIdent(sc), captureUser))
		}
	}
	return s
}

// planDigest binds a confirmation to the SQL the user saw.
func planDigest(key, sqlText string, rotate bool) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%v\x00%s", key, rotate, sqlText)))
	return hex.EncodeToString(sum[:16])
}

// newPassword is 32 letters and digits from crypto/rand: nothing to quote.
func newPassword() (string, error) {
	const chars = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789"
	b := make([]byte, 32)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(chars))))
		if err != nil {
			return "", err
		}
		b[i] = chars[n.Int64()]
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

// defaultsFile is the option file "dbtrail server add --defaults-file" reads.
func defaultsFile(family string, conn *connection, capPW, fwdPW string) []byte {
	port := conn.Port
	if port == "" {
		port = defaultPort(family)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "[client]\nhost=%s\nport=%s\nuser=%s\npassword=%s\n", conn.Host, port, captureUser, capPW)
	if family == familyMySQL {
		fmt.Fprintf(&b, "[dbtrail-forward]\nuser=%s\npassword=%s\n", forwardUser, fwdPW)
	}
	return []byte(b.String())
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
			"DBTrail's logins Secret %s does not exist. Turn it on in DBTrail's chart: helm upgrade %s <DBTrail's chart> -n %s --reuse-values --set openeverest.logins.enabled=true",
			s.logins.where(), s.release, s.namespace))
	case errors.Is(err, errSecretForbidden):
		return loginError(http.StatusPreconditionFailed, fmt.Sprintf(
			"the plugin may not read or change the Secret %s. Turn on dbtrail.logins.enabled in the plugin's chart, which adds that one permission.", s.logins.where()))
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

// plan builds what the tab shows: the SQL with masked passwords.
func (s *server) plan(ctx context.Context, t *loginTarget, db loginDB) (*loginPlan, map[string][]byte, error) {
	data, err := s.logins.get(ctx)
	if err != nil {
		return nil, nil, s.secretTrouble(err)
	}
	exists, err := db.exists(ctx)
	if err != nil {
		return nil, nil, loginError(http.StatusBadGateway, "whether DBTrail's user exists could not be read: "+probeFailure(err, !s.skipCAVerify, t.conn.Password))
	}
	stmts := loginStatements(t.family, s.mysqlUserHost, pgDatabase(t.conn), t.req.Schemas, t.req.Rotate, passwordMask, passwordMask)
	sqlText := strings.Join(stmts, ";\n") + ";"
	p := &loginPlan{
		Key: t.key, Secret: s.logins.where(), Exists: exists, Rotate: t.req.Rotate,
		InSecret: len(data[t.key]) > 0,
		SQL:      sqlText,
		Digest:   planDigest(t.key, sqlText, t.req.Rotate),
		Command:  registerCommand(t.family, s.namespace, s.release, s.loginsSecret, t.key, t.ref.name, pgDatabase(t.conn), t.req.Schemas),
	}
	if t.family == familyPostgres {
		p.Note = "The PostgreSQL password is sent as a SCRAM-SHA-256 verifier, not in clear text. Capture needs the primary, not a pooler: check the host in the Secret before adding the database."
	}
	return p, data, nil
}

// GET /api/logins?k8sCluster=&namespace=&instance=&schemas=a,b&rotate=1
func (s *server) handleLoginPlan(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	q := r.URL.Query()
	req := loginRequest{Rotate: q.Get("rotate") == "1"}
	for _, sc := range strings.Split(q.Get("schemas"), ",") {
		if sc = strings.TrimSpace(sc); sc != "" {
			req.Schemas = append(req.Schemas, sc)
		}
	}
	t, err := s.loginSetup(r.WithContext(ctx), req)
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
	p, _, err := s.plan(ctx, t, db)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// POST /api/logins?k8sCluster=&namespace=&instance= with a loginRequest.
func (s *server) handleLoginCreate(w http.ResponseWriter, r *http.Request) {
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
	db, err := s.openLoginDB(ctx, t.family, t.conn, s.skipCAVerify, s.mysqlUserHost)
	if err != nil {
		writeError(w, loginError(http.StatusBadGateway, probeFailure(err, !s.skipCAVerify, t.conn.Password)))
		return
	}
	defer db.close()
	p, data, err := s.plan(ctx, t, db)
	if err != nil {
		writeError(w, err)
		return
	}
	if req.Confirm == "" || req.Confirm != p.Digest {
		writeError(w, loginError(http.StatusConflict, "the SQL to run is not the SQL you confirmed (the database or the request changed): look at it again"))
		return
	}
	switch {
	case !req.Rotate && p.Exists:
		// Idempotent: an existing login is left as it is.
		p.Done = "DBTrail's user already exists on this database: nothing was changed. To give it a new password, use the rotate button."
		writeJSON(w, http.StatusOK, p)
		return
	case req.Rotate && !p.Exists:
		writeError(w, loginError(http.StatusConflict, "DBTrail's user does not exist on this database: create it first"))
		return
	}

	capPW, err := newPassword()
	if err != nil {
		writeError(w, err)
		return
	}
	fwdPW, err := newPassword()
	if err != nil {
		writeError(w, err)
		return
	}
	capSQL := capPW
	if t.family == familyPostgres {
		salt := make([]byte, 16)
		if _, err := rand.Read(salt); err != nil {
			writeError(w, err)
			return
		}
		if capSQL, err = scramVerifier(capPW, salt); err != nil {
			writeError(w, err)
			return
		}
	}
	stmts := loginStatements(t.family, s.mysqlUserHost, pgDatabase(t.conn), req.Schemas, req.Rotate, capSQL, fwdPW)

	// The Secret first: a password the database has is never one nobody
	// kept. If the SQL then fails, the Secret goes back to what it held.
	old, had := data[t.key]
	if err := s.logins.set(ctx, t.key, defaultsFile(t.family, t.conn, capPW, fwdPW)); err != nil {
		writeError(w, s.secretTrouble(err))
		return
	}
	ran, err := db.run(ctx, stmts)
	if err != nil {
		// Nothing applied (PostgreSQL rolls the transaction back; MySQL
		// failed on the first statement): the Secret goes back. Otherwise
		// a password the database now has is kept in it.
		applied := t.family == familyMySQL && ran > 0
		if !applied {
			var restore []byte
			if had {
				restore = old
			}
			if rerr := s.logins.set(context.Background(), t.key, restore); rerr != nil {
				log.Printf("logins %s: the Secret could not be put back after a failed statement: %v", t.key, rerr)
			}
		}
		masked := loginStatements(t.family, s.mysqlUserHost, pgDatabase(t.conn), req.Schemas, req.Rotate, passwordMask, passwordMask)
		failed := "COMMIT"
		if ran < len(masked) {
			failed = masked[ran]
		}
		msg := fmt.Sprintf("the login OpenEverest publishes for this database could not run %q: %s. The plugin does not try another account.",
			failed, redact(err, t.conn.Password))
		if t.family == familyPostgres {
			msg += " Nothing was changed: the transaction was rolled back."
		} else if applied {
			msg += fmt.Sprintf(" The %d statement(s) before it ran, and the password they set is in the Secret.", ran)
		}
		log.Printf("logins %s: statement %d failed: %s", t.key, ran+1, redact(err, t.conn.Password))
		writeError(w, loginError(http.StatusBadGateway, msg))
		return
	}
	p.InSecret = true
	p.Exists = true
	if req.Rotate {
		p.Done = "New passwords were set and written to the Secret. Change them in DBTrail too (dbtrail server edit), or capture stops at its next connection."
	} else {
		p.Done = "DBTrail's user was created and its password written to the Secret. Add the database to DBTrail with the command below."
	}
	log.Printf("logins %s: %d statement(s) ran (rotate %v)", t.key, len(stmts), req.Rotate)
	writeJSON(w, http.StatusOK, p)
}

// mysqlLoginDB runs the button's statements on MySQL.
type mysqlLoginDB struct {
	db   *sql.DB
	host string
	tls  string
}

func (m *mysqlLoginDB) exists(ctx context.Context) (bool, error) {
	var n int
	err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM mysql.user WHERE user = ? AND host = ?", captureUser, m.host).Scan(&n)
	return n > 0, err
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

func (p *pgLoginDB) exists(ctx context.Context) (bool, error) {
	var ok bool
	err := p.c.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", captureUser).Scan(&ok)
	return ok, err
}

func (p *pgLoginDB) run(ctx context.Context, stmts []string) (int, error) {
	tx, err := p.c.Begin(ctx)
	if err != nil {
		return 0, err
	}
	for i, st := range stmts {
		if _, err := tx.Exec(ctx, st); err != nil {
			_ = tx.Rollback(context.Background())
			// Nothing stays: the transaction is rolled back.
			return i, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return len(stmts), err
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
