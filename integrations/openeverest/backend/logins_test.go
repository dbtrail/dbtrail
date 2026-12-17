package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// fakeStore is DBTrail's logins Secret in memory, with a resourceVersion.
type fakeStore struct {
	mu        sync.Mutex
	data      map[string][]byte
	rv        int
	getErr    error
	setErr    error
	lostErr   error            // set writes, then answers with this, once
	failGetAt int              // the get call (1-based) that fails with getErr; 0: all
	ignoreRV  bool             // accept any resourceVersion, as if the API did not check
	conflicts int              // the next sets answer 409, as if another key changed
	beforeSet func(*fakeStore) // runs once, under the lock, before the next set
	gets      int
	sets      int
}

func (f *fakeStore) get(context.Context) (map[string][]byte, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets++
	if f.getErr != nil && (f.failGetAt == 0 || f.failGetAt == f.gets) {
		return nil, "", f.getErr
	}
	out := map[string][]byte{}
	for k, v := range f.data {
		out[k] = v
	}
	return out, fmt.Sprint(f.rv), nil
}

func (f *fakeStore) set(_ context.Context, rv, key string, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b := f.beforeSet; b != nil {
		f.beforeSet = nil
		b(f)
	}
	if f.setErr != nil {
		return f.setErr
	}
	if f.conflicts > 0 {
		f.conflicts--
		f.rv++ // another key changed
		return errSecretConflict
	}
	if rv != fmt.Sprint(f.rv) && !f.ignoreRV {
		return errSecretConflict
	}
	f.rv++
	f.sets++
	if value == nil {
		delete(f.data, key)
	} else {
		f.data[key] = value
	}
	if err := f.lostErr; err != nil {
		f.lostErr = nil
		return err
	}
	return nil
}

func (f *fakeStore) where() string { return "dbtrail/dbtrail-openeverest-logins" }

func (f *fakeStore) value(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return string(f.data[key])
}

// fakeLoginDB is a database whose logins change as statements run. A
// CREATE of a login that exists fails, as on a server (1396 on MySQL,
// 42710 on PostgreSQL); PostgreSQL's statements roll back on an error
// before the COMMIT.
type fakeLoginDB struct {
	mu       sync.Mutex
	capHosts []string
	fwdHosts []string
	grantsOK bool
	repl     bool
	failAt   int   // index of the statement that fails, -1 for none
	failErr  error // its error (a server error by default)
	ran      []string
	block    chan struct{} // run waits on it, when set
	lastSeen string        // the statement run was on when it failed
	onRun    func()        // called when run starts, when set
	family   string        // familyPostgres: one transaction
}

func (f *fakeLoginDB) state(context.Context, []string) (loginState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return loginState{capHosts: append([]string(nil), f.capHosts...), fwdHosts: append([]string(nil), f.fwdHosts...), grantsOK: f.grantsOK, replication: f.repl}, nil
}

var createdHost = regexp.MustCompile(`^CREATE (?:USER(?: IF NOT EXISTS)?|ROLE) '?(dbtrail(?:_fwd)?)'?(?:@'([^']*)')?`)

func (f *fakeLoginDB) run(_ context.Context, stmts []string) (int, error) {
	if f.onRun != nil {
		f.onRun()
	}
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	pg := f.family == familyPostgres
	saved := [3][]string{append([]string(nil), f.capHosts...), append([]string(nil), f.fwdHosts...), append([]string(nil), f.ran...)}
	fail := func(i int, err error) (int, error) {
		if pg && !errors.Is(err, errCommit) {
			f.capHosts, f.fwdHosts, f.ran = saved[0], saved[1], saved[2]
		}
		return i, err
	}
	for i, s := range stmts {
		if i == f.failAt {
			f.lastSeen = s
			if f.failErr != nil {
				return fail(i, f.failErr)
			}
			return fail(i, &mysql.MySQLError{Number: 1227, Message: "Access denied; you need the CREATE USER privilege"})
		}
		if m := createdHost.FindStringSubmatch(s); m != nil {
			hosts := &f.capHosts
			if m[1] == forwardUser {
				hosts = &f.fwdHosts
			}
			if slices.Contains(*hosts, m[2]) {
				if strings.Contains(s, "IF NOT EXISTS") {
					f.ran = append(f.ran, s)
					continue
				}
				f.lastSeen = s
				if pg {
					return fail(i, &pgconn.PgError{Code: "42710", Message: "role already exists"})
				}
				return fail(i, &mysql.MySQLError{Number: 1396, Message: "Operation CREATE USER failed"})
			}
			*hosts = append(*hosts, m[2])
		}
		f.ran = append(f.ran, s)
	}
	if f.failAt == len(stmts) {
		return fail(len(stmts), f.failErr)
	}
	f.grantsOK, f.repl = true, true
	return len(stmts), nil
}

func (f *fakeLoginDB) close() {}

func loginHarness(t *testing.T, provider string) (*harness, *fakeStore, *fakeLoginDB) {
	h := newHarness(t, provider)
	store := &fakeStore{data: map[string][]byte{}}
	db := &fakeLoginDB{failAt: -1, family: providerFamily(provider)}
	h.srv.logins = store
	h.srv.loginsSecret = "dbtrail-openeverest-logins"
	h.srv.release = "dbtrail"
	h.srv.namespace = "dbtrail"
	h.srv.mysqlUserHost = "10.42.%"
	h.srv.openLoginDB = func(context.Context, string, *connection, bool, string) (loginDB, error) { return db, nil }
	if providerFamily(provider) == familyPostgres {
		h.srv.family = familyPostgres
		h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "port": "5432", "username": "postgres", "password": "pg-admin-password", "database": "shop", "ca.crt": "published-ca"}
	}
	return h, store, db
}

func (h *harness) loginPlan(t *testing.T, query string) (int, loginPlan, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/logins?"+query, nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var p loginPlan
	_ = json.Unmarshal(rec.Body.Bytes(), &p)
	return rec.Code, p, rec.Body.String()
}

func (h *harness) loginRun(t *testing.T, body loginRequest) (int, loginPlan, string) {
	t.Helper()
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/logins?namespace=ns&instance=db", strings.NewReader(string(b)))
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var p loginPlan
	_ = json.Unmarshal(rec.Body.Bytes(), &p)
	return rec.Code, p, rec.Body.String()
}

// planAndRun shows the plan for schemas, then confirms it.
func (h *harness) planAndRun(t *testing.T, schemas string, rotate, unkept bool) (int, loginPlan, string) {
	t.Helper()
	q := "namespace=ns&instance=db&schemas=" + schemas
	if rotate {
		q += "&rotate=1"
	}
	if unkept {
		q += "&rotate_unkept=1"
	}
	code, p, body := h.loginPlan(t, q)
	if code != http.StatusOK {
		return code, p, body
	}
	return h.loginRun(t, loginRequest{Schemas: strings.Split(schemas, ","), Rotate: rotate, RotateUnkept: unkept, Confirm: p.Digest})
}

func TestLoginPlanMySQL(t *testing.T) {
	h, _, db := loginHarness(t, "percona-xtradb-cluster")
	code, p, body := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop,my_db")
	if code != http.StatusOK || p.Action != actionCreate {
		t.Fatalf("code %d: %s", code, body)
	}
	want := []string{
		"CREATE USER 'dbtrail'@'10.42.%' IDENTIFIED BY '<generated>'",
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'10.42.%'",
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'10.42.%'",
		"GRANT SELECT, SHOW VIEW ON `my\\_db`.* TO 'dbtrail'@'10.42.%'",
		"CREATE USER 'dbtrail_fwd'@'10.42.%' IDENTIFIED BY '<generated>'",
		"GRANT SELECT ON `shop`.* TO 'dbtrail_fwd'@'10.42.%'",
	}
	for _, w := range want {
		if !strings.Contains(p.SQL, w) {
			t.Errorf("plan lacks %q:\n%s", w, p.SQL)
		}
	}
	for _, never := range []string{"SET ", "ALTER SYSTEM", "PUBLICATION", "binlog", "PERSIST"} {
		if strings.Contains(p.SQL, never) {
			t.Errorf("plan changes a setting (%q):\n%s", never, p.SQL)
		}
	}
	if p.Key != "ns.db" || p.Exists || p.Digest == "" || len(db.ran) != 0 {
		t.Fatalf("plan: %+v, ran %v", p, db.ran)
	}
	wantCmd := `kubectl -n dbtrail get secret dbtrail-openeverest-logins -o jsonpath='{.data.ns\.db}' | base64 -d | kubectl -n dbtrail exec -i dbtrail-0 -c console -- dbtrail server add --defaults-file /dev/stdin --name db --schemas 'shop,my_db'`
	if p.Command != wantCmd {
		t.Errorf("command\n got %s\nwant %s", p.Command, wantCmd)
	}
}

func TestLoginPlanPostgres(t *testing.T) {
	h, _, _ := loginHarness(t, "provider-percona-postgresql")
	_, p, body := h.loginPlan(t, "namespace=ns&instance=db&schemas=public,sales")
	for _, w := range []string{
		"CREATE ROLE dbtrail WITH LOGIN REPLICATION PASSWORD '<generated>'",
		`GRANT CONNECT ON DATABASE "shop" TO dbtrail`,
		`GRANT USAGE ON SCHEMA "sales" TO dbtrail`,
		`GRANT SELECT ON ALL TABLES IN SCHEMA "public" TO dbtrail`,
	} {
		if !strings.Contains(p.SQL, w) {
			t.Errorf("plan lacks %q: %s", w, body)
		}
	}
	for _, never := range []string{"wal_level", "ALTER SYSTEM", "PUBLICATION", "dbtrail_fwd", "REPLICA IDENTITY"} {
		if strings.Contains(p.SQL, never) {
			t.Errorf("plan has %q: %s", never, p.SQL)
		}
	}
	if !strings.Contains(p.Command, "--flavor postgres -d shop") || !strings.Contains(strings.Join(p.Notes, " "), "tables that exist now") {
		t.Errorf("command %s, notes %v", p.Command, p.Notes)
	}
}

func TestLoginPlanRefusals(t *testing.T) {
	cases := []struct {
		name, provider, query string
		setup                 func(*harness, *fakeStore, *fakeLoginDB)
		code                  int
		says                  string
	}{
		{"no schema", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=", nil, 400, "at least one schema"},
		{"bad schema", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=sh%27op", nil, 400, "not a plain schema"},
		{"twice", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=a,a", nil, 400, "named twice"},
		{"pg upper case", "provider-percona-postgresql", "namespace=ns&instance=db&schemas=Sales", nil, 400, "not a plain schema"},
		{"other cluster", "percona-xtradb-cluster", "k8sCluster=east&namespace=ns&instance=db&schemas=shop", nil, 400, "another cluster"},
		{"no Secret", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(_ *harness, s *fakeStore, _ *fakeLoginDB) { s.getErr = errSecretMissing }, 412, "dbtrail.namespace and dbtrail.release"},
		{"Secret forbidden", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(_ *harness, s *fakeStore, _ *fakeLoginDB) { s.getErr = errSecretForbidden }, 412, "dbtrail.logins.enabled in the plugin's chart"},
		{"no read-connection", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(h *harness, _ *fakeStore, _ *fakeLoginDB) { h.ev.connStatus = http.StatusForbidden }, 403, "may not read this database's connection details"},
		{"other kind", "valkey", "namespace=ns&instance=db&schemas=shop", nil, 400, "does not record"},
		{"off", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(h *harness, _ *fakeStore, _ *fakeLoginDB) { h.srv.logins = nil }, 501, "dbtrail.logins.enabled"},
		{"no CA", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(h *harness, _ *fakeStore, _ *fakeLoginDB) { delete(h.ev.conn, "ca.crt") }, 409, "databaseTLS: encrypt"},
		{"other host", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(_ *harness, _ *fakeStore, d *fakeLoginDB) { d.capHosts = []string{"%"} }, 409, "'dbtrail'@'%'"},
		{"rotate unkept", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop&rotate=1",
			func(_ *harness, _ *fakeStore, d *fakeLoginDB) {
				d.capHosts, d.fwdHosts, d.grantsOK = []string{"10.42.%"}, []string{"10.42.%"}, true
			}, 409, "Confirm rotating logins the Secret does not hold"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, store, db := loginHarness(t, tc.provider)
			if tc.setup != nil {
				tc.setup(h, store, db)
			}
			code, _, body := h.loginPlan(t, tc.query)
			if code != tc.code || !strings.Contains(body, tc.says) {
				t.Fatalf("code %d, want %d; %s", code, tc.code, body)
			}
		})
	}
}

func between(s, a, b string) string {
	i := strings.Index(s, a)
	if i < 0 {
		return ""
	}
	s = s[i+len(a):]
	if j := strings.Index(s, b); j >= 0 {
		return s[:j]
	}
	return s
}

func TestLoginCreateMySQL(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	code, done, body := h.planAndRun(t, "shop", false, false)
	if code != http.StatusOK || !done.Exists || !done.InSecret || done.Done == "" {
		t.Fatalf("code %d: %s", code, body)
	}
	file := store.value("ns.db")
	if !strings.Contains(file, "[client]\nhost=db-haproxy.ns.svc.cluster.local\nport=3306\nuser=dbtrail\npassword=") ||
		!strings.Contains(file, "[dbtrail-forward]\nuser=dbtrail_fwd\npassword=") {
		t.Fatalf("option file:\n%s", file)
	}
	pw := keptPasswords([]byte(file))
	capPW, fwdPW := pw[captureUser], pw[forwardUser]
	if len(capPW) != 32 || len(fwdPW) != 32 || capPW == fwdPW {
		t.Fatalf("passwords %q %q", capPW, fwdPW)
	}
	if !strings.Contains(db.ran[0], "IDENTIFIED BY '"+capPW+"'") || strings.Contains(strings.Join(db.ran, ";"), passwordMask) {
		t.Fatalf("ran %v", db.ran)
	}
	if strings.Contains(body, capPW) || strings.Contains(body, fwdPW) {
		t.Fatalf("a password reached the answer: %s", body)
	}
}

func TestLoginCreatePostgresSendsAVerifier(t *testing.T) {
	h, store, db := loginHarness(t, "provider-percona-postgresql")
	code, _, body := h.planAndRun(t, "public", false, false)
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	pw := keptPasswords([]byte(store.value("ns.db")))[captureUser]
	if pw == "" || strings.Contains(db.ran[0], pw) || !strings.Contains(db.ran[0], "PASSWORD 'SCRAM-SHA-256$4096:") {
		t.Fatalf("the password went to the server: %q", db.ran[0])
	}
	if strings.Contains(store.value("ns.db"), "dbtrail-forward") {
		t.Error("PostgreSQL got a forwarding login")
	}
}

func TestLoginCreateIdempotent(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.capHosts, db.fwdHosts, db.grantsOK = []string{"10.42.%"}, []string{"10.42.%"}, true
	const held = "[client]\nuser=dbtrail\npassword=old-capture\n[dbtrail-forward]\nuser=dbtrail_fwd\npassword=old-forward\n"
	store.data["ns.db"] = []byte(held)
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	if p.Action != actionNothing || p.SQL != "" || !p.InSecret {
		t.Fatalf("plan: %+v", p)
	}
	code, done, _ := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	if code != http.StatusOK || !strings.Contains(done.Done, "nothing was changed") || len(db.ran) != 0 || store.sets != 0 || store.value("ns.db") != held {
		t.Fatalf("code %d %+v, ran %v, sets %d", code, done, db.ran, store.sets)
	}
}

// A user an earlier click left half made: only what is missing is made,
// and the password already in the Secret is kept for the login that exists.
func TestLoginCompletePartialMySQL(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.capHosts = []string{"10.42.%"}
	store.data["ns.db"] = []byte("[client]\nhost=h\nport=3306\nuser=dbtrail\npassword=kept-capture-password-0123456789\n")
	_, p, body := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	if p.Action != actionComplete || strings.Contains(p.SQL, "CREATE USER IF NOT EXISTS 'dbtrail'@") ||
		!strings.Contains(p.SQL, "CREATE USER IF NOT EXISTS 'dbtrail_fwd'@'10.42.%'") || !strings.Contains(p.SQL, "GRANT SELECT, SHOW VIEW ON `shop`.*") {
		t.Fatalf("plan: %s", body)
	}
	code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	pw := keptPasswords([]byte(store.value("ns.db")))
	if code != http.StatusOK || pw[captureUser] != "kept-capture-password-0123456789" || len(pw[forwardUser]) != 32 {
		t.Fatalf("%d %s; Secret %v", code, body, pw)
	}
	if _, p2, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop"); p2.Action != actionNothing {
		t.Fatalf("after completing: %+v", p2)
	}
}

func TestLoginRotate(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	if code, _, body := h.planAndRun(t, "shop", true, false); code != http.StatusConflict || !strings.Contains(body, "create it first") {
		t.Fatalf("rotate a missing user: %d %s", code, body)
	}
	db.capHosts, db.fwdHosts, db.grantsOK = []string{"10.42.%"}, []string{"10.42.%"}, true
	store.data["ns.db"] = []byte("[client]\nuser=dbtrail\npassword=old-capture\n[dbtrail-forward]\nuser=dbtrail_fwd\npassword=old-forward\n")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop&rotate=1")
	if !strings.HasPrefix(p.SQL, "ALTER USER 'dbtrail'@'10.42.%' IDENTIFIED BY '<generated>'") || !strings.Contains(strings.Join(p.Notes, " "), "dbtrail server edit") {
		t.Fatalf("rotation plan, warned before the click: %+v", p)
	}
	// The digest of the create plan does not run a rotation.
	_, create, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	if code, _, _ := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Rotate: true, Confirm: create.Digest}); code != http.StatusConflict {
		t.Fatalf("rotation with the create digest: %d", code)
	}
	code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Rotate: true, Confirm: p.Digest})
	pw := keptPasswords([]byte(store.value("ns.db")))
	if code != http.StatusOK || pw[captureUser] == "old-capture" || pw[forwardUser] == "old-forward" || len(db.ran) != 2 {
		t.Fatalf("rotate: %d %s, ran %v", code, body, db.ran)
	}
}

func TestLoginRotateUnkept(t *testing.T) {
	h, store, db := loginHarness(t, "provider-percona-postgresql")
	db.capHosts, db.grantsOK, db.repl = []string{""}, true, true
	code, _, body := h.planAndRun(t, "public", true, true)
	if code != http.StatusOK || len(keptPasswords([]byte(store.value("ns.db")))[captureUser]) != 32 {
		t.Fatalf("%d %s", code, body)
	}
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=public&rotate=1")
	if !strings.Contains(strings.Join(p.Notes, " "), "keeps open sessions") {
		t.Errorf("notes: %v", p.Notes)
	}
}

// Half a MySQL rotation: the Secret holds the new password of the login
// that changed and the old one of the login that did not.
func TestLoginRotatePartialMySQL(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.capHosts, db.fwdHosts, db.grantsOK = []string{"10.42.%"}, []string{"10.42.%"}, true
	store.data["ns.db"] = []byte("[client]\nuser=dbtrail\npassword=old-capture\n[dbtrail-forward]\nuser=dbtrail_fwd\npassword=old-forward\n")
	db.failAt = 1
	code, _, body := h.planAndRun(t, "shop", true, false)
	pw := keptPasswords([]byte(store.value("ns.db")))
	if code != http.StatusBadGateway || pw[captureUser] == "old-capture" || len(pw[captureUser]) != 32 || pw[forwardUser] != "old-forward" {
		t.Fatalf("%d %s; Secret %v", code, body, pw)
	}
}

func TestLoginConfirmMustMatch(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	for _, req := range []loginRequest{
		// No confirmation, another one, and other SQL than the plan shown.
		{Schemas: []string{"shop"}},
		{Schemas: []string{"shop"}, Confirm: "0123"},
		{Schemas: []string{"shop", "more"}, Confirm: p.Digest},
	} {
		if code, _, body := h.loginRun(t, req); code != http.StatusConflict || !strings.Contains(body, "not the SQL you confirmed") {
			t.Fatalf("%+v: %d %s", req, code, body)
		}
	}
	// Another host or port than the plan saw.
	h.ev.conn["port"] = "3307"
	if code, _, _ := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest}); code != http.StatusConflict {
		t.Fatalf("another port: %d", code)
	}
	if len(db.ran) != 0 || store.sets != 0 {
		t.Fatalf("ran %v, sets %d", db.ran, store.sets)
	}
}

// After a failure the Secret holds, for each login, the password the
// database may have: the new one for statements that ran (and for the one
// in flight when its outcome is unknown), the old one for the rest.
func TestLoginFailures(t *testing.T) {
	timeout := fmt.Errorf("write: %w", context.DeadlineExceeded)
	commit := fmt.Errorf("%w: %w", errCommit, errors.New("connection reset"))
	pgDenied := &pgconn.PgError{Code: "42501", Message: "permission denied to create role"}
	const both = "[client]\nuser=dbtrail\npassword=old-capture\n[dbtrail-forward]\nuser=dbtrail_fwd\npassword=old-forward\n"
	cases := []struct {
		name, provider string
		rotate         bool
		failAt         int
		failErr        error
		held           string // in the Secret before
		capture, fwd   string // what the Secret ends with: new, old or none
		says           string
	}{
		{"mysql refused first", "percona-xtradb-cluster", false, 0, nil, "", "none", "none", "does not try another account"},
		{"mysql timeout first", "percona-xtradb-cluster", false, 0, timeout, "", "new", "none", "The Secret keeps the new password of 'dbtrail'@'10.42.%'"},
		{"mysql broken packet first", "percona-xtradb-cluster", false, 0, mysql.ErrPktSync, "", "new", "none", "is not known"},
		{"mysql refused later", "percona-xtradb-cluster", false, 2, nil, "", "new", "none", "2 statement(s) before it ran"},
		{"mysql timeout on the forward login", "percona-xtradb-cluster", false, 3, timeout, "", "new", "new", "The 3 statement(s) before it ran. Whether that statement was applied is not known. The Secret keeps the new password of 'dbtrail_fwd'@'10.42.%'"},
		{"mysql rotation timeout first", "percona-xtradb-cluster", true, 0, timeout, both, "new", "old", "is not known"},
		{"mysql rotation refused second", "percona-xtradb-cluster", true, 1, nil, both, "new", "old", "1 statement(s) before it ran"},
		{"pg refused", "provider-percona-postgresql", false, 1, pgDenied, "", "none", "none", "rolled back"},
		{"pg connection lost before COMMIT", "provider-percona-postgresql", false, 2, timeout, "", "none", "none", "rolled back"},
		{"pg rotation refused", "provider-percona-postgresql", true, 0, pgDenied, both, "old", "old", "rolled back"},
		{"pg commit unknown", "provider-percona-postgresql", false, 4, commit, "", "new", "none", "Whether the COMMIT applied is not known"},
		{"pg commit rolled back", "provider-percona-postgresql", false, 4, pgx.ErrTxCommitRollback, "", "none", "none", "rolled back"},
		{"pg commit answered by the server", "provider-percona-postgresql", false, 4, fmt.Errorf("%w: %w", errCommit, &pgconn.PgError{Code: "40001"}), "", "none", "none", "rolled back"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, store, db := loginHarness(t, tc.provider)
			pg := tc.provider == "provider-percona-postgresql"
			if tc.rotate {
				db.capHosts, db.fwdHosts, db.grantsOK, db.repl = []string{"10.42.%"}, []string{"10.42.%"}, true, true
				if pg {
					db.capHosts, db.fwdHosts = []string{""}, nil
				}
			}
			db.failAt, db.failErr = tc.failAt, tc.failErr
			if tc.held != "" {
				store.data["ns.db"] = []byte(tc.held)
			}
			schemas := "shop"
			if pg {
				schemas = "public"
			}
			code, _, body := h.planAndRun(t, schemas, tc.rotate, false)
			if code != http.StatusBadGateway || !strings.Contains(body, tc.says) {
				t.Fatalf("%d %s", code, body)
			}
			got := keptPasswords([]byte(store.value("ns.db")))
			state := func(pw string) string {
				switch {
				case pw == "":
					return "none"
				case strings.HasPrefix(pw, "old-"):
					return "old"
				case len(pw) == 32:
					return "new"
				}
				return "?" + pw
			}
			if c, f := state(got[captureUser]), state(got[forwardUser]); c != tc.capture || f != tc.fwd {
				t.Fatalf("Secret after the failure: capture %s, forward %s; want %s, %s\n%s", c, f, tc.capture, tc.fwd, store.value("ns.db"))
			}
			if tc.held == "" && tc.capture == "none" && tc.fwd == "none" && store.value("ns.db") != "" {
				t.Fatalf("a key nobody had is left: %q", store.value("ns.db"))
			}
		})
	}
}

// The answer to the Secret write is lost although the write landed:
// nothing runs, and the key goes back to what it held.
func TestLoginSecretWriteLost(t *testing.T) {
	for _, held := range []string{"", "[client]\nuser=dbtrail\npassword=old-capture\n"} {
		h, store, db := loginHarness(t, "percona-xtradb-cluster")
		if held != "" {
			store.data["ns.db"] = []byte(held)
		}
		store.lostErr = fmt.Errorf("patch: %w", context.DeadlineExceeded)
		code, _, body := h.planAndRun(t, "shop", false, false)
		if code != http.StatusBadGateway || !strings.Contains(body, "did not answer") || !strings.Contains(body, "can still land") || strings.Contains(body, "could not be checked") || len(db.ran) != 0 || store.value("ns.db") != held {
			t.Fatalf("held %q: %d %s; ran %v; Secret %q", held, code, body, db.ran, store.value("ns.db"))
		}
	}
	// And when the Secret cannot be read back, the answer says so.
	h, store, _ := loginHarness(t, "percona-xtradb-cluster")
	store.lostErr = errors.New("connection reset")
	store.getErr, store.failGetAt = errors.New("api down"), 3
	if code, _, body := h.planAndRun(t, "shop", false, false); code != http.StatusBadGateway || !strings.Contains(body, "writing DBTrail's logins Secret failed (connection reset)") || !strings.Contains(body, "The Secret key ns.db could not be checked or put back") || !strings.Contains(body, "can still land") {
		t.Fatalf("%d %s", code, body)
	}
}

// The driver may echo the statement: no password of the click gets through.
func TestLoginErrorRedactsNewPasswords(t *testing.T) {
	for _, tc := range []struct{ provider, schemas string }{
		{"percona-xtradb-cluster", "shop"}, {"provider-percona-postgresql", "public"},
	} {
		h, _, db := loginHarness(t, tc.provider)
		db.failAt = 0
		db.failErr = errEcho{db: db}
		code, _, body := h.planAndRun(t, tc.schemas, false, false)
		secret := between(db.lastSeen, "BY '", "'") + between(db.lastSeen, "PASSWORD '", "'")
		if code != http.StatusBadGateway || len(secret) < 32 || strings.Contains(body, secret) || !strings.Contains(body, "[password]") {
			t.Fatalf("%s: %d %s (secret %q)", tc.provider, code, body, secret)
		}
	}
}

// errEcho is a driver error that repeats the statement it failed on.
type errEcho struct{ db *fakeLoginDB }

func (e errEcho) Error() string { return "syntax error near: " + e.db.lastSeen }

func TestLoginRestoreFails(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.failAt = 0
	// The plan's get, the click's get, then the restore's get fails.
	store.getErr, store.failGetAt = errors.New("api down"), 3
	code, _, body := h.planAndRun(t, "shop", false, false)
	if code != http.StatusBadGateway || !strings.Contains(body, "The Secret key ns.db could not be put back") || !strings.Contains(body, "whether to create DBTrail's user or rotate") {
		t.Fatalf("%d %s", code, body)
	}
}

func TestLoginSecretChangedMeanwhile(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	store.setErr = errSecretConflict
	code, _, body := h.planAndRun(t, "shop", false, false)
	if code != http.StatusConflict || len(db.ran) != 0 {
		t.Fatalf("%d %s, ran %v", code, body, db.ran)
	}
}

// A second click while one runs on the same database is refused at once,
// whatever the Secret's resourceVersion says (ignoreRV: the lock alone).
// The Secret ends with the password that ran.
func TestLoginConcurrentClicks(t *testing.T) {
	for _, ignoreRV := range []bool{false, true} {
		h, store, db := loginHarness(t, "percona-xtradb-cluster")
		store.ignoreRV = ignoreRV
		_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
		started := make(chan struct{})
		var once sync.Once
		db.onRun = func() { once.Do(func() { close(started) }) }
		db.block = make(chan struct{})
		first := make(chan int, 1)
		go func() {
			code, _, _ := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
			first <- code
		}()
		<-started // the first click holds the database, its statements waiting
		type answer struct {
			code int
			body string
		}
		second := make(chan answer, 1)
		go func() {
			code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
			second <- answer{code, body}
		}()
		var code int
		var body string
		select {
		case a := <-second:
			code, body = a.code, a.body
		case <-time.After(5 * time.Second):
			close(db.block)
			t.Fatalf("ignoreRV %v: the second click waited for the first instead of being refused", ignoreRV)
		}
		if code != http.StatusConflict || !strings.Contains(body, "another click on this database is running") {
			t.Fatalf("ignoreRV %v: second click %d %s", ignoreRV, code, body)
		}
		select {
		case c := <-first:
			t.Fatalf("ignoreRV %v: the first click ended (%d) before its statements were let go", ignoreRV, c)
		default:
		}
		close(db.block)
		if c := <-first; c != http.StatusOK {
			t.Fatalf("ignoreRV %v: first click %d", ignoreRV, c)
		}
		pw := keptPasswords([]byte(store.value("ns.db")))[captureUser]
		if len(db.ran) == 0 || pw == "" || !strings.Contains(db.ran[0], "'"+pw+"'") || store.sets != 1 {
			t.Fatalf("ignoreRV %v: ran %v, Secret writes %d", ignoreRV, db.ran, store.sets)
		}
		// Once it is done, the next click is let in (and finds nothing to do).
		if code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest}); code != http.StatusConflict || !strings.Contains(body, "not the SQL you confirmed") {
			t.Fatalf("ignoreRV %v: a later click with the old plan: %d %s", ignoreRV, code, body)
		}
	}
}

func TestNewPassword(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		p, err := newPassword()
		if err != nil || len(p) != 32 || seen[p] || strings.ContainsAny(p, `'"\%_ `+"`$") {
			t.Fatalf("%q %v", p, err)
		}
		if !strings.ContainsAny(p, "ABCDEFGHJKLMNPQRSTUVWXYZ") || !strings.ContainsAny(p, "abcdefghijkmnopqrstuvwxyz") ||
			!strings.ContainsAny(p, "23456789") || !strings.ContainsAny(p, "-.") {
			t.Fatalf("%q lacks a class validate_password asks for", p)
		}
		seen[p] = true
	}
}

// RFC 7677's example: the verifier for "pencil" lets the server check that
// exchange's client proof and produce its server signature.
func TestScramVerifierRFC7677(t *testing.T) {
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	v, err := scramVerifier("pencil", salt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(v, "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$") {
		t.Fatalf("verifier: %s", v)
	}
	keys := strings.Split(strings.SplitN(v, "$", 3)[2], ":")
	stored, _ := base64.StdEncoding.DecodeString(keys[0])
	serverKey, _ := base64.StdEncoding.DecodeString(keys[1])
	auth := "n=user,r=rOprNGfwEbeRWgbNEkqO," +
		"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096," +
		"c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
	mac := func(key []byte, msg string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(msg))
		return h.Sum(nil)
	}
	if got := base64.StdEncoding.EncodeToString(mac(serverKey, auth)); got != "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=" {
		t.Errorf("server signature %s", got)
	}
	proof, _ := base64.StdEncoding.DecodeString("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
	sig := mac(stored, auth)
	clientKey := make([]byte, len(proof))
	for i := range proof {
		clientKey[i] = proof[i] ^ sig[i]
	}
	if sum := sha256.Sum256(clientKey); string(sum[:]) != string(stored) {
		t.Error("the client proof does not check against the StoredKey")
	}
}

func TestDefaultsFileRefusesControlCharacters(t *testing.T) {
	if _, err := defaultsFile(familyMySQL, &connection{Host: "db\npassword=x"}, nil); err == nil {
		t.Error("a host with a newline accepted")
	}
	f, err := defaultsFile(familyPostgres, &connection{Host: "db", Port: "5433"}, map[string]string{captureUser: "p"})
	if err != nil || string(f) != "[client]\nhost=db\nport=5433\nuser=dbtrail\npassword=p\n" {
		t.Fatalf("%q %v", f, err)
	}
}

func TestConfigLogins(t *testing.T) {
	var got [2]string
	store := func(ns, name string) (secretStore, error) { got = [2]string{ns, name}; return &fakeStore{}, nil }
	t.Setenv("DBTRAIL_LOGINS", "true")
	t.Setenv("DBTRAIL_MYSQL_USER_HOST", "")
	s := &server{dbtrail: newDBTrailClient("http://x", "admin", "pw"), namespace: "dbtrail", release: "dbtrail"}
	if err := configLogins(s, store); err != nil || s.logins == nil || got != [2]string{"dbtrail", "dbtrail-openeverest-logins"} || s.mysqlUserHost != "%" {
		t.Fatalf("%v %+v %v", err, s, got)
	}
	if err := configLogins(&server{dbtrail: s.dbtrail, release: "dbtrail"}, store); err == nil {
		t.Error("no namespace accepted")
	}
	if err := configLogins(&server{dbtrail: s.dbtrail, namespace: "x", release: "Not_A_Name"}, store); err == nil {
		t.Error("a release that is not a Kubernetes name accepted")
	}
	t.Setenv("DBTRAIL_MYSQL_USER_HOST", "x' OR 1")
	if err := configLogins(&server{dbtrail: s.dbtrail, namespace: "dbtrail", release: "dbtrail"}, store); err == nil || !strings.Contains(err.Error(), "MYSQL_USER_HOST") {
		t.Error("a quoted MySQL host accepted")
	}
	t.Setenv("DBTRAIL_LOGINS", "")
	t.Setenv("DBTRAIL_MYSQL_USER_HOST", "")
	s2 := &server{}
	if err := configLogins(s2, store); err != nil || s2.logins != nil {
		t.Fatalf("off: %v %+v", err, s2)
	}
}

// Someone else writes the key between this click's write and its restore:
// the restore leaves their value alone and says so.
func TestLoginRestoreKeepsAnotherWriter(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.failAt = 0
	db.onRun = func() {
		store.mu.Lock()
		store.data["ns.db"] = []byte("another writer")
		store.rv++
		store.mu.Unlock()
	}
	code, _, body := h.planAndRun(t, "shop", false, false)
	if code != http.StatusBadGateway || store.value("ns.db") != "another writer" || !strings.Contains(body, "someone changed it") {
		t.Fatalf("%d %s; Secret %q", code, body, store.value("ns.db"))
	}
}

// A login that exists with no password in the Secret was made elsewhere:
// "complete" would give someone else's account REPLICATION and the rest.
func TestLoginCompleteRefusesForeignLogin(t *testing.T) {
	cases := []struct {
		name, provider, schemas, held, says string
		setup                               func(*fakeLoginDB)
	}{
		{"mysql capture, empty Secret", "percona-xtradb-cluster", "shop", "", "'dbtrail'@'10.42.%' already exists",
			func(d *fakeLoginDB) { d.capHosts = []string{"10.42.%"} }},
		{"mysql forward only", "percona-xtradb-cluster", "shop", "", "'dbtrail_fwd'@'10.42.%' already exists",
			func(d *fakeLoginDB) { d.fwdHosts = []string{"10.42.%"} }},
		{"mysql forward not kept", "percona-xtradb-cluster", "shop",
			"[client]\nuser=dbtrail\npassword=kept-capture-password-0123456789\n[dbtrail-forward]\nuser=dbtrail_fwd\n", "'dbtrail_fwd'@'10.42.%' already exists",
			func(d *fakeLoginDB) { d.capHosts, d.fwdHosts = []string{"10.42.%"}, []string{"10.42.%"} }},
		{"pg role, empty Secret", "provider-percona-postgresql", "public", "", "the role dbtrail already exists",
			func(d *fakeLoginDB) { d.capHosts = []string{""} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, store, db := loginHarness(t, tc.provider)
			tc.setup(db)
			if tc.held != "" {
				store.data["ns.db"] = []byte(tc.held)
			}
			code, _, body := h.planAndRun(t, tc.schemas, false, false)
			if code != http.StatusConflict || !strings.Contains(body, tc.says) || !strings.Contains(body, "made elsewhere") || len(db.ran) != 0 || store.sets != 0 {
				t.Fatalf("%d %s; ran %v, sets %d", code, body, db.ran, store.sets)
			}
		})
	}
}

// The errors a click can end with, in the shapes the drivers return them.
func TestUnknownOutcome(t *testing.T) {
	opErr := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	for _, tc := range []struct {
		name, family string
		err          error
		unknown      bool
	}{
		{"mysql server answer", familyMySQL, &mysql.MySQLError{Number: 1396, Message: "Operation CREATE USER failed"}, false},
		{"mysql wrapped server answer", familyMySQL, fmt.Errorf("exec: %w", &mysql.MySQLError{Number: 1227}), false},
		{"mysql invalid connection", familyMySQL, mysql.ErrInvalidConn, true},
		{"mysql packet sync", familyMySQL, mysql.ErrPktSync, true},
		{"mysql packet sync mul", familyMySQL, mysql.ErrPktSyncMul, true},
		{"mysql malformed packet", familyMySQL, mysql.ErrMalformPkt, true},
		{"mysql net error", familyMySQL, opErr, true},
		{"mysql deadline", familyMySQL, context.DeadlineExceeded, true},
		{"mysql anything else", familyMySQL, errors.New("something new"), true},
		{"pg error before COMMIT", familyPostgres, &pgconn.PgError{Code: "42501"}, false},
		{"pg net error before COMMIT", familyPostgres, opErr, false},
		{"pg COMMIT lost", familyPostgres, fmt.Errorf("%w: %w", errCommit, opErr), true},
		{"pg COMMIT answered", familyPostgres, fmt.Errorf("%w: %w", errCommit, &pgconn.PgError{Code: "40001"}), false},
		{"pg COMMIT rolled back", familyPostgres, pgx.ErrTxCommitRollback, false},
	} {
		if got := unknownOutcome(tc.family, tc.err); got != tc.unknown {
			t.Errorf("%s: unknown %v, want %v", tc.name, got, tc.unknown)
		}
	}
}

// fakeTx is the part of a pgx transaction runInTx uses.
type fakeTx struct {
	pgx.Tx
	failAt     int
	execErr    error
	commitErr  error
	execs      int
	rolledBack bool
	rollbackOK bool // the rollback had a live context with a deadline
}

func (f *fakeTx) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	if f.execs == f.failAt {
		return pgconn.CommandTag{}, f.execErr
	}
	f.execs++
	return pgconn.CommandTag{}, nil
}

func (f *fakeTx) Commit(context.Context) error { return f.commitErr }

func (f *fakeTx) Rollback(ctx context.Context) error {
	_, hasDeadline := ctx.Deadline()
	f.rolledBack, f.rollbackOK = true, hasDeadline && ctx.Err() == nil
	return nil
}

func TestRunInTx(t *testing.T) {
	stmts := []string{"a", "b", "c"}
	opErr := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	for _, tc := range []struct {
		name    string
		tx      *fakeTx
		ran     int
		unknown bool
		failed  bool
	}{
		{"all ran", &fakeTx{failAt: -1}, 3, false, false},
		{"statement refused", &fakeTx{failAt: 1, execErr: &pgconn.PgError{Code: "42501"}}, 1, false, true},
		{"COMMIT lost", &fakeTx{failAt: -1, commitErr: opErr}, 3, true, true},
		{"COMMIT answered", &fakeTx{failAt: -1, commitErr: &pgconn.PgError{Code: "40001"}}, 3, false, true},
		{"COMMIT rolled back", &fakeTx{failAt: -1, commitErr: pgx.ErrTxCommitRollback}, 3, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A cancelled click: the rollback still gets its own deadline.
			ctx, cancel := context.WithCancel(context.Background())
			if tc.tx.execErr != nil {
				cancel()
			}
			defer cancel()
			ran, err := runInTx(ctx, func(context.Context) (pgx.Tx, error) { return tc.tx, nil }, stmts)
			if ran != tc.ran || (err != nil) != tc.failed || (err != nil && unknownOutcome(familyPostgres, err) != tc.unknown) {
				t.Fatalf("ran %d, err %v (unknown %v)", ran, err, err != nil && unknownOutcome(familyPostgres, err))
			}
			if tc.tx.execErr != nil && (!tc.tx.rolledBack || !tc.tx.rollbackOK) {
				t.Fatalf("rollback: called %v, with a live deadline %v", tc.tx.rolledBack, tc.tx.rollbackOK)
			}
		})
	}
	if _, err := runInTx(context.Background(), func(context.Context) (pgx.Tx, error) { return nil, opErr }, stmts); unknownOutcome(familyPostgres, err) {
		t.Error("a BEGIN that failed is unknown")
	}
}

// deadlineWriter records the write deadline the handler sets.
type deadlineWriter struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (d *deadlineWriter) SetWriteDeadline(t time.Time) error { d.deadline = t; return nil }

func TestLoginWriteDeadline(t *testing.T) {
	h, _, _ := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	b, _ := json.Marshal(loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	req := httptest.NewRequest(http.MethodPost, "/api/logins?namespace=ns&instance=db", strings.NewReader(string(b)))
	req.Header.Set("Authorization", "Bearer tok")
	w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
	start := time.Now()
	newMux(h.srv).ServeHTTP(w, req)
	if w.Code != http.StatusOK || w.deadline.Before(start.Add(createDeadline-time.Second)) || w.deadline.After(time.Now().Add(createDeadline)) {
		t.Fatalf("code %d, deadline %v after the start (want about %v)", w.Code, w.deadline.Sub(start), createDeadline)
	}
	if createDeadline < statusDeadline+sqlDeadline+2*k8sCallTimeout || shutdownGrace <= createDeadline || shutdownGrace >= 60*time.Second {
		t.Fatalf("createDeadline %v, shutdownGrace %v: a click must fit both, and the chart's 60s grace must outlast them", createDeadline, shutdownGrace)
	}
}

// The Secret's resourceVersion moves when any key changes: a conflict is
// checked again on this database's key.
func TestLoginSecretConflictRetried(t *testing.T) {
	// Another key changed between the plan and the click.
	h, store, _ := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	store.conflicts = 1
	if code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest}); code != http.StatusOK || len(keptPasswords([]byte(store.value("ns.db")))[captureUser]) != 32 {
		t.Fatalf("%d %s", code, body)
	}
	// This database's key changed: refused.
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ = h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	store.beforeSet = func(f *fakeStore) { f.data["ns.db"], f.rv = []byte("[client]\nuser=dbtrail\n"), f.rv+1 }
	if code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest}); code != http.StatusConflict || !strings.Contains(body, "changed while this ran") || len(db.ran) != 0 {
		t.Fatalf("%d %s", code, body)
	}
	// Two conflicts while putting the key back after a failure: it is put back.
	h, store, db = loginHarness(t, "percona-xtradb-cluster")
	db.failAt = 0
	db.onRun = func() { store.mu.Lock(); store.conflicts = 2; store.mu.Unlock() }
	if code, _, body := h.planAndRun(t, "shop", false, false); code != http.StatusBadGateway || strings.Contains(body, "could not be put back") || store.value("ns.db") != "" {
		t.Fatalf("%d %s; Secret %q", code, body, store.value("ns.db"))
	}
	// Conflicts every time: it says so.
	h, store, db = loginHarness(t, "percona-xtradb-cluster")
	db.failAt = 0
	db.onRun = func() { store.mu.Lock(); store.conflicts = 3; store.mu.Unlock() }
	if code, _, body := h.planAndRun(t, "shop", false, false); code != http.StatusBadGateway || !strings.Contains(body, "could not be put back") {
		t.Fatalf("%d %s", code, body)
	}
}

// A PostgreSQL "complete" sets no password: an unknown COMMIT does not
// claim one is kept, and the Secret is left as it was.
func TestLoginPGCompleteUnknown(t *testing.T) {
	h, store, db := loginHarness(t, "provider-percona-postgresql")
	const held = "[client]\nuser=dbtrail\npassword=kept-capture-password-0123456789\n"
	store.data["ns.db"] = []byte(held)
	db.capHosts = []string{""}
	db.failAt, db.failErr = 4, fmt.Errorf("%w: %w", errCommit, errors.New("connection reset"))
	code, p, body := h.planAndRun(t, "public", false, false)
	if code != http.StatusBadGateway || !strings.Contains(body, "Whether the COMMIT applied is not known") || strings.Contains(body, "keeps the new password") || store.value("ns.db") != held {
		t.Fatalf("%d %+v %s; Secret %q", code, p, body, store.value("ns.db"))
	}
}
