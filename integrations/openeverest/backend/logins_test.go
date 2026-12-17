package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// fakeStore is DBTrail's logins Secret in memory.
type fakeStore struct {
	mu      sync.Mutex
	data    map[string][]byte
	getErr  error
	setErr  error
	sets    int
	removed []string
}

func (f *fakeStore) get(context.Context) (map[string][]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	out := map[string][]byte{}
	for k, v := range f.data {
		out[k] = v
	}
	return out, nil
}

func (f *fakeStore) set(_ context.Context, key string, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.setErr != nil {
		return f.setErr
	}
	f.sets++
	if value == nil {
		delete(f.data, key)
		f.removed = append(f.removed, key)
		return nil
	}
	f.data[key] = value
	return nil
}

func (f *fakeStore) where() string { return "dbtrail/dbtrail-openeverest-logins" }

// fakeLoginDB records the statements it runs.
type fakeLoginDB struct {
	exist  bool
	failAt int // index of the statement that fails, -1 for none
	ran    []string
	closed bool
}

func (f *fakeLoginDB) exists(context.Context) (bool, error) { return f.exist, nil }

func (f *fakeLoginDB) run(_ context.Context, stmts []string) (int, error) {
	for i, s := range stmts {
		if i == f.failAt {
			return i, errors.New("Error 1227: Access denied; you need (at least one of) the CREATE USER privilege(s)")
		}
		f.ran = append(f.ran, s)
	}
	return len(stmts), nil
}

func (f *fakeLoginDB) close() { f.closed = true }

func loginHarness(t *testing.T, provider string) (*harness, *fakeStore, *fakeLoginDB) {
	h := newHarness(t, provider)
	store := &fakeStore{data: map[string][]byte{}}
	db := &fakeLoginDB{failAt: -1}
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

func TestLoginPlanMySQL(t *testing.T) {
	h, _, db := loginHarness(t, "percona-xtradb-cluster")
	code, p, body := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop,billing")
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	want := []string{
		"CREATE USER 'dbtrail'@'10.42.%' IDENTIFIED BY '<generated>'",
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'10.42.%'",
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'10.42.%'",
		"GRANT SELECT, SHOW VIEW ON `billing`.* TO 'dbtrail'@'10.42.%'",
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
	wantCmd := `kubectl -n dbtrail get secret dbtrail-openeverest-logins -o jsonpath='{.data.ns\.db}' | base64 -d | kubectl -n dbtrail exec -i dbtrail-0 -c console -- dbtrail server add --defaults-file /dev/stdin --name db --schemas 'shop,billing'`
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
	if !strings.Contains(p.Command, "--flavor postgres -d shop") {
		t.Errorf("command: %s", p.Command)
	}
}

func TestLoginPlanRefusals(t *testing.T) {
	cases := []struct {
		name, provider, query string
		setup                 func(*harness, *fakeStore)
		code                  int
		says                  string
	}{
		{"no schema", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=", nil, 400, "at least one schema"},
		{"bad schema", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=sh%27op", nil, 400, "not a plain schema"},
		{"twice", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=a,a", nil, 400, "named twice"},
		{"pg upper case", "provider-percona-postgresql", "namespace=ns&instance=db&schemas=Sales", nil, 400, "not a plain schema"},
		{"no Secret", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(_ *harness, s *fakeStore) { s.getErr = errSecretMissing }, 412, "--set openeverest.logins.enabled=true"},
		{"Secret forbidden", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(_ *harness, s *fakeStore) { s.getErr = errSecretForbidden }, 412, "dbtrail.logins.enabled in the plugin's chart"},
		{"no read-connection", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(h *harness, _ *fakeStore) { h.ev.connStatus = http.StatusForbidden }, 403, "may not read this database's connection details"},
		{"other kind", "valkey", "namespace=ns&instance=db&schemas=shop", nil, 400, "does not record"},
		{"off", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(h *harness, _ *fakeStore) { h.srv.logins = nil }, 501, "dbtrail.logins.enabled"},
		{"no CA", "percona-xtradb-cluster", "namespace=ns&instance=db&schemas=shop",
			func(h *harness, _ *fakeStore) { delete(h.ev.conn, "ca.crt") }, 409, "databaseTLS: encrypt"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, store, _ := loginHarness(t, tc.provider)
			if tc.setup != nil {
				tc.setup(h, store)
			}
			code, _, body := h.loginPlan(t, tc.query)
			if code != tc.code || !strings.Contains(body, tc.says) {
				t.Fatalf("code %d, want %d; %s", code, tc.code, body)
			}
		})
	}
}

func TestLoginCreateMySQL(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	code, done, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	if code != http.StatusOK || !done.Exists || !done.InSecret || done.Done == "" {
		t.Fatalf("code %d: %s", code, body)
	}
	file := string(store.data["ns.db"])
	if !strings.Contains(file, "[client]\nhost=db-haproxy.ns.svc.cluster.local\nport=3306\nuser=dbtrail\npassword=") ||
		!strings.Contains(file, "[dbtrail-forward]\nuser=dbtrail_fwd\npassword=") {
		t.Fatalf("option file:\n%s", file)
	}
	capPW := between(file, "user=dbtrail\npassword=", "\n")
	fwdPW := between(file, "user=dbtrail_fwd\npassword=", "\n")
	if len(capPW) != 32 || len(fwdPW) != 32 || capPW == fwdPW {
		t.Fatalf("passwords %q %q", capPW, fwdPW)
	}
	if !strings.Contains(db.ran[0], "IDENTIFIED BY '"+capPW+"'") || strings.Contains(strings.Join(db.ran, ";"), passwordMask) {
		t.Fatalf("ran %v", db.ran)
	}
	// Never back to the browser.
	if strings.Contains(body, capPW) || strings.Contains(body, fwdPW) {
		t.Fatalf("a password reached the answer: %s", body)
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

func TestLoginCreatePostgresSendsAVerifier(t *testing.T) {
	h, store, db := loginHarness(t, "provider-percona-postgresql")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=public")
	code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"public"}, Confirm: p.Digest})
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	pw := between(string(store.data["ns.db"]), "user=dbtrail\npassword=", "\n")
	if pw == "" || strings.Contains(db.ran[0], pw) || !strings.Contains(db.ran[0], "PASSWORD 'SCRAM-SHA-256$4096:") {
		t.Fatalf("the password went to the server: %q", db.ran[0])
	}
	if strings.Contains(string(store.data["ns.db"]), "dbtrail-forward") {
		t.Error("PostgreSQL got a forwarding login")
	}
}

func TestLoginCreateIdempotent(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.exist = true
	store.data["ns.db"] = []byte("old")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	if !p.Exists || !p.InSecret {
		t.Fatalf("plan: %+v", p)
	}
	code, done, _ := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	if code != http.StatusOK || !strings.Contains(done.Done, "nothing was changed") || len(db.ran) != 0 || store.sets != 0 || string(store.data["ns.db"]) != "old" {
		t.Fatalf("code %d %+v, ran %v, sets %d", code, done, db.ran, store.sets)
	}
}

func TestLoginRotate(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	// Not there yet: nothing to rotate.
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop&rotate=1")
	if code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Rotate: true, Confirm: p.Digest}); code != http.StatusConflict {
		t.Fatalf("rotate a missing user: %d %s", code, body)
	}
	db.exist = true
	store.data["ns.db"] = []byte("old")
	_, p, _ = h.loginPlan(t, "namespace=ns&instance=db&schemas=shop&rotate=1")
	if !strings.HasPrefix(p.SQL, "ALTER USER 'dbtrail'@'10.42.%' IDENTIFIED BY '<generated>'") {
		t.Fatalf("rotation plan: %s", p.SQL)
	}
	// The digest of the create plan does not run a rotation.
	_, create, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	if code, _, _ := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Rotate: true, Confirm: create.Digest}); code != http.StatusConflict {
		t.Fatalf("rotation with the create digest: %d", code)
	}
	code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Rotate: true, Confirm: p.Digest})
	if code != http.StatusOK || string(store.data["ns.db"]) == "old" || len(db.ran) != 2 {
		t.Fatalf("rotate: %d %s, ran %v", code, body, db.ran)
	}
}

func TestLoginConfirmMustMatch(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	for _, req := range []loginRequest{
		{Schemas: []string{"shop"}},                            // no confirmation
		{Schemas: []string{"shop"}, Confirm: "0123"},           // another one
		{Schemas: []string{"shop", "more"}, Confirm: p.Digest}, // other SQL than shown
	} {
		if code, _, body := h.loginRun(t, req); code != http.StatusConflict || !strings.Contains(body, "not the SQL you confirmed") {
			t.Fatalf("%+v: %d %s", req, code, body)
		}
	}
	if len(db.ran) != 0 || store.sets != 0 {
		t.Fatalf("ran %v, sets %d", db.ran, store.sets)
	}
}

func TestLoginStatementFails(t *testing.T) {
	// The first statement: nothing applied, the Secret goes back.
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	db.failAt = 0
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	if code != http.StatusBadGateway || !strings.Contains(body, "could not run") || !strings.Contains(body, "does not try another account") {
		t.Fatalf("%d %s", code, body)
	}
	if _, ok := store.data["ns.db"]; ok || len(store.removed) != 1 {
		t.Fatalf("Secret after the failure: %v", store.data)
	}
	if strings.Contains(body, "pg-admin-password") || strings.Contains(body, "secret-pw") {
		t.Fatalf("the admin password reached the answer: %s", body)
	}

	// A later MySQL statement: the user exists with the new password, which stays.
	h, store, db = loginHarness(t, "percona-xtradb-cluster")
	db.failAt = 2
	_, p, _ = h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	code, _, body = h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	if code != http.StatusBadGateway || !strings.Contains(body, "2 statement(s) before it ran") || len(store.data["ns.db"]) == 0 {
		t.Fatalf("%d %s; Secret %v", code, body, store.data)
	}

	// PostgreSQL rolls back: the Secret goes back to what it held.
	h, store, db = loginHarness(t, "provider-percona-postgresql")
	db.failAt = 1
	store.data["ns.db"] = []byte("held before")
	_, p, _ = h.loginPlan(t, "namespace=ns&instance=db&schemas=public")
	code, _, body = h.loginRun(t, loginRequest{Schemas: []string{"public"}, Confirm: p.Digest})
	if code != http.StatusBadGateway || !strings.Contains(body, "rolled back") || string(store.data["ns.db"]) != "held before" {
		t.Fatalf("%d %s; Secret %q", code, body, store.data["ns.db"])
	}
}

func TestLoginSecretWriteFails(t *testing.T) {
	h, store, db := loginHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.loginPlan(t, "namespace=ns&instance=db&schemas=shop")
	store.setErr = errSecretForbidden
	code, _, body := h.loginRun(t, loginRequest{Schemas: []string{"shop"}, Confirm: p.Digest})
	if code != http.StatusPreconditionFailed || len(db.ran) != 0 {
		t.Fatalf("%d %s, ran %v", code, body, db.ran)
	}
}

func TestNewPassword(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 50; i++ {
		p, err := newPassword()
		if err != nil || len(p) != 32 || seen[p] || strings.ContainsAny(p, `'"\%_ `) {
			t.Fatalf("%q %v", p, err)
		}
		seen[p] = true
	}
}

// The verifier is the format PostgreSQL stores, and its StoredKey is
// SHA-256 of the HMAC-SHA-256 client key of the salted password.
func TestScramVerifier(t *testing.T) {
	salt := []byte("0123456789abcdef")
	v, err := scramVerifier("pencil", salt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(v, "SCRAM-SHA-256$4096:"+base64.StdEncoding.EncodeToString(salt)+"$") {
		t.Fatalf("verifier: %s", v)
	}
	parts := strings.Split(strings.SplitN(v, "$", 3)[2], ":")
	if len(parts) != 2 {
		t.Fatalf("verifier: %s", v)
	}
	for _, p := range parts {
		b, err := base64.StdEncoding.DecodeString(p)
		if err != nil || len(b) != sha256.Size {
			t.Fatalf("key %q: %v", p, err)
		}
	}
	if v2, _ := scramVerifier("pencil", []byte("another salt....")); v2 == v {
		t.Error("the salt does not change the verifier")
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
