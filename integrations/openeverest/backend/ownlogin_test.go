package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOwnAccountName(t *testing.T) {
	for _, c := range []struct{ in, family, want string }{
		{"db", familyMySQL, "dbtrail_db"},
		{"shop-db.v2", familyMySQL, "dbtrail_shop_db_v2"},
		// The instance name is a DNS name, lower case; a capital is folded
		// anyway, and any other character becomes _.
		{"Shop", familyPostgres, "dbtrail_shop"},
		{"caf\u00e9", familyMySQL, "dbtrail_caf_"},
		{strings.Repeat("a", 100), familyMySQL, "dbtrail_" + strings.Repeat("a", 24)},
		{strings.Repeat("a", 100), familyPostgres, "dbtrail_" + strings.Repeat("a", 55)},
	} {
		got := ownAccountName(c.in, c.family)
		if got != c.want || !accountName.MatchString(got) {
			t.Errorf("%q %s: %q, want %q", c.in, c.family, got, c.want)
		}
	}
	if n := len(ownAccountName(strings.Repeat("x", 253), familyMySQL)); n != mysqlUserMax {
		t.Errorf("MySQL name of %d characters", n)
	}
	if n := len(ownAccountName(strings.Repeat("x", 253), familyPostgres)); n != pgRoleMax {
		t.Errorf("PostgreSQL name of %d characters", n)
	}
}

func TestGeneratePassword(t *testing.T) {
	seen := map[string]bool{}
	for range 300 {
		pw, err := generatePassword()
		if err != nil {
			t.Fatal(err)
		}
		if len(pw) != passwordLength || seen[pw] {
			t.Fatalf("%q: length %d, seen %t", pw, len(pw), seen[pw])
		}
		seen[pw] = true
		for _, set := range []string{pwLower, pwUpper, pwDigit, pwSym} {
			if !strings.ContainsAny(pw, set) {
				t.Errorf("%q has none of %q", pw, set)
			}
		}
		if strings.Trim(pw, passwordAlphabet) != "" || strings.ContainsAny(pw, `'"\@:/ `) {
			t.Errorf("%q has a character outside the alphabet", pw)
		}
		if _, err := sqlLiteral(pw); err != nil {
			t.Errorf("%q: %v", pw, err)
		}
	}
}

func TestSQLLiteral(t *testing.T) {
	for _, bad := range []string{"a'b", `a\b`, "a\nb", "a\x00b", "a\x7fb"} {
		if got, err := sqlLiteral(bad); err == nil {
			t.Errorf("%q quoted as %s", bad, got)
		}
	}
	if got, err := sqlLiteral(`{"dbtrail_openeverest":"main/ns/db"}`); err != nil || got != `'{"dbtrail_openeverest":"main/ns/db"}'` {
		t.Errorf("%s %v", got, err)
	}
}

// The owner mark goes into SQL as it is: whatever parseInstanceRef lets
// through must match it, and no quote can.
func TestOwnerMarkFromAnyInstance(t *testing.T) {
	for _, q := range []string{"k8sCluster=main&namespace=ns&instance=db", "namespace=a-b&instance=x.y-z", "k8sCluster=c.d&namespace=n1&instance=" + strings.Repeat("a", 253)} {
		ref, err := parseInstanceRef(httptest.NewRequest(http.MethodGet, "/?"+q, nil))
		if err != nil {
			t.Fatal(err)
		}
		if !ownerMark.MatchString(ownerOf(ref)) {
			t.Errorf("%s: mark %q", q, ownerOf(ref))
		}
		if _, err := sqlLiteral(mysqlOwnerAttribute(ref)); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	if ownerMark.MatchString("main/ns/db'") || ownerMark.MatchString("main/ns") {
		t.Error("the mark's pattern lets a quote or a short mark through")
	}
}

func TestRecordedSchemas(t *testing.T) {
	for _, c := range []struct {
		in   string
		want []string
		bad  string
	}{
		{"", nil, ""},
		{" , ,\n", nil, ""},
		{"shop", []string{"shop"}, ""},
		{" shop , billing,shop", []string{"shop", "billing"}, ""},
		{"shop\nbilling\r\n", []string{"shop", "billing"}, ""},
		// Case matters to MySQL on Linux: two databases.
		{"Shop,shop", []string{"Shop", "shop"}, ""},
		{"information_schema,PERFORMANCE_SCHEMA,shop", []string{"shop"}, ""},
		{"we`ird,a b", []string{"we`ird", "a b"}, ""},
		{"a\x01b", nil, "a\x01b"},
		{strings.Repeat("s", 65), nil, strings.Repeat("s", 65)},
		// 64 characters, 128 bytes: MySQL counts characters.
		{strings.Repeat("é", 64), []string{strings.Repeat("é", 64)}, ""},
		{strings.Repeat("é", 65), nil, strings.Repeat("é", 65)},
		{"shop,a\xffb", nil, "a\xffb"},
	} {
		got, bad := recordedSchemas(c.in)
		if !slices.Equal(got, c.want) || bad != c.bad {
			t.Errorf("%q: %q %q, want %q %q", c.in, got, bad, c.want, c.bad)
		}
	}
}

func TestMySQLVersionAtLeast(t *testing.T) {
	for _, c := range []struct {
		v  string
		ok bool
	}{
		{"8.0.21", true}, {"8.0.20", false}, {"8.0.36-28", true}, {"8.4.3", true}, {"9.1.0", true},
		{"5.7.44-log", false}, {"8.0", false}, {"", false}, {"x.y.z", false},
	} {
		if got := mysqlVersionAtLeast(c.v, 8, 0, 21); got != c.ok {
			t.Errorf("%q: %t", c.v, got)
		}
	}
}

func TestMySQLGranteeAndOwner(t *testing.T) {
	if g := mysqlGrantee("root@%"); g != "'root'@'%'" {
		t.Error(g)
	}
	if g := mysqlGrantee("a@b@10.0.0.%"); g != "'a@b'@'10.0.0.%'" {
		t.Error(g)
	}
	for _, c := range []struct {
		attr sql.NullString
		want string
	}{
		// MySQL keeps the JSON in its own spelling.
		{sql.NullString{String: `{"dbtrail_openeverest": "main/ns/db"}`, Valid: true}, "main/ns/db"},
		{sql.NullString{String: `{"other": "main/ns/db"}`, Valid: true}, ""},
		{sql.NullString{String: `not json`, Valid: true}, ""},
		{sql.NullString{String: `{"dbtrail_openeverest": 3}`, Valid: true}, ""},
		{sql.NullString{}, ""},
	} {
		if got := mysqlOwner(c.attr); got != c.want {
			t.Errorf("%v: %q", c.attr, got)
		}
	}
	str := func(s string) *string { return &s }
	for _, c := range []struct {
		comment *string
		want    string
	}{
		{str("dbtrail-openeverest main/ns/db"), "main/ns/db"},
		{str("  dbtrail-openeverest main/ns/db \n"), "main/ns/db"},
		{str("made by hand"), ""},
		{nil, ""},
	} {
		if got := pgOwner(c.comment); got != c.want {
			t.Errorf("%v: %q", c.comment, got)
		}
	}
}

var ownRef = instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}

// mysqlPlanInput is a MySQL 8.4 server DBTrail records as root, with a
// database list, TLS required, and an admin that may do everything.
func mysqlPlanInput() ownPlanInput {
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-haproxy.ns.svc", SourcePort: "3306",
		SourceUser: "root", Schemas: "shop,a_b,empty,later", SSLMode: "required"}
	return ownPlanInput{ref: ownRef, family: familyMySQL, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "root",
		facts: ownFacts{engine: familyMySQL, version: "8.4.3", marks: true, admin: "root@%",
			databases: []string{"a_b", "empty", "shop"}, tables: map[string]int{"shop": 3, "a_b": 1, "empty": 0, "later": -1}}}
}

func pgPlanInput() ownPlanInput {
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432",
		SourceUser: "postgres", SourceDatabase: "shop", SourcePublication: "bintrail_pub"}
	return ownPlanInput{ref: ownRef, family: familyPostgres, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "postgres", publication: "bintrail_pub",
		facts: ownFacts{engine: familyPostgres, version: "16.4", marks: true, admin: "postgres", database: "shop", pubExists: true,
			published: []pgTable{{"Odd", `we"ird`}, {"public", "orders"}, {"public", "users"}}, grantConnect: true, publicCanUse: true}}
}

func TestBuildOwnPlanMySQL(t *testing.T) {
	p := buildOwnPlan(mysqlPlanInput())
	want := []string{
		"CREATE USER 'dbtrail_db'@'%' IDENTIFIED BY <a generated password, not shown> ATTRIBUTE '{\"dbtrail_openeverest\":\"main/ns/db\"}';",
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail_db'@'%';",
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail_db'@'%';",
		"GRANT SELECT, SHOW VIEW ON `a\\_b`.* TO 'dbtrail_db'@'%';",
		"GRANT SELECT, SHOW VIEW ON `empty`.* TO 'dbtrail_db'@'%';",
		"GRANT SELECT, SHOW VIEW ON `later`.* TO 'dbtrail_db'@'%';",
		"GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail_db'@'%';",
	}
	if p.Action != ownCreate || p.Account != "dbtrail_db" || p.Host != "%" || p.CurrentUser != "root" || !slices.Equal(p.Statements, want) {
		t.Fatalf("%+v", p)
	}
	notes := strings.Join(p.Notes, "\n")
	for _, s := range []string{"'dbtrail_db'@'%': it may log in from any address", "root now. That account is not changed",
		"later does not exist yet", "empty has no tables yet", `the grants write them as \_ and \%`, "shop, a_b, empty, later"} {
		if !strings.Contains(notes, s) {
			t.Errorf("notes lack %q:\n%s", s, notes)
		}
	}
	if p.Hash == "" || p.Reason != "" {
		t.Errorf("%+v", p)
	}
}

// The grants are the web interface's lines for the same user and schemas.
func TestOwnGrantsMatchTheWebInterface(t *testing.T) {
	js, err := os.ReadFile("../../../internal/console/assets/app.js")
	if err != nil {
		t.Skip("the web interface's source is not here:", err)
	}
	src := string(js)
	for _, line := range []string{
		`"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO " + acct`,
		`"GRANT SELECT, SHOW VIEW ON `,
		`"GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO " + acct`,
		`"GRANT RELOAD, PROCESS ON *.* TO " + acct`,
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the web interface no longer writes %s: compare ownStatements with grantBlocks", line)
		}
	}
	p := buildOwnPlan(mysqlPlanInput())
	for _, s := range p.Statements[1:] {
		if !strings.HasPrefix(s, "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO ") && !strings.HasPrefix(s, "GRANT SELECT, SHOW VIEW ON `") &&
			!strings.HasPrefix(s, "GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO ") {
			t.Errorf("a grant the web interface does not write: %s", s)
		}
	}
}

func TestBuildOwnPlanMySQLCases(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*ownPlanInput)
		action string
		says   string
	}{
		{"own, not in use", func(in *ownPlanInput) { in.facts.exists, in.facts.owner = true, "main/ns/db" }, ownRotate, ""},
		{"in use already", func(in *ownPlanInput) { in.srv.SourceUser = "dbtrail_db" }, ownAlready, "already connects to this database as dbtrail_db"},
		{"in use already, even unmarked", func(in *ownPlanInput) {
			in.srv.SourceUser, in.facts.exists = "dbtrail_db", true
		}, ownAlready, ""},
		{"no current user", func(in *ownPlanInput) { in.srv.SourceUser = " " }, ownRefused, "does not say which account"},
		{"exists, not marked", func(in *ownPlanInput) { in.facts.exists = true }, ownRefused, "was not created by this plugin"},
		{"exists, another instance's", func(in *ownPlanInput) { in.facts.exists, in.facts.owner = true, "main/other/db" }, ownRefused, "for another database (main/other/db)"},
		{"same name on another host", func(in *ownPlanInput) { in.facts.otherHosts = []string{"localhost"} }, ownRefused, "for the host localhost"},
		{"no TLS required", func(in *ownPlanInput) { in.srv.SSLMode = "" }, ownRefused, "preferred, the default"},
		{"TLS preferred", func(in *ownPlanInput) { in.srv.SSLMode = "preferred" }, ownRefused, "its ssl_mode is preferred"},
		{"TLS verify-identity in capitals", func(in *ownPlanInput) { in.srv.SSLMode = "VERIFY-IDENTITY" }, ownCreate, ""},
		{"no databases named", func(in *ownPlanInput) { in.srv.Schemas = "" }, ownRefused,
			"The databases there now: a_b, empty, shop. In the DBTrail pod:\n\n  dbtrail server edit --schemas='a_b,empty,shop' db.ns"},
		{"no databases named, none there", func(in *ownPlanInput) { in.srv.Schemas, in.facts.databases = " , ", nil }, ownRefused, "name them first in DBTrail, then press again."},
		{"a database name with a control character", func(in *ownPlanInput) { in.srv.Schemas = "shop,b\x07d" }, ownRefused, "not a database name"},
		{"the boot server", func(in *ownPlanInput) { in.srv.ID = "default" }, ownRefused, "command line"},
		{"forwarding is the capture account", func(in *ownPlanInput) { in.srv.RouteIsCapture = true }, ownRefused, "forward statements"},
		{"the forwarding account's name", func(in *ownPlanInput) { in.srv.RouteUser = "dbtrail_db" }, ownRefused, "forwards statements with"},
		{"the published account's name", func(in *ownPlanInput) { in.publishedUser = "dbtrail_db" }, ownRefused, "OpenEverest publishes"},
		{"another server connects with it", func(in *ownPlanInput) {
			in.servers = append(in.servers, dbtrailServer{ID: "srv2", Name: "copy", HasSource: true, SourceHost: "DB-HAProxy.ns.svc.", SourcePort: "3306", SourceUser: "dbtrail_db"})
		}, ownRefused, "server copy connects to this database as dbtrail_db"},
		{"the same name on another database", func(in *ownPlanInput) {
			in.servers = append(in.servers, dbtrailServer{ID: "srv2", Name: "other", HasSource: true, SourceHost: "other.ns.svc", SourcePort: "3306", SourceUser: "dbtrail_db"})
		}, ownCreate, ""},
		{"MariaDB", func(in *ownPlanInput) { in.facts = ownFacts{engine: "mariadb", version: "11.4.4-MariaDB"} }, ownManual, "MariaDB keeps no attribute"},
		{"MySQL 8.0.20", func(in *ownPlanInput) { in.facts.marks, in.facts.version = false, "8.0.20" }, ownManual, "MySQL 8.0.20 keeps no attribute on an account (8.0.21 and later do)"},
		{"an admin that cannot", func(in *ownPlanInput) {
			in.facts.missing = []string{"CREATE USER", "BACKUP_ADMIN ON *.* WITH GRANT OPTION"}
		}, ownManual, "it lacks CREATE USER, BACKUP_ADMIN ON *.* WITH GRANT OPTION"},
	} {
		in := mysqlPlanInput()
		c.change(&in)
		p := buildOwnPlan(in)
		if p.Action != c.action || !strings.Contains(p.Reason, c.says) {
			t.Errorf("%s: %s %q", c.name, p.Action, p.Reason)
		}
		if c.action == ownRefused || c.action == ownAlready {
			if len(p.Statements) > 0 {
				t.Errorf("%s: statements %q", c.name, p.Statements)
			}
		}
	}
}

func TestBuildOwnPlanRotate(t *testing.T) {
	in := mysqlPlanInput()
	in.facts.exists, in.facts.owner = true, "main/ns/db"
	p := buildOwnPlan(in)
	if p.Statements[0] != "ALTER USER 'dbtrail_db'@'%' IDENTIFIED BY <a generated password, not shown>;" || len(p.Statements) != 7 {
		t.Fatalf("%q", p.Statements)
	}
	if !strings.Contains(strings.Join(p.Notes, " "), "exists already: this plugin created it") {
		t.Errorf("%q", p.Notes)
	}
}

func TestBuildOwnPlanManualSQL(t *testing.T) {
	in := mysqlPlanInput()
	in.facts = ownFacts{engine: "mariadb", version: "11.4.4-MariaDB", databases: []string{"shop"}}
	p := buildOwnPlan(in)
	if p.Engine != "MariaDB" || p.Statements[0] != "CREATE USER 'dbtrail_db'@'%' IDENTIFIED BY <choose a password>;" ||
		p.Statements[len(p.Statements)-1] != "GRANT RELOAD, PROCESS ON *.* TO 'dbtrail_db'@'%';" {
		t.Fatalf("%q", p.Statements)
	}
	for _, s := range p.Statements {
		if strings.Contains(s, "BACKUP_ADMIN") || strings.Contains(s, "ATTRIBUTE") {
			t.Errorf("MariaDB: %s", s)
		}
	}
	if !strings.Contains(p.NextStep, "run this and type that password:\n\n  dbtrail server edit --user=dbtrail_db -p db.ns\n\nDBTrail stops") || !strings.Contains(p.NextStep, "refused on purpose") {
		t.Errorf("%q", p.NextStep)
	}
}

func TestBuildOwnPlanPostgres(t *testing.T) {
	p := buildOwnPlan(pgPlanInput())
	want := []string{
		`CREATE ROLE "dbtrail_db" WITH LOGIN REPLICATION PASSWORD <a generated password, not shown>;`,
		`COMMENT ON ROLE "dbtrail_db" IS 'dbtrail-openeverest main/ns/db';`,
		`GRANT CONNECT ON DATABASE "shop" TO "dbtrail_db";`,
		`GRANT USAGE ON SCHEMA "Odd" TO "dbtrail_db";`,
		`GRANT SELECT ON TABLE "Odd"."we""ird" TO "dbtrail_db";`,
		`GRANT USAGE ON SCHEMA "public" TO "dbtrail_db";`,
		`GRANT SELECT ON TABLE "public"."orders", "public"."users" TO "dbtrail_db";`,
	}
	if p.Action != ownCreate || p.Host != "" || p.Tables != 3 || p.Database != "shop" || !slices.Equal(p.Statements, want) {
		t.Fatalf("%+v\n%q", p, p.Statements)
	}
	for _, c := range []struct {
		name   string
		change func(*ownPlanInput)
		action string
		says   string
	}{
		{"no publication", func(in *ownPlanInput) { in.facts.pubExists, in.facts.published = false, nil }, ownRefused, "does not exist in the database shop, and the plugin does not create it"},
		{"a publication with no tables", func(in *ownPlanInput) { in.facts.published = nil }, ownRefused, "has no tables"},
		{"own, not in use", func(in *ownPlanInput) { in.facts.exists, in.facts.owner, in.facts.mayAlter = true, "main/ns/db", true }, ownRotate, ""},
		{"own, may not alter", func(in *ownPlanInput) { in.facts.exists, in.facts.owner = true, "main/ns/db" }, ownRefused, "ADMIN OPTION"},
		{"somebody's role", func(in *ownPlanInput) { in.facts.exists, in.facts.mayAlter = true, true }, ownRefused, "was not created by this plugin"},
		{"in use already", func(in *ownPlanInput) { in.srv.SourceUser = "dbtrail_db" }, ownAlready, "the role this button creates"},
		{"an admin that cannot", func(in *ownPlanInput) { in.facts.missing = []string{"CREATEROLE"} }, ownManual, "it lacks CREATEROLE"},
		// TLS is the server's own: ssl_mode is MySQL's field.
		{"no ssl_mode", func(in *ownPlanInput) { in.srv.SSLMode = "" }, ownCreate, ""},
		// Databases named are MySQL's: a PostgreSQL server has none.
		{"no schemas", func(in *ownPlanInput) { in.srv.Schemas = "" }, ownCreate, ""},
	} {
		in := pgPlanInput()
		c.change(&in)
		got := buildOwnPlan(in)
		if got.Action != c.action || !strings.Contains(got.Reason, c.says) {
			t.Errorf("%s: %s %q", c.name, got.Action, got.Reason)
		}
	}
	in := pgPlanInput()
	in.facts.grantConnect = false
	p = buildOwnPlan(in)
	if slices.ContainsFunc(p.Statements, func(s string) bool { return strings.Contains(s, "CONNECT") }) ||
		!strings.Contains(strings.Join(p.Notes, " "), "PUBLIC has CONNECT") {
		t.Errorf("CONNECT through PUBLIC: %q %q", p.Statements, p.Notes)
	}
	in.facts.exists, in.facts.owner, in.facts.mayAlter = true, "main/ns/db", true
	// Replaced, never kept: what the plugin grants is revoked, the role
	// dropped and created again, with the mark. Never DROP OWNED BY.
	p = buildOwnPlan(in)
	want = []string{`REVOKE CONNECT ON DATABASE "shop" FROM "dbtrail_db";`, `REVOKE SELECT ON ALL TABLES IN SCHEMA "Odd" FROM "dbtrail_db";`, `REVOKE USAGE ON SCHEMA "Odd" FROM "dbtrail_db";`, `REVOKE SELECT ON ALL TABLES IN SCHEMA "public" FROM "dbtrail_db";`,
		`REVOKE USAGE ON SCHEMA "public" FROM "dbtrail_db";`, `DROP ROLE "dbtrail_db";`,
		`CREATE ROLE "dbtrail_db" WITH LOGIN REPLICATION PASSWORD <a generated password, not shown>;`}
	if p.Action != ownRotate || len(p.Statements) < 8 || !slices.Equal(p.Statements[:7], want) || !strings.HasPrefix(p.Statements[7], `COMMENT ON ROLE "dbtrail_db" IS `) ||
		slices.ContainsFunc(p.Statements, func(s string) bool { return strings.HasPrefix(s, "ALTER") || strings.HasPrefix(s, "DROP OWNED") }) {
		t.Errorf("replace: %q", p.Statements)
	}
}

// Somebody who records PostgreSQL never reads the word MySQL on this path.
func TestOwnLoginPostgresTextsSayNoMySQL(t *testing.T) {
	var texts []string
	add := func(v any) {
		b, _ := json.Marshal(v)
		texts = append(texts, string(b))
	}
	for _, change := range []func(*ownPlanInput){
		func(*ownPlanInput) {},
		func(in *ownPlanInput) { in.facts.pubExists = false },
		func(in *ownPlanInput) { in.facts.published = nil },
		func(in *ownPlanInput) { in.facts.missing = []string{"CREATEROLE"} },
		func(in *ownPlanInput) { in.facts.exists = true },
		func(in *ownPlanInput) { in.facts.exists, in.facts.owner = true, "x/y/z" },
		func(in *ownPlanInput) { in.facts.exists, in.facts.owner = true, "main/ns/db" },
		func(in *ownPlanInput) { in.srv.SourceUser = "dbtrail_db" },
		func(in *ownPlanInput) { in.srv.RouteIsCapture = true },
		func(in *ownPlanInput) { in.srv.ID = "default" },
	} {
		in := pgPlanInput()
		change(&in)
		add(buildOwnPlan(in))
	}
	p := buildOwnPlan(pgPlanInput())
	for _, code := range append(slices.Clone(sourceLoginCodes), "", "brand_new") {
		ans := sourceLoginAnswer{Login: sourceLoginNew, ErrorCode: code, ForwardingOff: true, Monitor: monitorStatus{State: "pending"}}
		texts = append(texts, ownLoginMessage(p, ans, "role", " stays.", func(s string) string { return s }))
	}
	texts = append(texts, ownStaleRepair(p.Server, p.Account, "postgres", "role", true))
	for _, code := range refusalCodes {
		texts = append(texts, ownRefusal(&statusError{status: 409, upstream: 409, code: code, jsonBody: true, message: "x"}, p, false, " stays.", "http://dbtrail", func(s string) string { return s }).Error())
		texts = append(texts, ownRefusal(&statusError{status: 409, upstream: 409, code: code, jsonBody: true, message: "x"}, p, true, " stays.", "http://dbtrail", func(s string) string { return s }).Error())
	}
	for _, s := range texts {
		if strings.Contains(s, "MySQL") || strings.Contains(s, "MariaDB") {
			t.Errorf("a PostgreSQL text names MySQL: %s", s)
		}
	}
}

func TestPlanHash(t *testing.T) {
	base := buildOwnPlan(mysqlPlanInput())
	if again := buildOwnPlan(mysqlPlanInput()); again.Hash != base.Hash {
		t.Fatal("the same plan, two hashes")
	}
	for name, change := range map[string]func(*ownPlanInput){
		"current user":      func(in *ownPlanInput) { in.srv.SourceUser = "app" },
		"databases":         func(in *ownPlanInput) { in.srv.Schemas = "shop" },
		"database order":    func(in *ownPlanInput) { in.srv.Schemas = "a_b,shop,empty,later" },
		"server":            func(in *ownPlanInput) { in.srv.ID = "srv9" },
		"instance":          func(in *ownPlanInput) { in.ref.namespace = "other" },
		"account exists":    func(in *ownPlanInput) { in.facts.exists, in.facts.owner = true, "main/ns/db" },
		"engine":            func(in *ownPlanInput) { in.facts.missing = []string{"CREATE USER"} },
		"server name":       func(in *ownPlanInput) { in.srv.Name = "renamed" },
		"servers elsewhere": func(in *ownPlanInput) { in.srv.SSLMode = "" },
	} {
		in := mysqlPlanInput()
		change(&in)
		if buildOwnPlan(in).Hash == base.Hash {
			t.Errorf("%s changed, the hash did not", name)
		}
	}
	pg := buildOwnPlan(pgPlanInput())
	in := pgPlanInput()
	in.facts.published = append(in.facts.published, pgTable{"public", "zz"})
	if buildOwnPlan(in).Hash == pg.Hash {
		t.Error("a table more, the same hash")
	}
}

func TestScramVerifierShape(t *testing.T) {
	v, err := scramVerifier("Pass-word.2_xyzXYZ")
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^SCRAM-SHA-256\$4096:[A-Za-z0-9+/]{22}==\$[A-Za-z0-9+/]{43}=:[A-Za-z0-9+/]{43}=$`).MatchString(v) {
		t.Errorf("%s", v)
	}
	if _, err := sqlLiteral(v); err != nil {
		t.Error(err)
	}
	if w, _ := scramVerifier("Pass-word.2_xyzXYZ"); w == v {
		t.Error("the same salt twice")
	}
}

// The error codes and refusal codes of DBTrail's contract
// (internal/console/source_login.go, registration_token.go).
var (
	sourceLoginCodes = []string{"checks_failed", "rolled_back", "rollback_failed", "restart_failed", "still_stopping",
		"lock_waiting", "not_reached_yet", "wait_cut"}
	refusalCodes = sourceLoginRefusalCodes
)

// fakeAdmin is the database as the account OpenEverest publishes sees it.
type fakeAdmin struct {
	mu        sync.Mutex
	facts     ownFacts
	calls     []string
	executed  []string
	lockTaken bool
	lockBusy  bool
	execErr   error
	openErr   error
	verifyErr error
	// The sessions the plugin opened: as the admin, and as the new account.
	openConn, verifyConn       connection
	openEncrypt, verifyEncrypt bool
}

func (f *fakeAdmin) record(c string) {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.mu.Unlock()
}

func (f *fakeAdmin) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeAdmin) inspect(context.Context, string, []string, string) (ownFacts, error) {
	f.record("inspect")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.facts, nil
}

func (f *fakeAdmin) lock(context.Context, string) (bool, error) {
	f.record("lock")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lockTaken = !f.lockBusy
	return !f.lockBusy, nil
}

func (f *fakeAdmin) exec(_ context.Context, stmts []string) error {
	f.record("exec")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.execErr != nil {
		return f.execErr
	}
	f.executed = append(f.executed, stmts...)
	return nil
}

func (f *fakeAdmin) close() { f.record("close") }

// ownCore adds DBTrail's source-login route to a registrationCore.
type ownCore struct {
	*registrationCore
	mu     sync.Mutex
	logins []map[string]any
	// status and raw answer every change of login when set; delay holds it.
	status int
	raw    string
	delay  time.Duration
	// queue answers the next changes of login, one each, before status and
	// raw do.
	queue []ownAnswer
	// switchTo, when set, is the user the server is saved with after a
	// change that went well (what DBTrail lists next).
	switchTo bool
	// routes are the bodies of every PUT /api/servers/{id}/route, each as
	// it came; routeStatus and routeRaw answer them when set, routeDelay
	// holds each.
	routes      []string
	routeStatus int
	routeRaw    string
	routeDelay  time.Duration
	// routeCut cuts the connection before any answer; routeShort sends the
	// status and promises more of the body than it sends.
	routeCut   bool
	routeShort bool
}

// routeCalls is how many times the plugin called the route.
func (oc *ownCore) routeCalls() int {
	oc.mu.Lock()
	defer oc.mu.Unlock()
	return len(oc.routes)
}

// goodRoute is DBTrail's 200 to the route with the registration token: the
// short view of the server and what its port does now
// (registrationCaptureAnswerDTO in internal/console/route_user_api.go).
const goodRoute = `{"id":"srv1","name":"db.ns","flavor":"postgres","has_source":true,"source_host":"db-primary.ns.svc","source_port":"5432",` +
	`"source_database":"shop","monitor_state":"running","forwarding":"capture_account"}`

func ownHarness(t *testing.T, provider string) (*harness, *ownCore, *fakeAdmin) {
	t.Helper()
	h, c := turnOnHarness(t, provider)
	oc := &ownCore{registrationCore: c, switchTo: true}
	srv := map[string]any{"id": "srv1", "name": "db.ns", "flavor": "mysql", "has_source": true, "source_host": "db-haproxy.ns.svc",
		"source_port": "3306", "source_user": "root", "schemas": "shop", "ssl_mode": "required"}
	fa := &fakeAdmin{facts: ownFacts{engine: familyMySQL, version: "8.4.3", marks: true, admin: "root@%",
		databases: []string{"shop"}, tables: map[string]int{"shop": 2}}}
	if providerFamily(provider) == familyPostgres {
		srv = map[string]any{"id": "srv1", "name": "db.ns", "flavor": "postgres", "has_source": true, "source_host": "db-primary.ns.svc",
			"source_port": "5432", "source_database": "shop", "source_user": "postgres", "source_publication": "bintrail_pub"}
		fa.facts = ownFacts{engine: familyPostgres, version: "16.4", marks: true, admin: "postgres", database: "shop", pubExists: true,
			published: []pgTable{{"public", "orders"}}, grantConnect: true}
	}
	c.servers = []map[string]any{srv}
	h.srv.openAdmin = func(_ context.Context, conn *connection, encrypt bool, _ string) (adminSession, error) {
		fa.mu.Lock()
		fa.openConn, fa.openEncrypt = *conn, encrypt
		fa.mu.Unlock()
		fa.record("open")
		if fa.openErr != nil {
			return nil, fa.openErr
		}
		return fa, nil
	}
	verifyOwnLogin = func(_ context.Context, conn *connection, encrypt bool, _ ownLoginPlan, _ ownFacts) error {
		fa.mu.Lock()
		defer fa.mu.Unlock()
		fa.verifyConn, fa.verifyEncrypt = *conn, encrypt
		return fa.verifyErr
	}
	t.Cleanup(func() { verifyOwnLogin = verifyLogin })
	// The core's routes, with the source-login one on top.
	inner := c.handler()
	mux := http.NewServeMux()
	mux.Handle("/", inner)
	mux.HandleFunc("POST /api/servers/{id}/source-login", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer reg-tok-9999" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		oc.mu.Lock()
		oc.logins = append(oc.logins, body)
		status, raw, delay := oc.status, oc.raw, oc.delay
		if len(oc.queue) > 0 {
			status, raw, oc.queue = oc.queue[0].status, oc.queue[0].raw, oc.queue[1:]
		}
		oc.mu.Unlock()
		time.Sleep(delay)
		if status != 0 {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(raw))
			return
		}
		if raw == "" {
			raw = `{"doctor":{"checks":[{"name":"Source connection","status":"pass"}]},"login":"new","capturing":true,"monitor":{"state":"running"}}`
			if oc.switchTo {
				c.mu.Lock()
				c.servers[0]["source_user"] = body["user"]
				c.mu.Unlock()
			}
		}
		_, _ = w.Write([]byte(raw))
	})
	mux.HandleFunc("PUT /api/servers/{id}/route", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer reg-tok-9999" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		b, _ := io.ReadAll(r.Body)
		oc.mu.Lock()
		oc.routes = append(oc.routes, r.PathValue("id")+" "+string(b))
		status, raw, delay, cut, short := oc.routeStatus, oc.routeRaw, oc.routeDelay, oc.routeCut, oc.routeShort
		oc.mu.Unlock()
		time.Sleep(delay)
		if cut {
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
		if short {
			w.Header().Set("Content-Length", strconv.Itoa(len(raw)+100))
			w.WriteHeader(status)
			_, _ = w.Write([]byte(raw))
			return
		}
		if status != 0 {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(raw))
			return
		}
		if raw == "" {
			raw = goodRoute
			c.mu.Lock()
			c.servers[0]["forward_with_capture_account"] = true
			c.mu.Unlock()
		}
		_, _ = w.Write([]byte(raw))
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	h.srv.dbtrail = newDBTrailClient(ts.URL, "mon-tok-1234")
	h.srv.registration = newRegistrationClient(ts.URL, "reg-tok-9999")
	return h, oc, fa
}

func (h *harness) ownPlan(t *testing.T) (int, ownLoginPlan, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/own-login?"+instanceQuery, nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var p ownLoginPlan
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, p, rec.Body.String()
}

func (h *harness) ownApply(t *testing.T, body string) (int, ownLoginResult, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/own-login?"+instanceQuery, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var res ownLoginResult
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, res, rec.Body.String()
}

func planBody(p ownLoginPlan) string { return `{"plan":"` + p.Hash + `"}` }

func fixedPassword(t *testing.T, pw string) {
	t.Helper()
	newPassword = func() (string, error) { return pw, nil }
	t.Cleanup(func() { newPassword = generatePassword })
}

func TestOwnLoginMySQL(t *testing.T) {
	h, oc, fa := ownHarness(t, "percona-xtradb-cluster")
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownCreate || p.Account != "dbtrail_db" || p.Server != "db.ns" || p.CurrentUser != "root" {
		t.Fatalf("plan: %d %s", code, body)
	}
	if got := fa.seen(); !slices.Equal(got, []string{"open", "inspect", "close"}) {
		t.Errorf("the plan did %v", got)
	}
	fa.calls = nil
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" || !res.Capturing || !res.Created || res.Account != "dbtrail_db" ||
		res.Message != "DBTrail now connects as dbtrail_db. Its capture runs and has reached the database." {
		t.Fatalf("apply: %d %s", code, body)
	}
	// The lock comes before anything is read for the click.
	if got := fa.seen(); !slices.Equal(got, []string{"open", "lock", "inspect", "exec", "close"}) {
		t.Errorf("the click did %v", got)
	}
	if !strings.HasPrefix(fa.executed[0], "CREATE USER 'dbtrail_db'@'%' IDENTIFIED BY 'Gen3rated-pass.word_abcdefghij' ATTRIBUTE ") {
		t.Errorf("ran %q", fa.executed)
	}
	if len(oc.logins) != 1 || fmt.Sprint(oc.logins[0]) != fmt.Sprint(map[string]any{"user": "dbtrail_db", "password": "Gen3rated-pass.word_abcdefghij"}) {
		t.Errorf("sent DBTrail %v", oc.logins)
	}
	for _, secret := range []string{"Gen3rated-pass.word_abcdefghij", "secret-pw", "reg-tok"} {
		if strings.Contains(body, secret) || strings.Contains(logged.String(), secret) {
			t.Errorf("%q in the answer or the log:\n%s\n%s", secret, body, logged.String())
		}
	}
	// Pressed again: the plan says DBTrail uses it already, and the old
	// hash no longer matches.
	code, again, _ := h.ownPlan(t)
	if code != http.StatusOK || again.Action != ownAlready || again.Hash == p.Hash {
		t.Errorf("again: %+v", again)
	}
	if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusConflict || !strings.Contains(body, "read the plan again") {
		t.Errorf("an old plan: %d %s", code, body)
	}
	if code, _, body := h.ownApply(t, planBody(again)); code != http.StatusConflict || !strings.Contains(body, "already connects") {
		t.Errorf("an already plan: %d %s", code, body)
	}
	if len(oc.logins) != 1 || len(fa.executed) != 4 {
		t.Errorf("a refused click changed something: %d logins, %d statements", len(oc.logins), len(fa.executed))
	}
}

func TestOwnLoginPostgres(t *testing.T) {
	h, oc, fa := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownCreate || p.Engine != "PostgreSQL" || p.Publication != "bintrail_pub" || strings.Contains(body, "MySQL") {
		t.Fatalf("plan: %d %s", code, body)
	}
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" {
		t.Fatalf("apply: %d %s", code, body)
	}
	// The database gets a SCRAM verifier, never the password.
	if !strings.HasPrefix(fa.executed[0], `CREATE ROLE "dbtrail_db" WITH LOGIN REPLICATION PASSWORD 'SCRAM-SHA-256$4096:`) ||
		strings.Contains(strings.Join(fa.executed, "\n"), "Gen3rated") {
		t.Errorf("ran %q", fa.executed)
	}
	if oc.logins[0]["password"] != "Gen3rated-pass.word_abcdefghij" {
		t.Errorf("sent %v", oc.logins)
	}
}

// Every word of DBTrail's contract has its own text; none is guessed from
// DBTrail's free text.
func TestOwnLoginErrorCodes(t *testing.T) {
	for _, c := range []struct {
		code, login string
		says        []string
	}{
		{"checks_failed", "old", []string{"checks failed with dbtrail_db, so it changed nothing", "DBTrail still connects as root", "stays in the database, marked as this plugin's"}},
		{"rolled_back", "old", []string{"refused dbtrail_db when DBTrail's capture connected", "went back to the previous login", "still connects as root", "pressing the button again"}},
		{"rollback_failed", "other", []string{"could not go back to the previous login cleanly", "Somebody changed this server"}},
		{"rollback_failed", "new", []string{"could not go back", "now connects as dbtrail_db"}},
		{"restart_failed", "new", []string{"now connects as dbtrail_db", "failed after the change, for a reason other than the login"}},
		{"still_stopping", "new", []string{"still stopping", "starts again by itself"}},
		{"lock_waiting", "new", []string{"waits for its lock on DBTrail's index"}},
		{"not_reached_yet", "new", []string{"had not reached the database yet"}},
		{"wait_cut", "new", []string{"ran out of its time"}},
		{"something_new", "new", []string{"a result this plugin does not know (something_new)"}},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.status = http.StatusOK
		oc.raw = fmt.Sprintf(`{"doctor":{"checks":[{"name":"Replication privileges","status":"fail","detail":"no REPLICATION SLAVE"}]},"login":%q,"capturing":false,"monitor":{"state":"failed"},"error_code":%q,"error":"what DBTrail says"}`, c.login, c.code)
		_, p, _ := h.ownPlan(t)
		code, res, body := h.ownApply(t, planBody(p))
		if code != http.StatusOK || res.ErrorCode != c.code || res.Login != c.login {
			t.Fatalf("%s: %d %s", c.code, code, body)
		}
		for _, s := range c.says {
			if !strings.Contains(res.Message, s) {
				t.Errorf("%s: %q lacks %q", c.code, res.Message, s)
			}
		}
		if c.code == "checks_failed" && (len(res.Checks) != 1 || res.Checks[0].Name != "Replication privileges") {
			t.Errorf("checks: %+v", res.Checks)
		}
	}
}

func TestOwnLoginRefusals(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		raw    string
		says   string
	}{
		{"edited", 409, `{"error":"x","code":"source_login_edited"}`, "edited in DBTrail while DBTrail checked"},
		{"forwarding is capture", 409, `{"error":"x","code":"source_login_forwarding_is_capture"}`, "remove or change that forwarding account"},
		{"forwarding user", 400, `{"error":"x","code":"source_login_forwarding_user"}`, "dbtrail_db is the account DBTrail's port forwards"},
		{"not editable", 400, `{"error":"x","code":"source_login_not_editable"}`, "edit the server in DBTrail"},
		{"unstorable", 400, `{"error":"x","code":"source_login_unstorable"}`, "cannot save this login"},
		{"boot", 409, `{"error":"x","code":"source_login_boot_server"}`, "command line"},
		{"lock waiting", 409, `{"error":"x","code":"source_login_lock_waiting"}`, "Press again once it records"},
		{"checks did not run", 500, `{"error":"doctor: boom","code":"source_login_checks_did_not_run"}`, "checks of the new login could not run"},
		{"not saved", 409, `{"error":"x","code":"source_login_not_saved"}`, "could not save it"},
		{"no source", 400, `{"error":"x","code":"registration_no_source"}`, "no source saved"},
		{"needs watch", 403, `{"error":"x","code":"registration_needs_watch"}`, "needs the one that records"},
		{"no TLS", 403, `{"error":"x","code":"registration_source_tls"}`, "does not require TLS"},
		{"not a service", 403, `{"error":"x","code":"registration_source_refused"}`, "not a service name"},
		{"fields", 400, `{"error":"x","code":"registration_fields"}`, "do not match"},
		// An older DBTrail refuses a route outside its token's list.
		{"old DBTrail", 403, `{"error":"forbidden: the registration token only calls GET /api/servers, POST /api/servers and POST /api/servers/{id}/monitor/start"}`, "older than this button"},
		{"no route", 404, "404 page not found\n", "Check dbtrail.url"},
		{"server gone", 404, `{"error":"unknown server"}`, "no longer has this server"},
		{"a code of a newer DBTrail", 409, `{"error":"a reason in words","code":"source_login_new_thing"}`, "a reason in words"},
		{"no code", 400, `{"error":"send user and password"}`, "send user and password"},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.status, oc.raw = c.status, c.raw
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code == http.StatusOK || !strings.Contains(body, c.says) || !strings.Contains(body, "stays in the database, marked as this plugin's") {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		if c.name != "old DBTrail" && c.name != "no route" && c.name != "server gone" && !strings.Contains(body, "still connects as root") {
			t.Errorf("%s: does not say the login stayed: %s", c.name, body)
		}
	}
}

// Nothing changes in the database or in DBTrail when the click is refused
// before it.
func TestOwnLoginRefusedBefore(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*harness, *ownCore, *fakeAdmin)
		status int
		says   string
		opened bool
	}{
		{"no permission", func(h *harness, _ *ownCore, _ *fakeAdmin) {
			h.ev.perms = `{"enabled":true,"permissions":[["alice","instances","read","*/*/*"]]}`
		}, http.StatusForbidden, "(action update on instances), so you cannot create DBTrail's own login for it", false},
		{"permissions unreadable", func(h *harness, _ *ownCore, _ *fakeAdmin) { h.ev.perms = `{"permissions":[]}` },
			http.StatusBadGateway, "whether you may create DBTrail's own login for this database could not be checked: the OpenEverest API sent", false},
		{"behind ProxySQL", func(h *harness, _ *ownCore, _ *fakeAdmin) { h.ev.conn["host"] = "db-proxysql.ns.svc" }, http.StatusUnprocessableEntity, "behind ProxySQL", false},
		{"no CA", func(h *harness, _ *ownCore, _ *fakeAdmin) { delete(h.ev.conn, "ca.crt") }, http.StatusUnprocessableEntity, "no CA certificate", false},
		{"not recorded", func(_ *harness, oc *ownCore, _ *fakeAdmin) { oc.registrationCore.servers = nil }, http.StatusConflict, "press Turn on DBTrail first", true},
		{"lock taken", func(_ *harness, _ *ownCore, fa *fakeAdmin) { fa.lockBusy = true }, http.StatusConflict, "another plugin pod", true},
		{"cannot log in", func(_ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.openErr = errors.New("Access denied for user 'root' (using password: secret-pw)")
		}, http.StatusBadGateway, "could not log in to the database as root", true},
	} {
		h, oc, fa := ownHarness(t, "percona-xtradb-cluster")
		_, p, _ := h.ownPlan(t)
		fa.calls = nil
		c.change(h, oc, fa)
		code, _, body := h.ownApply(t, planBody(p))
		if code != c.status || !strings.Contains(body, c.says) || strings.Contains(body, "secret-pw") {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		if opened := slices.Contains(fa.seen(), "open"); opened != c.opened {
			t.Errorf("%s: the database was opened: %t", c.name, opened)
		}
		if slices.Contains(fa.seen(), "exec") || len(oc.logins) > 0 {
			t.Errorf("%s: changed something: %v, %v", c.name, fa.seen(), oc.logins)
		}
	}
}

func TestOwnLoginBadBody(t *testing.T) {
	h, _, fa := ownHarness(t, "percona-xtradb-cluster")
	for _, body := range []string{"", "{}", `{"plan":" "}`, "not json"} {
		if code, _, got := h.ownApply(t, body); code != http.StatusBadRequest {
			t.Errorf("%q: %d %s", body, code, got)
		}
	}
	if len(fa.seen()) > 0 {
		t.Errorf("a bad body reached the database: %v", fa.seen())
	}
}

// A plan read before the database changed is refused, and nothing is run.
func TestOwnLoginPlanChanged(t *testing.T) {
	h, oc, fa := ownHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.ownPlan(t)
	oc.registrationCore.mu.Lock()
	oc.registrationCore.servers[0]["schemas"] = "shop,billing"
	oc.registrationCore.mu.Unlock()
	code, _, body := h.ownApply(t, planBody(p))
	if code != http.StatusConflict || !strings.Contains(body, "read the plan again") || slices.Contains(fa.seen(), "exec") {
		t.Errorf("%d %s %v", code, body, fa.seen())
	}
	_, p, _ = h.ownPlan(t)
	fa.mu.Lock()
	fa.facts.exists, fa.facts.owner = true, ownerOf(ownRef)
	fa.mu.Unlock()
	if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusConflict || slices.Contains(fa.seen(), "exec") {
		t.Errorf("the account appeared: %d %s", code, body)
	}
}

func TestOwnLoginVerifyFails(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	verifyOwnLogin = func(context.Context, *connection, bool, ownLoginPlan, ownFacts) error {
		return missingGrants{"BACKUP_ADMIN ON *.*", "SELECT ON `shop`.*"}
	}
	_, p, _ := h.ownPlan(t)
	code, _, body := h.ownApply(t, planBody(p))
	if code != http.StatusBadGateway || !strings.Contains(body, "lacks what DBTrail needs: BACKUP_ADMIN ON *.*; SELECT ON `shop`.*") ||
		!strings.Contains(body, "DBTrail was not told and still connects as root") || len(oc.logins) > 0 {
		t.Errorf("%d %s %v", code, body, oc.logins)
	}
}

func TestOwnLoginExecFails(t *testing.T) {
	for _, family := range []string{"percona-xtradb-cluster", "provider-cloudnative-pg"} {
		h, oc, fa := ownHarness(t, family)
		fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
		// A database that echoes the statement, password included.
		fa.execErr = errors.New("syntax error near 'Gen3rated-pass.word_abcdefghij'")
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code != http.StatusBadGateway || strings.Contains(body, "Gen3rated") || !strings.Contains(body, "[password]") || len(oc.logins) > 0 {
			t.Errorf("%s: %d %s", family, code, body)
		}
		if family == "provider-cloudnative-pg" && !strings.Contains(body, "The role may exist now") {
			t.Errorf("%s: %s", family, body)
		}
	}
}

// A password shaped like an address, or one that DBTrail's text repeats, is
// hidden wherever it shows.
func TestOwnLoginHidesThePassword(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	fixedPassword(t, "db-haproxy.ns.svc")
	oc.status = http.StatusOK
	oc.raw = `{"doctor":{"checks":[{"name":"Source connection","status":"fail","detail":"Access denied for dbtrail_db (db-haproxy.ns.svc) secret-pw"}]},"login":"old","monitor":{"state":"running"},"error_code":"checks_failed","error":"login db-haproxy.ns.svc failed"}`
	_, p, _ := h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || strings.Contains(body, "db-haproxy.ns.svc") || strings.Contains(body, "secret-pw") || !strings.Contains(res.Checks[0].Detail, "[password]") {
		t.Errorf("%d %s", code, body)
	}
}

// An answer that did not arrive keeps the instance taken: DBTrail may still
// be saving the password this click sent.
func TestOwnLoginLostAnswer(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	old, oldB := ownLoginDeadline, ownLoginCoreBudget
	ownLoginDeadline, ownLoginCoreBudget = 300*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { ownLoginDeadline, ownLoginCoreBudget = old, oldB })
	oc.delay, oc.switchTo = time.Second, false
	_, p, _ := h.ownPlan(t)
	code, _, body := h.ownApply(t, planBody(p))
	if code != http.StatusGatewayTimeout || !strings.Contains(body, "DBTrail may be using it now") || !strings.Contains(body, "still shows root") || !strings.Contains(body, "within the 300ms") ||
		strings.Contains(body, "no answer") {
		t.Fatalf("%d %s", code, body)
	}
	oc.mu.Lock()
	oc.delay = 0
	oc.mu.Unlock()
	if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusConflict || !strings.Contains(body, "may still be running in DBTrail") {
		t.Errorf("again at once: %d %s", code, body)
	}
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusConflict || !strings.Contains(body, "may still be running in DBTrail") {
		t.Errorf("turn on meanwhile: %d %s", code, body)
	}
	h.srv.turnOns.hold(ownRef, 0)
	_, p, _ = h.ownPlan(t)
	if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusOK {
		t.Errorf("after the hold: %d %s", code, body)
	}
}

// Two clicks at once: one runs, the other is refused, and Turn on DBTrail
// waits too.
func TestOwnLoginConcurrent(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	oc.delay = 300 * time.Millisecond
	_, p, _ := h.ownPlan(t)
	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i], _, _ = h.ownApply(t, planBody(p))
		}()
	}
	time.Sleep(100 * time.Millisecond)
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	wg.Wait()
	slices.Sort(codes)
	if !slices.Equal(codes, []int{http.StatusOK, http.StatusConflict}) {
		t.Errorf("codes %v", codes)
	}
	if code != http.StatusConflict || !strings.Contains(body, "own is being created") {
		t.Errorf("turn on: %d %s", code, body)
	}
	if len(oc.logins) != 1 {
		t.Errorf("%d changes of login", len(oc.logins))
	}
}

func TestMySQLGrantDB(t *testing.T) {
	for _, c := range []struct {
		in      string
		literal bool
		want    string
	}{
		{"shop", false, "`shop`"},
		{"shop_1", false, "`shop\\_1`"},
		{"a%b", false, "`a\\%b`"},
		{`a\b`, false, "`a\\\\b`"},
		{`a\_b`, false, "`a\\\\\\_b`"},
		{"we`ird_x", false, "`we``ird\\_x`"},
		{"", false, "``"},
		{"shop_1", true, "`shop_1`"},
		{"a%b", true, "`a%b`"},
	} {
		if got := mysqlGrantDB(c.in, c.literal); got != c.want {
			t.Errorf("mysqlGrantDB(%q, %t) = %s, want %s", c.in, c.literal, got, c.want)
		}
	}
}

// The grants name each database alone, in every SQL the plugin runs or
// shows; with partial_revokes on, the server reads the name as it is.
func TestOwnPlanGrantsOneDatabaseEach(t *testing.T) {
	in := mysqlPlanInput()
	in.srv.Schemas = "shop_1,a%b"
	in.facts.tables = map[string]int{"shop_1": 1, "a%b": 1}
	in.facts.databases = []string{"a%b", "shop_1"}
	p := buildOwnPlan(in)
	if !slices.Contains(p.Statements, "GRANT SELECT, SHOW VIEW ON `shop\\_1`.* TO 'dbtrail_db'@'%';") ||
		!slices.Contains(p.Statements, "GRANT SELECT, SHOW VIEW ON `a\\%b`.* TO 'dbtrail_db'@'%';") {
		t.Errorf("escaped: %q", p.Statements)
	}
	lit := in
	lit.facts.literalDB = true
	pl := buildOwnPlan(lit)
	if !slices.Contains(pl.Statements, "GRANT SELECT, SHOW VIEW ON `shop_1`.* TO 'dbtrail_db'@'%';") || strings.Contains(strings.Join(pl.Notes, " "), `\_`) {
		t.Errorf("partial_revokes on: %q %q", pl.Statements, pl.Notes)
	}
	if pl.Hash == p.Hash {
		t.Error("the hash does not tell the two apart")
	}
	maria := in
	maria.facts.engine, maria.facts.version, maria.facts.marks = "mariadb", "11.4.2-MariaDB", false
	pm := buildOwnPlan(maria)
	if pm.Action != ownManual || !slices.Contains(pm.Statements, "GRANT SELECT, SHOW VIEW ON `shop\\_1`.* TO 'dbtrail_db'@'%';") {
		t.Errorf("manual: %+v", pm)
	}
}

// Every PostgreSQL function and catalog the plugin's queries name is
// pg_catalog's, written out: the pinned search_path (pgConnect) is one belt,
// and this the other. It reads the package's source, so a new query is
// covered too.
func TestPostgresQueriesQualifyTheCatalog(t *testing.T) {
	bare := regexp.MustCompile(`(^|[^._a-z])(format|has_\w+_privilege|pg_has_role|shobj_description|current_setting|current_database|set_config|aclexplode|hashtext|pg_try_advisory_lock|count)\(|(FROM|JOIN)\s+pg_\w+($|[^.\w])`)
	connects := 0
	for _, file := range []string{"checks.go", "ownlogin_db.go"} {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		// One connect, in pgConnect: every other session opens through it.
		connects += pgConnects(string(src))
		for i, line := range strings.Split(string(src), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "//") || strings.Contains(line, "information_schema") {
				continue // comments, and MySQL's catalog
			}
			if m := bare.FindString(line); m != "" {
				t.Errorf("%s:%d: %q is not qualified with pg_catalog.: %s", file, i+1, m, strings.TrimSpace(line))
			}
		}
	}
	others, _ := filepath.Glob("*.go")
	for _, file := range others {
		if strings.HasSuffix(file, "_test.go") || file == "checks.go" || file == "ownlogin_db.go" {
			continue
		}
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		connects += pgConnects(string(src))
	}
	if connects != 1 {
		t.Errorf("%d PostgreSQL connects or queries outside pgBegin's transaction, want 1, the connect in pgConnect", connects)
	}
}

// pgConnects counts the ways to open a PostgreSQL session in src, and the
// queries on a session outside a transaction (pgBegin pins search_path in
// its transaction only).
func pgConnects(src string) int {
	n := 0
	for _, s := range []string{"pgx.Connect", "pgconn.Connect", "pgxpool.", `sql.Open("pgx`, "stdlib.Open", "pg.Query(", "pg.QueryRow(", "pg.Exec(", "pg.SendBatch("} {
		n += strings.Count(src, s)
	}
	return n
}
