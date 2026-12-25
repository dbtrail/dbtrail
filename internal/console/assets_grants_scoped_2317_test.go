package console

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// renderGrants runs the page's own grantBlocks under node with the script's
// tail and decodes what it prints into out.
func renderGrants(t *testing.T, tail string, out any) {
	t.Helper()
	raw, err := os.ReadFile("assets/app.js")
	if err != nil {
		t.Fatal(err)
	}
	js := string(raw)
	node, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv(requireNodeEnv) != "" {
			t.Fatalf("%s is set and node is not on PATH", requireNodeEnv)
		}
		t.Skip("node is not installed")
	}
	script := functionBody(t, js, "function sqlString(") + "\n" + functionBody(t, js, "function grantBlocks(") + "\n" + tail
	path := filepath.Join(t.TempDir(), "grants.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	b, err := exec.Command(node, path).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, b)
	}
	if err := json.Unmarshal(b, out); err != nil {
		t.Fatalf("decode %q: %v", b, err)
	}
}

// TestGrantBlockScopesSelectToTheTypedSchemas (#2317, #3528): the SQL the
// form shows gives the capture account SELECT and SHOW VIEW on named
// databases only, never ON *.*, which would also cover MySQL's own account
// tables. With schemas typed, one live line per schema. With none typed (the
// Connect screen has no Schemas field), the line is there commented out, with
// <database> unquoted where the name goes. Rendered through the real
// grantBlocks.
func TestGrantBlockScopesSelectToTheTypedSchemas(t *testing.T) {
	var got map[string]map[string]string
	renderGrants(t, `
const g = (schemas, managed, connect, pw = "Ab3-xyzXYZ789_qq") => grantBlocks("dbtrail", pw, false, !!managed, !!connect, schemas);
console.log(JSON.stringify({
  none: g(""), undef: g(undefined), blanks: g(" , ,"), connectNone: g("", false, true),
  one: g("shop"), many: g(" shop , billing ,,shop"), lines: g("shop\nbilling"),
  backtick: g("we`+"`"+`ird"), wildcard: g("shop_eu"), wildcards: g("shop_eu, a%b, c\\d, plain"), system: g("information_schema, shop, PERFORMANCE_SCHEMA"),
  onlySystem: g("information_schema"), managed: g("shop", true, true), managedNone: g("", true, true),
  noPassword: g("shop", false, false, ""), noPasswordNone: g("", false, false, ""),
}));`, &got)
	const repl = "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';"
	const placeholder = "-- GRANT SELECT, SHOW VIEW ON <database>.* TO 'dbtrail'@'%';"
	const later = "A database created later is not recorded until you grant it and add it to Schemas on the server's page."
	const rds = "GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';"
	sel := func(schema string) string { return "GRANT SELECT, SHOW VIEW ON `" + schema + "`.* TO 'dbtrail'@'%';" }
	for _, flavor := range []string{"mysql", "mariadb"} {
		b := func(k string) string {
			t.Helper()
			v, ok := got[k][flavor]
			if !ok {
				t.Fatalf("%s/%s not rendered", k, flavor)
			}
			return v
		}
		t.Logf("%s, one schema:\n%s", flavor, b("one"))
		t.Logf("%s, Connect screen (no Schemas field):\n%s", flavor, b("connectNone"))
		// No schema typed: the replication grant is live, SELECT is the
		// commented line to fill in, and no line grants on a named schema.
		for _, k := range []string{"none", "undef", "blanks", "onlySystem", "connectNone", "managedNone"} {
			blk := b(k)
			if !activeLine(blk, repl) || strings.Count(blk, placeholder) != 1 || strings.Contains(blk, "SHOW VIEW ON `") {
				t.Errorf("%s/%s: want the live replication grant and the commented per-database line, once:\n%s", k, flavor, blk)
			}
			if !strings.Contains(blk, "remove the -- and put its name where it says <database>.") || !strings.Contains(blk, later) {
				t.Errorf("%s/%s: the commented line does not say how to fill it in, or what a later database costs:\n%s", k, flavor, blk)
			}
		}
		// The full form points at its Schemas field; the Connect screen has none.
		const typeThem = "-- Type the schemas to record in Schemas above, and a line for each appears here."
		if !strings.Contains(b("none"), typeThem) || strings.Contains(b("connectNone"), typeThem) || strings.Contains(b("managedNone"), typeThem) {
			t.Errorf("%s: the Schemas hint shows where there is no Schemas field, or not where there is:\nfull form:\n%s\nConnect:\n%s", flavor, b("none"), b("connectNone"))
		}
		// Schemas typed: one live line per schema.
		for k, schemas := range map[string][]string{"one": {"shop"}, "many": {"shop", "billing"}, "lines": {"shop", "billing"},
			"backtick": {"we``ird"}, "wildcard": {`shop\_eu`}, "wildcards": {`shop\_eu`, `a\%b`, `c\\d`, "plain"}, "system": {"shop"}, "managed": {"shop"}} {
			blk := b(k)
			if !activeLine(blk, repl) {
				t.Errorf("%s/%s: the replication grant is not an active line:\n%s", k, flavor, blk)
			}
			if strings.Contains(blk, "<database>") {
				t.Errorf("%s/%s: the placeholder line shows with schemas typed:\n%s", k, flavor, blk)
			}
			if !strings.Contains(blk, later) {
				t.Errorf("%s/%s: nothing says a database created later is not recorded:\n%s", k, flavor, blk)
			}
			for _, s := range schemas {
				if n := strings.Count(blk, sel(s)); n != 1 || !activeLine(blk, sel(s)) {
					t.Errorf("%s/%s: %q appears %d time(s) as an active line, want once:\n%s", k, flavor, sel(s), n, blk)
				}
			}
			// Counted on the live lines: the MySQL block also carries a
			// commented line for a name with a wildcard (#3754).
			live := 0
			for _, l := range strings.Split(blk, "\n") {
				if strings.HasPrefix(l, "GRANT SELECT, SHOW VIEW ON `") {
					live++
				}
			}
			if live != len(schemas) {
				t.Errorf("%s/%s: %d scoped lines, want %d:\n%s", k, flavor, live, len(schemas), blk)
			}
			// The snapshot line is untouched by the scoping.
			if !strings.Contains(blk, "PROCESS ON *.* TO 'dbtrail'@'%';") && !activeLine(blk, "GRANT LOCK TABLES ON *.* TO 'dbtrail'@'%';") {
				t.Errorf("%s/%s: the snapshot grant is gone:\n%s", k, flavor, blk)
			}
			// Every line is a comment or one whole statement.
			for _, l := range strings.Split(blk, "\n") {
				if l != "" && !strings.HasPrefix(l, "--") && !(strings.HasSuffix(l, ";") && (strings.HasPrefix(l, "GRANT ") || strings.HasPrefix(l, "CREATE USER "))) {
					t.Errorf("%s/%s: a line that is neither a comment nor one statement: %q", k, flavor, l)
				}
			}
		}
		if strings.Contains(b("system"), "information_schema") || strings.Contains(strings.ToLower(b("system")), "`performance_schema`") {
			t.Errorf("system/%s: grants on a schema MySQL does not let anyone grant on:\n%s", flavor, b("system"))
		}
		// #3754: _ and % are wildcards in a schema-level grant, so the live
		// line escapes them (and a backslash) and covers only the schema
		// typed. The line as typed is never live.
		const note = `-- In a GRANT, _ and % in a schema name stand for any character. Written \_ and \%, a line covers only the schema it names.`
		const partial = "-- Only where SELECT @@partial_revokes; answers 1 (MySQL 8.0.16 or later)"
		for _, k := range []string{"wildcard", "wildcards"} {
			if strings.Count(b(k), note) != 1 {
				t.Errorf("%s/%s: the block does not say, once, why the name has a backslash:\n%s", k, flavor, b(k))
			}
			if activeLine(b(k), sel("shop_eu")) {
				t.Errorf("%s/%s: the unescaped line, which also covers shopXeu, is live:\n%s", k, flavor, b(k))
			}
			// A MySQL with partial_revokes on reads the name as written,
			// so its block offers the unescaped line, commented, once per
			// name that was escaped. MariaDB has no such setting.
			plain := []string{"shop_eu"}
			if k == "wildcards" {
				plain = []string{"shop_eu", "a%b", `c\d`}
			}
			for _, n := range plain {
				want := 0
				if flavor == "mysql" {
					want = 1
				}
				if got := strings.Count(b(k), "-- "+sel(n)); got != want {
					t.Errorf("%s/%s: the commented line for %s shows %d time(s), want %d:\n%s", k, flavor, n, got, want, b(k))
				}
			}
			if strings.Contains(b(k), partial) != (flavor == "mysql") {
				t.Errorf("%s/%s: the partial_revokes line shows on MariaDB, or not on MySQL:\n%s", k, flavor, b(k))
			}
		}
		if strings.Contains(b("wildcards"), "-- "+sel("plain")) {
			t.Errorf("wildcards/%s: a name with no wildcard got a second line:\n%s", flavor, b("wildcards"))
		}
		t.Logf("%s, names with wildcards:\n%s", flavor, b("wildcards"))
		if strings.Contains(b("one"), "stand for any character") || strings.Contains(b("one"), "partial_revokes") {
			t.Errorf("one/%s: the wildcard note shows for a name with no wildcard:\n%s", flavor, b("one"))
		}
		// Amazon RDS: the health check reads one table of the mysql schema,
		// which no per-database grant covers. The live line when the RDS box
		// is ticked, a commented one otherwise, schemas typed or not.
		for _, k := range []string{"managed", "managedNone"} {
			if !activeLine(b(k), rds) {
				t.Errorf("%s/%s: no active grant on mysql.rds_configuration:\n%s", k, flavor, b(k))
			}
		}
		for _, k := range []string{"one", "none"} {
			if activeLine(b(k), rds) || !strings.Contains(b(k), "-- "+rds) {
				t.Errorf("%s/%s: the RDS line must be there, commented (the table exists on RDS only):\n%s", k, flavor, b(k))
			}
		}
		// The Connect screen's RDS box swaps the live line in; unticked, the
		// block does not say it twice.
		if strings.Contains(b("connectNone"), "rds_configuration") {
			t.Errorf("connectNone/%s: the RDS line shows beside the box that adds it:\n%s", flavor, b("connectNone"))
		}
		// With no password every line is commented, the scoped ones too.
		for _, k := range []string{"noPassword", "noPasswordNone"} {
			for _, l := range strings.Split(b(k), "\n") {
				if l != "" && !strings.HasPrefix(l, "--") {
					t.Errorf("%s/%s: a runnable line with no password: %q", k, flavor, l)
				}
			}
		}
		if !strings.Contains(b("noPassword"), "-- "+sel("shop")) {
			t.Errorf("noPassword/%s: the scoped line is gone from the commented block:\n%s", flavor, b("noPassword"))
		}
	}
}

// grantSelectOnEverything is a GRANT, live or commented out, that gives
// SELECT (alone or in a list) on every database (#3528). The REPLICATION and
// snapshot privileges exist only ON *.* and do not match.
var grantSelectOnEverything = regexp.MustCompile(`(?i)^\s*(--\s*)?GRANT\s[^;]*\bSELECT\b[^;]*\bON\s+\*\.\*`)

// TestGrantBlocksNeverGrantSelectOnEverything (#3528): whatever the form
// holds (user, password, the RDS box, either screen, any schemas), no line
// of the SQL the web interface shows grants SELECT ON *.*, commented lines
// included: a commented alternative is one keystroke from being run.
func TestGrantBlocksNeverGrantSelectOnEverything(t *testing.T) {
	for _, l := range []string{
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'dbtrail'@'%';",
		"-- GRANT SELECT ON *.* TO x;", "GRANT SELECT, SHOW VIEW ON *.* TO 'u'@'%';",
	} {
		if !grantSelectOnEverything.MatchString(l) {
			t.Fatalf("the rule misses %q", l)
		}
	}
	for _, l := range []string{
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';",
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'%';", "GRANT SELECT ON mysql.rds_configuration TO x;",
		"GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'%';",
	} {
		if grantSelectOnEverything.MatchString(l) {
			t.Fatalf("the rule flags %q", l)
		}
	}
	var blocks []map[string]string
	renderGrants(t, `
const all = [];
for (const [u, p, saved] of [["dbtrail", "Pw-1", false], ["", "", false], ["dbtrail", "", true], ["dbtrail", "", false], ["d\\b", "Pw-1", false]])
  for (const managed of [false, true]) for (const connect of [false, true])
    for (const s of [undefined, "", " , ", "shop", "shop,billing", "information_schema", "*", "shop\nother"])
      all.push(grantBlocks(u, p, saved, managed, connect, s));
console.log(JSON.stringify(all));`, &blocks)
	if len(blocks) != 5*2*2*8 {
		t.Fatalf("rendered %d blocks", len(blocks))
	}
	for _, b := range blocks {
		for flavor, text := range b {
			for _, l := range strings.Split(text, "\n") {
				if grantSelectOnEverything.MatchString(l) {
					t.Errorf("%s: a line grants SELECT on every database: %q\n%s", flavor, l, text)
				}
			}
		}
	}
}
