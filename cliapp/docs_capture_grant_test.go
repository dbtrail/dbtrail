package cliapp

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// #3528: no page suggests granting SELECT on every database. SELECT ON *.*
// also covers MySQL's own mysql schema, password hashes included, and every
// database DBTrail does not record, while capture needs SELECT only on the
// databases it records. The pages may still SAY what SELECT ON *.* does, in
// prose: a reader who wants every database recorded with no list is told
// what it also exposes. What they may not do is hand over a GRANT line for it,
// live or commented out (a comment is one keystroke from being run).

// grantSelectOnEverything is a GRANT line, live or commented out, that gives
// SELECT (alone or in a list) on every database. The REPLICATION and snapshot
// privileges exist only ON *.* and do not match; neither does prose.
var grantSelectOnEverything = regexp.MustCompile(`(?i)^\s*(--\s*)?GRANT\s[^;]*\bSELECT\b[^;]*\bON\s+\*\.\*`)

// grantPagesExempt are pages that record what was run rather than suggest
// what to run: the changelog says what an older version suggested, and a
// benchmark page lists the accounts its measurement used.
func grantPagesExempt(rel string) bool {
	return rel == "docs/CHANGELOG.md" || strings.HasPrefix(rel, "docs/changelog.d/") || strings.HasPrefix(rel, "docs/benchmarks/")
}

func TestGrantSelectOnEverythingRuleForPages(t *testing.T) {
	for l, want := range map[string]bool{
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'dbtrail'@'%';": true,
		"  -- GRANT SELECT, SHOW VIEW ON *.* TO 'dbtrail'@'%';":                         true,
		"grant select on *.* to u;":                                                     true,
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';":          false,
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'%';":                         false,
		"GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'%';":                  false,
		"GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';":                     false,
		"and name it (`server edit --schemas`). `SELECT ON *.*` records every":          false,
		"**Every database, with no list.** `GRANT SELECT, SHOW VIEW ON *.*` in place":   false,
	} {
		if got := grantSelectOnEverything.MatchString(l); got != want {
			t.Errorf("%q: match = %v, want %v", l, got, want)
		}
	}
}

func TestPagesNeverSuggestSelectOnEverything(t *testing.T) {
	checked := 0
	for _, page := range publishedPages(t) {
		rel, err := filepath.Rel("..", page)
		if err != nil {
			t.Fatal(err)
		}
		rel = filepath.ToSlash(rel)
		if grantPagesExempt(rel) {
			continue
		}
		b, err := os.ReadFile(page)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		for i, l := range strings.Split(string(b), "\n") {
			if grantSelectOnEverything.MatchString(l) {
				t.Errorf("%s:%d suggests SELECT on every database; grant it per database instead (GRANT SELECT, SHOW VIEW ON `shop`.*): %s", rel, i+1, strings.TrimSpace(l))
			}
		}
	}
	// The two pages the capture account is set up from must be among those read.
	if checked < 30 {
		t.Fatalf("read only %d pages", checked)
	}
	for _, p := range []string{"docs/quickstart.md", "docs/streaming.md"} {
		b, err := os.ReadFile(filepath.Join("..", filepath.FromSlash(p)))
		if err != nil {
			t.Fatal(err)
		}
		s := string(b)
		// What the narrow grant costs, said next to it.
		if !strings.Contains(s, "A database created later is not recorded until you grant it") {
			t.Errorf("%s: nothing says a database created later is not recorded until it is granted", p)
		}
		if !strings.Contains(s, "GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'%';") {
			t.Errorf("%s: no per-database SELECT line for the capture account", p)
		}
	}
}
