package cliapp

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// #3528: no page suggests granting SELECT (or every privilege) on every
// database. SELECT ON *.* also covers MySQL's own mysql schema, password
// hashes included, and every database DBTrail does not record, while capture
// needs SELECT only on the databases it records. A page may still SAY what
// SELECT ON *.* does, for a reader who wants every database recorded with no
// list; each line that does is named in everyDatabaseLines below, so a new one
// is a decision, not an accident.

var (
	// A GRANT anywhere on the line (a code block, a table cell, a sentence)
	// that gives SELECT or ALL on *.*, in any case, live or commented out.
	grantOnEverything = regexp.MustCompile("(?i)\\bgrant\\b[^;]*\\b(select|all)\\b[^;]*\\bon\\s+`?\\*\\.\\*")
	// The privilege written as SQL with no GRANT before it on the line, as in
	// "give it `SELECT ON *.*`" or a cell that reads `ALL PRIVILEGES ON *.*`.
	privilegeOnEverything = regexp.MustCompile("\\b(SELECT|ALL)\\b[^;]*\\bON\\s+`?\\*\\.\\*")
)

// suggestsEverything is the rule: either form matches. The REPLICATION and
// snapshot privileges, which exist only ON *.*, do not.
func suggestsEverything(line string) bool {
	return grantOnEverything.MatchString(line) || privilegeOnEverything.MatchString(line)
}

// everyDatabaseLines are the lines that name SELECT ON *.* on purpose: each
// says what it records and what else it exposes, or that the capture account
// may hold it. Page, then a piece of the line only it has. An entry no line
// matches fails, so the list cannot outlive what it excuses.
var everyDatabaseLines = map[string][]string{
	"docs/quickstart.md":     {"`SELECT ON *.*` records every"},
	"docs/streaming.md":      {"**Every database, with no list.**", "which with `SELECT ON *.*` includes the `mysql` schema, password hashes included."},
	"docs/docker.md":         {"whatever capture needs, which with `SELECT ON *.*` includes the `mysql`"},
	"docs/time-travel-sql.md": {"the port: it reads whatever capture needs, which with `SELECT ON *.*`"},
}

// grantPagesExempt are pages that record what was run rather than suggest
// what to run: the changelog says what an older version suggested, and a
// benchmark page lists the accounts its measurement used.
func grantPagesExempt(rel string) bool {
	return rel == "docs/CHANGELOG.md" || strings.HasPrefix(rel, "docs/changelog.d/") || strings.HasPrefix(rel, "docs/benchmarks/")
}

func TestSuggestsEverythingRule(t *testing.T) {
	for l, want := range map[string]bool{
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'dbtrail'@'%';": true,
		"  -- GRANT SELECT, SHOW VIEW ON *.* TO 'dbtrail'@'%';":                         true,
		"grant select on *.* to u;":                                                     true,
		"GRANT ALL ON *.* TO 'dbtrail'@'%';":                                            true,
		"GRANT ALL PRIVILEGES ON `*`.* TO x":                                            false,
		"| Source user | `REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.*` |":      true,
		"- give the user `SELECT ON *.*` so it reads everything":                        true,
		"| Grants | `GRANT ALL PRIVILEGES ON *.*` |":                                    true,
		"Grant it `ALL ON *.*` and go":                                                  true,
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';":          false,
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'%';":                         false,
		"GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'%';":                  false,
		"GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';":                     false,
		"GRANT LOCK TABLES ON *.* TO 'dbtrail'@'%';":                                    false,
		"Run all the lines; the second grants on *.* nothing it reads.":                 false,
	} {
		if got := suggestsEverything(l); got != want {
			t.Errorf("%q: match = %v, want %v", l, got, want)
		}
	}
}

func TestPagesNeverSuggestSelectOnEverything(t *testing.T) {
	checked := 0
	used := map[string]bool{}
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
	line:
		for i, l := range strings.Split(string(b), "\n") {
			if !suggestsEverything(l) {
				continue
			}
			for _, ok := range everyDatabaseLines[rel] {
				if strings.Contains(l, ok) {
					used[rel+"\x00"+ok] = true
					continue line
				}
			}
			t.Errorf("%s:%d suggests SELECT or ALL on every database; grant it per database instead (GRANT SELECT, SHOW VIEW ON `shop`.*), or, if the line explains the every-database option on purpose, add it to everyDatabaseLines: %s", rel, i+1, strings.TrimSpace(l))
		}
	}
	for rel, oks := range everyDatabaseLines {
		for _, ok := range oks {
			if !used[rel+"\x00"+ok] {
				t.Errorf("everyDatabaseLines: no line of %s holds %q; remove the entry", rel, ok)
			}
		}
	}
	if checked < 30 {
		t.Fatalf("read only %d pages", checked)
	}
	// The two pages the capture account is set up from.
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
		// On RDS and Aurora the source check reads one table of the mysql schema.
		if !strings.Contains(s, "GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';") {
			t.Errorf("%s: no mysql.rds_configuration line for RDS and Aurora", p)
		}
	}
}
