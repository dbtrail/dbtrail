	// The steps end on the heavy query, as the start page's do: no step
	// after it, and none of the earlier story's undo step.
	if i, j := strings.Index(r.out, "Then send heavy queries"), strings.LastIndex(r.out, "\n  3  "); j < 0 || i < j {
		t.Errorf("the heavy query does not come after the steps:\n%s", r.out)
	}
	for _, gone := range []string{oldPromise, "  5  ", "  6  ", package installer

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The promise the installer's banner makes, word for word the headline of the
// README's header and of the dbtrail.com home page (#2637; before it, the undo
// sentence of #1799 and #1807).
const promise = "Heavy MySQL queries, from minutes to seconds."

// The undo sentence the banner made before #2637. The README still says it
// where it describes undo; the installer's banner must not lead with it again.
const oldPromise = "DBTrail keeps every change on your MySQL server, before and after, and writes the SQL that undoes the ones you didn't want."

// The start page every onboarding surface points at.
const startPage = "https://www.dbtrail.com/docs/quickstart/"

// The one sentence that tells a reader the command line and the web
// interface use two words for one thing. It lives in docs/quickstart.md and
// nowhere else, so the rest of the docs never teach the second word.
const bridge = "The command line calls a snapshot a baseline."

// ── the word list ─────────────────────────────────────────────────────────
//
// The closed word list for the first run lives ONCE, in
// test/console-e2e/first_run_scoreboard.mjs (BANNED_FORMS). That file is
// canonical: the first-run walk counts it on every screen and CI ratchets
// on the count. This test reads the same object out of that file instead of
// keeping a second copy that could drift from it, and bannedForms fails if
// the object stops being readable, so a reshaped list turns this red rather
// than turning the check off.

var (
	bannedFormsRE = regexp.MustCompile(`(?s)const BANNED_FORMS = \{\n(.*?)\n\};`)
	bannedLineRE  = regexp.MustCompile(`^\s*([a-z]+): \[((?:"[a-z]+"(?:, )?)+)\],\s*$`)
	quotedRE      = regexp.MustCompile(`"([a-z]+)"`)
)

// bannedForms returns every banned form, mapped to the word it belongs to.
func bannedForms(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "console-e2e", "first_run_scoreboard.mjs"))
	if err != nil {
		t.Fatal(err)
	}
	m := bannedFormsRE.FindSubmatch(b)
	if m == nil {
		t.Fatal("first_run_scoreboard.mjs has no `const BANNED_FORMS = {...};` block this test can read; " +
			"the word list moved or changed shape, so update bannedForms to read it again")
	}
	forms := map[string]string{}
	words := 0
	for _, line := range strings.Split(string(m[1]), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		lm := bannedLineRE.FindStringSubmatch(line)
		if lm == nil {
			t.Fatalf("BANNED_FORMS line %q is not `word: [\"form\", ...],`; every line must be read, "+
				"or a word would silently drop out of this check", line)
		}
		words++
		self := false
		for _, q := range quotedRE.FindAllStringSubmatch(lm[2], -1) {
			forms[q[1]] = lm[1]
			self = self || q[1] == lm[1]
		}
		if !self {
			t.Fatalf("BANNED_FORMS[%q] does not list the word itself among its forms", lm[1])
		}
	}
	if words == 0 {
		t.Fatal("BANNED_FORMS read as empty")
	}
	return forms
}

func TestWordList_isReadFromTheWalksScoreboard(t *testing.T) {
	forms := bannedForms(t)
	// A spot check that the read found the real list and not a fragment:
	// the first and last words, and an inflection.
	for form, word := range map[string]string{"index": "index", "stream": "stream", "backups": "backup"} {
		if forms[form] != word {
			t.Errorf("the list read from the scoreboard does not map %q to %q (got %q)", form, word, forms[form])
		}
	}
}

// "database" is not on the walk's list: the web interface still says it in
// fixed phrases the walk counts (the Snapshots redesign names them), and
// adding it there would move the walk's ratchet. The onboarding text this
// package owns uses "your MySQL" and "server" instead. The one fixed phrase
// it needs is a button's name, which the reader has to find on the screen
// exactly as written.
var databaseFixedPhrases = []string{"Read database now"}

var (
	urlRE      = regexp.MustCompile(`https?://\S+`)
	databaseRE = regexp.MustCompile(`(?i)\bdatabases?\b`)
	// A line that is something to run. The text after a # on it is a
	// comment a person reads, so it is still a sentence.
	commandRE = regexp.MustCompile(`^(docker compose |docker-compose |docker exec |curl -|cd )`)
)

// sentenceHits returns every banned word or em dash in the sentences of
// text, with the command part of command lines, URLs and the given paths
// left out: they are copied, not read, and a path under a temporary folder
// must not decide the result.
func sentenceHits(t *testing.T, text string, paths ...string) []string {
	t.Helper()
	forms := bannedForms(t)
	var hits []string
	for _, line := range strings.Split(text, "\n") {
		for _, p := range paths {
			line = strings.ReplaceAll(line, p, "")
		}
		line = strings.TrimSpace(line)
		if commandRE.MatchString(line) {
			c := strings.Index(line, "#")
			if c < 0 {
				continue
			}
			line = line[c+1:]
		}
		line = urlRE.ReplaceAllString(line, "")
		if strings.Contains(line, "—") {
			hits = append(hits, "em dash in: "+line)
		}
		for _, w := range regexp.MustCompile(`[A-Za-z]+`).FindAllString(line, -1) {
			if word, ok := forms[strings.ToLower(w)]; ok && isWholeWord(line, w) {
				hits = append(hits, word+" in: "+line)
			}
		}
		rest := line
		for _, p := range databaseFixedPhrases {
			rest = strings.ReplaceAll(rest, p, "")
		}
		if databaseRE.MatchString(rest) {
			hits = append(hits, "database in: "+line)
		}
	}
	return hits
}

// isWholeWord mirrors the scoreboard's \b boundaries: "index_dsn" and
// "INDEX_DSN" run on into an underscore and are identifiers, not words.
func isWholeWord(line, w string) bool {
	re := regexp.MustCompile(`(^|[^A-Za-z0-9_])` + regexp.QuoteMeta(w) + `($|[^A-Za-z0-9_])`)
	return re.MatchString(line)
}

func TestWordList_sentenceHitsSeesWhatItShould(t *testing.T) {
	for _, tc := range []struct {
		line string
		want int
	}{
		{"Open the console.", 1},
		{"Backups are kept.", 1},
		{"Nothing here — at all.", 1},
		{"docker compose logs -f bintrail   # see what it is doing", 0},
		{"docker compose logs -f bintrail   # watch the stream", 2},
		{"cd /tmp/x/index", 0},
		// A status line that starts with the word docker is not a command.
		{"docker ✓   docker compose ✓   daemon ✓", 1},
		{"Set INDEX_DSN in .env.", 0},
		{"See https://example.com/console/index for more.", 0},
		{"The trackpad works.", 0},
		{"your database", 1},
		{"Your MySQL server.", 0},
	} {
		if got := len(sentenceHits(t, tc.line)); got != tc.want {
			t.Errorf("%q: %d hits, want %d: %v", tc.line, got, tc.want, sentenceHits(t, tc.line))
		}
	}
}

// Everything a clean install prints is read by the person installing: the
// banner, the progress lines and the end text. None of it may use a word
// from the list, and the end text says what to have at hand, where the
// history lives, how to stop, and where the start page is.
func TestInstaller_aCleanRunSpeaksTheWordList(t *testing.T) {
	// The default run, and the successful runs that print extra lines: a
	// port chosen by hand (the start page shows how) and a metrics port
	// moved because 9090 was taken.
	// Without the dbtrail command the steps are the web interface's, so
	// that run is read too.
	for _, env := range [][]string{nil, {"DBTRAIL_PORT=8091"}, {"BUSY_PORTS=9090"}, {"STUB_NO_CLI=1"}} {
		t.Run(strings.Join(append([]string{"default"}, env...), " "), func(t *testing.T) {
			cleanRunSpeaksTheWordList(t, env...)
		})
	}
}

// The installer's refusals and warnings are read too, by the person whose
// install just stopped. Every one the stand-ins can reach is checked: a taken
// port, a taken chosen metrics port, Docker stopped, Compose missing, and a
// re-run over an existing stack. Not reached: Docker not installed (the
// stand-in cannot be absent) and DBTrail never answering (a three-minute
// wait).
func TestInstaller_refusalsAndWarningsSpeakTheWordList(t *testing.T) {
	existing := t.TempDir()
	if err := os.WriteFile(filepath.Join(existing, "docker-compose.yml"), []byte("services: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		env  []string
		want string
	}{
		{"console port taken", []string{"BUSY_PORTS=8090 8091"}, "already in use"},
		{"chosen metrics port taken", []string{"BUSY_PORTS=9095", "DBTRAIL_METRICS_PORT=9095"}, "already in use"},
		{"Docker stopped", []string{"STUB_DOCKER_DOWN=1"}, "Docker isn't running"},
		{"Compose missing", []string{"STUB_NO_COMPOSE=1"}, "Docker Compose is not available"},
		{"image download failed", []string{"STUB_PULL_FAIL=1"}, "could not download the images"},
		{"newest release not found", []string{"STUB_RELEASE_FAIL=1"}, "Couldn't find the newest DBTrail release"},
		{"newest release unreadable", []string{"STUB_RELEASE_BODY=<html>sign in</html>"}, "did not name a release"},
		{"tag with a v", []string{"BINTRAIL_TAG=v0.128.0"}, "tagged without it"},
		{"a branch for DBTRAIL_REF", []string{"DBTRAIL_REF=main"}, "is not a release"},
		{"re-run over an existing stack", []string{"DBTRAIL_DIR=" + existing, "DBTRAIL_PORT=8095", "DBTRAIL_METRICS_PORT=9095"}, "ignored"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := install(t, tc.env...)
			if !strings.Contains(r.out, tc.want) {
				t.Fatalf("the run did not reach the path it tests (no %q):\n%s", tc.want, r.out)
			}
			for _, h := range sentenceHits(t, r.out, r.dir, existing) {
				t.Errorf("banned in a sentence the installer prints: %s", h)
			}
		})
	}
}

func cleanRunSpeaksTheWordList(t *testing.T, env ...string) {
	r := install(t, env...)
	if r.failed || !isUp(r.out) {
		t.Fatalf("the clean install did not finish:\n%s", r.out)
	}
	if n := strings.Count(r.out, "\n"); n < 20 {
		t.Fatalf("the clean install printed only %d lines; the check below would prove nothing:\n%s", n, r.out)
	}
	for _, h := range sentenceHits(t, r.out, r.dir) {
		t.Errorf("banned in a sentence the installer prints: %s", h)
	}
	for _, e := range env {
		if port, ok := strings.CutPrefix(e, "DBTRAIL_PORT="); ok {
			if !strings.Contains(r.out, "DBTrail will answer on port "+port) {
				t.Errorf("a chosen port is not said:\n%s", r.out)
			}
		}
	}
	wants := []string{
		promise,
		startPage,
		"your MySQL",
		"host and port",
		"a MySQL login that can create users",
		"Docker volumes",
		"docker compose down",
	}
	// With the dbtrail command the steps are its commands; without it, the
	// web interface's buttons, named as the screens name them.
	if slices.Contains(env, "STUB_NO_CLI=1") {
		wants = append(wants, "Find it", "I ran it", "Read database now", "MySQL clients", "Turn on", "Then send heavy queries to that mysql line.")
	} else {
		wants = append(wants, "dbtrail server add -h <host> -u dbtrail -p", "dbtrail snapshot run <name>", "dbtrail port status", "Browser: ", "Then send heavy queries to the mysql line from step 2")
	}
	for _, want := range wants {
		if !strings.Contains(r.out, want) {
			t.Errorf("the clean install does not say %q:\n%s", want, r.out)
		}
	}
	// The steps end on the heavy query, as the start page's do: no step
	// after it, and none of the earlier story's undo step.
	if i, j := strings.Index(r.out, "Then send heavy queries"), strings.LastIndex(r.out, "\n  3  "); j < 0 || i < j {
		t.Errorf("the heavy query does not come after the steps:\n%s", r.out)
	}
	for _, gone := range []string{oldPromise, "  6  ", "First change", "with an Undo"} {
		if strings.Contains(r.out, gone) {
			t.Errorf("the clean install still says %q:\n%s", gone, r.out)
		}
	}
	if strings.Contains(r.out, "github.com/dbtrail") {
		t.Errorf("the clean install points at the GitHub repository instead of the start page:\n%s", r.out)
	}
}

// The README speaks to both doors, so its header names no database: its
// promise is readmePromise, the headline of the header image and the first
// words of that image's alt text (#3319). The installer's banner keeps its own
// door's promise (promise, pgPromise).
const readmePromise = "Heavy reports, from minutes to seconds."

func TestPromise_theREADMEMakesItsPromise(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	readme := string(b)
	if !strings.Contains(readme, `alt="`+readmePromise) {
		t.Errorf("README.md's header image does not open with its promise word for word: %q", readmePromise)
	}
	// Both images of the header exist: GitHub shows the one of the reader's theme.
	for _, img := range []string{"docs/img/dbtrailheader-dark.png", "docs/img/dbtrailheader-light.png"} {
		if !strings.Contains(readme, img) {
			t.Errorf("README.md does not name %s", img)
		}
		if _, err := os.Stat(filepath.Join("..", "..", img)); err != nil {
			t.Errorf("%s: %v", img, err)
		}
	}
	// A door per database, and the line under the header names neither.
	for _, door := range []string{"](#postgresql)", "](#mysql-and-mariadb)", "\n## PostgreSQL\n", "\n## MySQL and MariaDB\n", "install-postgres.sh"} {
		if !strings.Contains(readme, door) {
			t.Errorf("README.md has no %q", door)
		}
	}
	if !strings.Contains(readme, startPage) {
		t.Errorf("README.md does not link the start page %s", startPage)
	}
	for _, gone := range []string{"no locks", "no schema changes"} {
		if strings.Contains(strings.ToLower(readme), gone) {
			t.Errorf("README.md still says %q", gone)
		}
	}
}

// The bridge sentence is in the command-line quickstart and in no other
// page of this repository.
func TestBridge_onlyTheCommandLineQuickstartCarriesIt(t *testing.T) {
	root := filepath.Join("..", "..")
	var pages []string
	for _, glob := range []string{"*.md", "docs/*.md", "docs/*/*.md", "deploy/*.md", ".github/*.md"} {
		m, err := filepath.Glob(filepath.Join(root, glob))
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, m...)
	}
	pages = append(pages, filepath.Join(root, "install.sh"))
	found := 0
	for _, p := range pages {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		n := strings.Count(string(b), bridge)
		rel, _ := filepath.Rel(root, p)
		switch {
		case rel == filepath.Join("docs", "quickstart.md") && n != 1:
			t.Errorf("docs/quickstart.md carries the bridge sentence %d times, want once", n)
		case rel != filepath.Join("docs", "quickstart.md") && n > 0:
			t.Errorf("%s carries the bridge sentence; only docs/quickstart.md may", rel)
		}
		found += n
	}
	if len(pages) < 10 {
		t.Fatalf("found only %d pages to look in; the globs are wrong", len(pages))
	}
	if found == 0 {
		t.Error("no page carries the bridge sentence")
	}
}
