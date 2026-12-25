//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3775 against a real MySQL: a column's place written with a plus sign in
// ORDER BY or GROUP BY (+3, (+3), +(3), ++3) is the source's, which reads it
// as 3. The copy reads it as a constant and sorted by nothing. A place in
// parentheses alone is a place on both, and the copy answers it as it answers
// the bare number. The side column says who answered: live is MySQL, copy the
// copy.
func TestIntegrationSQLCompareOrderPosition(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	indexDSN := seedFlashbackIndex(t, "alice", time.Now().UTC().Truncate(time.Hour))
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)

	// name sorts otherwise by bytes than by MySQL's collation, tag holds a
	// sign the two weigh differently, and kind sorts by its place in the list.
	rows := func(side string) [][]string {
		return [][]string{
			{side, "1", "1", "b", "a_b", "small"},
			{side, "2", "2", "C", "aab", "big"},
			{side, "3", "3", "a", "a1", "medium"},
			{side, "4", "2", "D", "a-b", "big"},
		}
	}
	src := openRaw(t, sourceDSN)
	const create = "CREATE TABLE o (side VARCHAR(8) NOT NULL, id INT NOT NULL PRIMARY KEY, k INT, name VARCHAR(10) CHARACTER SET utf8mb4, tag VARCHAR(10) CHARACTER SET utf8mb4, kind ENUM('small','medium','big'))"
	if _, err := src.Exec(create); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows("live") {
		if _, err := src.Exec("INSERT INTO o VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := src.Exec("ANALYZE TABLE o"); err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if err := src.QueryRow("SHOW CREATE TABLE o").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{{name: "o", ddl: ddl + ";\n", rows: rows("live"), copyRows: rows("copy"), footer: true}})

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: time.Hour, ScanRows: 2}})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	portDSN := fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, ln.Addr().String(), srcName)

	cases := []struct {
		who, stmt string
	}{
		{"copy", "SELECT side, id, k FROM o ORDER BY 3, id"},
		{"copy", "SELECT side, id, k FROM o ORDER BY (3), id"},
		{"copy", "SELECT side, id, k FROM o ORDER BY (((3))) DESC, id"},
		{"copy", "SELECT side, id, k FROM o ORDER BY 03, id"},
		// Constants on both: nothing to sort by but what follows.
		{"copy", "SELECT side, id, k FROM o ORDER BY +-3, k, id"},
		{"copy", "SELECT side, id, k FROM o ORDER BY +3+0, k, id"},
		{"copy", "SELECT side, id, k FROM o ORDER BY 3+0, k, id"},
		{"copy", "SELECT side, id, k FROM o ORDER BY +k, id"},
		{"copy", "SELECT side, id, +3 FROM o ORDER BY k, id"},
		// A constant on MySQL, which the copy refuses as a place out of range.
		{"live", "SELECT side, id, k FROM o ORDER BY -3, k, id"},
		// Text, sorted as a bare number sorts it.
		{"copy", "SELECT side, id, name FROM o ORDER BY 3"},
		{"copy", "SELECT side, id, name FROM o ORDER BY (3)"},
		{"live", "SELECT side, id, k FROM o ORDER BY +3, id"},
		{"live", "SELECT side, id, k FROM o ORDER BY + 3, id"},
		{"live", "SELECT side, id, k FROM o ORDER BY (+3), id"},
		{"live", "SELECT side, id, k FROM o ORDER BY +(3), id"},
		{"live", "SELECT side, id, k FROM o ORDER BY ++3, id"},
		{"live", "SELECT side, id, k FROM o ORDER BY +03, id"},
		{"live", "SELECT side, id, k FROM o ORDER BY side, +3, id"},
		{"live", "SELECT side, id, k FROM o ORDER BY +3 DESC, id LIMIT 1"},
		{"live", "SELECT side, id, name FROM o ORDER BY +3"},
		{"live", "SELECT * FROM (SELECT side, id, k FROM o ORDER BY +3 DESC, id LIMIT 2) d ORDER BY id"},
		{"live", "SELECT side, id, k FROM o UNION ALL SELECT side, id, k FROM o ORDER BY +3, +2"},
		{"live", "SELECT side, COUNT(*) FROM o GROUP BY +1"},
		{"live", "SELECT side, k, COUNT(*) FROM o GROUP BY side, +2 ORDER BY k"},
		// Errors on MySQL, which the copy answered.
		{"error", "SELECT side, id, k FROM o ORDER BY +4, id"},
		{"error", "SELECT COUNT(*) FROM o GROUP BY +1"},
		{"error", "SELECT side, id, ROW_NUMBER() OVER (ORDER BY +3) FROM o ORDER BY id"},
		// Whoever answers, the parentheses change nothing.
		{"same", "SELECT side, id, tag FROM o ORDER BY 3|SELECT side, id, tag FROM o ORDER BY (3)"},
		{"same", "SELECT side, id, kind FROM o ORDER BY 3, id|SELECT side, id, kind FROM o ORDER BY (3), id"},
		{"same", "SELECT side, k / 7 FROM o ORDER BY 2|SELECT side, k / 7 FROM o ORDER BY (2)"},
		{"same", "SELECT side, k, COUNT(*) FROM o GROUP BY 1, 2 ORDER BY 2|SELECT side, k, COUNT(*) FROM o GROUP BY (1), (2) ORDER BY (2)"},
	}
	routed := openRaw(t, portDSN)
	live := openRaw(t, sourceDSN)
	mark := heavyMark(t, srv, ent.ID)
	for _, c := range cases {
		if c.who == "same" {
			bare, paren, _ := strings.Cut(c.stmt, "|")
			a := answerText(routed, bare)
			whyBare := mark()
			b := answerText(routed, paren)
			whyParen := mark()
			t.Logf("%s and %s: %s", whyBare, whyParen, b)
			if a != b || whyBare != whyParen || strings.HasPrefix(a, "ERROR ") {
				t.Errorf("%q:\n  %s: %s\n%q:\n  %s: %s\nwant the two alike", bare, whyBare, a, paren, whyParen, b)
			}
			continue
		}
		got, want := answerText(routed, c.stmt), answerText(live, c.stmt)
		why := mark()
		if c.who == "error" {
			if !strings.HasPrefix(want, "ERROR ") || got != want {
				t.Errorf("routed %q (%s):\n  got  %s\n  want %s, the source's own error", c.stmt, why, got, want)
			}
			continue
		}
		if !strings.HasPrefix(got, c.who+"|") {
			t.Errorf("routed %q (%s):\n  got  %s\n  want it answered by %s", c.stmt, why, got, c.who)
			continue
		}
		if strings.ReplaceAll(got, "copy|", "live|") != want {
			t.Errorf("routed %q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, why, got, want)
		}
	}
}
