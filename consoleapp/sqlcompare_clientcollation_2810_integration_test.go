//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #2810 against a real MySQL: the routing port forwards under the collation
// and character set the client's handshake asked for, as a connection to
// MySQL itself gets them. It forwarded under utf8mb4_0900_ai_ci whatever was
// asked: '10:47' < '1045' was true through the port and false directly under
// go-sql-driver's default (utf8mb4_general_ci), and a latin1 client read a
// stored é as C3 A9 instead of E9. The copy answers only a session whose
// collation compares as it does (utf8mb4_0900_ai_ci or utf8mb4_unicode_ci);
// on any other MySQL answers.
func TestIntegrationSQLCompareClientCollation(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	clientCollation(t, srcDB, srcName, testutil.IntegrationDSN(srcName), false)
}

// The same against a MariaDB source, compared with MariaDB itself: what each
// collation maps to there is logged, not assumed. A test of its own, with
// MariaDB in its name: the MariaDB job picks its tests by name.
func TestIntegrationSQLCompareClientCollationMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	clientCollation(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true", true)
}

// withCollation is dsn asking for collation in its handshake ("" leaves the
// driver's default, utf8mb4_general_ci).
func withCollation(dsn, collation string) string {
	if collation == "" {
		return dsn
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return dsn + sep + "collation=" + collation
}

func clientCollation(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string, mariadb bool) {
	now := time.Now().UTC().Truncate(time.Second)
	indexDSN := seedFlashbackIndex(t, "alice", now.Truncate(time.Hour))
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)

	// A row at 10:47 (the text '10:47' compared with '1045'), an é and an ß.
	rows := func(side string) [][]string {
		return [][]string{
			{"1", "1", side, "2026-01-01 10:47:00", "é"},
			{"2", "2", side, "2026-01-01 09:00:00", "ß"},
			{"3", "3", side, "2026-01-01 11:00:00", "b"},
		}
	}
	src := openRaw(t, sourceDSN)
	if _, err := src.Exec("CREATE TABLE ev (id INT NOT NULL PRIMARY KEY, k INT, side VARCHAR(8), dt DATETIME, s VARCHAR(8)) DEFAULT CHARSET=utf8mb4"); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows("live") {
		if _, err := src.Exec("INSERT INTO ev VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := src.Exec("ANALYZE TABLE ev"); err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if err := src.QueryRow("SHOW CREATE TABLE ev").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	// #2917: a table of plain text, for statements and answers with a
	// four-byte character (an emoji), which utf8mb3 does not have. The
	// character is never stored: a stored one keeps every statement reading
	// its column on MySQL for another reason (#2533).
	emoRows := func(side string) [][]string {
		return [][]string{
			{"1", "1", side, "plain"},
			{"2", "2", side, "b"},
			{"3", "3", side, "c"},
		}
	}
	if _, err := src.Exec("CREATE TABLE emo (id INT NOT NULL PRIMARY KEY, k INT, side VARCHAR(8), s VARCHAR(8)) DEFAULT CHARSET=utf8mb4"); err != nil {
		t.Fatal(err)
	}
	for _, r := range emoRows("live") {
		if _, err := src.Exec("INSERT INTO emo VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := src.Exec("ANALYZE TABLE emo"); err != nil {
		t.Fatal(err)
	}
	var emoDDL string
	if err := src.QueryRow("SHOW CREATE TABLE emo").Scan(&name, &emoDDL); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{
		{name: "ev", ddl: ddl + ";\n", rows: rows("live"), copyRows: rows("copy"), footer: true},
		{name: "emo", ddl: emoDDL + ";\n", rows: emoRows("live"), copyRows: emoRows("copy"), footer: true},
	})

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
	portDSN := fmt.Sprintf("%s:tok@tcp(%s)/%s", ent.ID, ln.Addr().String(), srcName)
	liveDSN := strings.Replace(sourceDSN, "?parseTime=true", "", 1)

	const session = "SELECT @@collation_connection, @@character_set_client, @@character_set_connection, @@character_set_results"
	// Answered by MySQL on every connection: a system variable.
	sameEverywhere := []string{
		session,
		"SELECT '10:47' < '1045', 'ß' = 'ss', 'a' = 'á', @@version <> ''",
		"SELECT MIN(side), COUNT(*) FROM ev WHERE DATE_FORMAT(dt, '%H:%i') < '1045' AND @@version <> ''",
		"SELECT side, HEX(s), s FROM ev WHERE @@version <> '' ORDER BY k",
	}
	// What the copy answers on a session that compares as it does: ORDER BY
	// k, a column with no index, so the plan reads the whole table.
	// Not s: a letter with an accent there keeps any statement reading it on
	// MySQL.
	const copyRead = "SELECT side, dt FROM ev ORDER BY k"
	// copyReadText is copyRead with an ASCII string literal: the copy answers
	// it under a collation that compares as it does, and since #3718 under
	// the measured general_ci behavior too (equality and ordering against a
	// column are alike there).
	const copyReadText = "SELECT side, dt FROM ev WHERE side > '0' ORDER BY k"
	// generalCI says the source's session has the measured _general_ci
	// behavior, which the copy reads from the collation probe (11001).
	generalCI := func(db *sql.DB) bool {
		switch answerText(db, "SELECT @@collation_connection") {
		case "utf8mb4_general_ci", "utf8mb3_general_ci":
			return true
		}
		return false
	}
	// comparesAsCopy says the session on db compares literals as the copy
	// is documented against (the port's own probe, its first four
	// comparisons), whatever its collation is called: a MariaDB after 11.4
	// gives a client that asks for utf8_general_ci utf8mb3_uca1400_ai_ci
	// (character_set_collations), which does.
	comparesAsCopy := func(db *sql.DB) bool {
		return answerText(db, "SELECT CONCAT('a' = 'A', 'a' = 'á', 'ß' = 'ss', 'a' = 'ａ')") == "1111"
	}
	// The copy answers copyRead when the session the SOURCE gives this client
	// sends utf8mb4 and reads the statement as utf8mb4 (the session
	// read-back's rule), read from the direct connection. Its collation does
	// not decide it: copyRead has no string literal and no function that
	// returns text, which the copy answers under any collation (#2836).
	cases := []struct{ collation string }{
		{""}, // go-sql-driver's default: utf8mb4_general_ci
		{"utf8mb4_general_ci"},
		{"utf8mb4_bin"},
		{"latin1_swedish_ci"},
		{"binary"},
		{"utf8mb4_unicode_ci"},
		{"utf8mb4_0900_ai_ci"},
		// The MariaDB command-line client's handshake (#2917): utf8mb3,
		// whose default collation is not one the copy compares as.
		{"utf8_general_ci"},
	}
	for _, c := range cases {
		label := c.collation
		if label == "" {
			label = "(driver default)"
		}
		open := openRaw
		if c.collation == "" {
			// openRaw would ask for testCollation.
			open = openDriverDefault
		}
		port := open(t, withCollation(portDSN, c.collation))
		live := open(t, withCollation(liveDSN, c.collation))
		for _, stmt := range sameEverywhere {
			got, want := answerText(port, stmt), answerText(live, stmt)
			t.Logf("%-20s port %-70.200s %s", label, got, stmt)
			if strings.HasPrefix(want, "ERROR ") {
				t.Errorf("%s: the source refused %q: %s", label, stmt, want)
				continue
			}
			if strings.ReplaceAll(got, "copy|", "live|") != want {
				t.Errorf("%s: %q through the port:\n  got  %s\n  want %s, the source's own answer", label, stmt, got, want)
			}
		}
		liveSession := strings.Split(answerText(live, session), "|")
		wantWho := "live"
		// utf8mb3 is the same bytes below U+10000 (#2917), and ev holds
		// nothing above.
		wide := map[string]bool{"utf8mb4": true, "utf8mb3": true, "utf8": true}
		if len(liveSession) == 4 && wide[liveSession[2]] && wide[liveSession[3]] {
			wantWho = "copy"
		}
		got, want := answerText(port, copyRead), answerText(live, copyRead)
		t.Logf("%-20s port %-70.200s %s (session %v)", label, got, copyRead, liveSession)
		who := "live"
		if strings.Contains(got, "copy|") {
			who = "copy"
		}
		if who != wantWho {
			t.Errorf("%s: %q answered by %s, want %s (the source's session is %v)", label, copyRead, who, wantWho, liveSession)
		}
		if strings.ReplaceAll(got, "copy|", "live|") != want {
			t.Errorf("%s: %q through the port:\n  got  %s\n  want %s, the source's own answer", label, copyRead, got, want)
		}
		if wantWho == "copy" && !comparesAsCopy(live) && !generalCI(live) {
			wantWho = "live"
		}
		got, want = answerText(port, copyReadText), answerText(live, copyReadText)
		t.Logf("%-20s port %-70.200s %s", label, got, copyReadText)
		if who := map[bool]string{true: "copy", false: "live"}[strings.Contains(got, "copy|")]; who != wantWho {
			t.Errorf("%s: %q answered by %s, want %s (the source's session is %v)", label, copyReadText, who, wantWho, liveSession)
		}
		if strings.ReplaceAll(got, "copy|", "live|") != want {
			t.Errorf("%s: %q through the port:\n  got  %s\n  want %s, the source's own answer", label, copyReadText, got, want)
		}
	}

	// #2917: under utf8mb3 the copy answers, except a statement with a
	// character utf8mb3 does not have. A string literal outside printable
	// ASCII is MySQL's under any session already (#2533), so the character
	// is put in a comment, which MySQL skips and the copy reads past: under
	// utf8mb4 the copy answers that statement, so its refusal under utf8mb3
	// is this rule's. A string literal is the copy's only under a session
	// that compares as the copy does (#2836), read from the source
	// ("literal"): utf8_unicode_ci does, utf8_general_ci does not on MySQL
	// and on MariaDB up to 11.4, and a later MariaDB gives that client
	// utf8mb3_uca1400_ai_ci, which does.
	const (
		emoNoText    = "SELECT side, k FROM emo ORDER BY k"
		emoComment   = "SELECT side, k FROM emo /* \U0001F600 */ ORDER BY k"
		asciiLiteral = "SELECT side, k FROM emo WHERE s <> 'zz' ORDER BY k"
	)
	for _, c := range []struct{ collation, stmt, wantWho string }{
		{"utf8mb4_unicode_ci", emoNoText, "copy"},
		{"utf8mb4_unicode_ci", emoComment, "copy"},
		{"utf8mb4_unicode_ci", asciiLiteral, "literal"},
		{"utf8_general_ci", emoNoText, "copy"},
		{"utf8_general_ci", emoComment, "live"},
		{"utf8_general_ci", asciiLiteral, "literal"},
		{"utf8_unicode_ci", emoNoText, "copy"},
		{"utf8_unicode_ci", emoComment, "live"},
		{"utf8_unicode_ci", asciiLiteral, "literal"},
	} {
		port := openRaw(t, withCollation(portDSN, c.collation))
		live := openRaw(t, withCollation(liveDSN, c.collation))
		wantWho := c.wantWho
		if wantWho == "literal" {
			// #3718: an ASCII literal is the copy's under a collation that
			// compares as it does, and under the measured general_ci one.
			wantWho = map[bool]string{true: "copy", false: "live"}[comparesAsCopy(live) || generalCI(live)]
		}
		got, want := answerText(port, c.stmt), answerText(live, c.stmt)
		t.Logf("%-20s port %-70.200s %s (source %s)", c.collation, got, c.stmt, answerText(live, session))
		if who := map[bool]string{true: "copy", false: "live"}[strings.Contains(got, "copy|")]; who != wantWho {
			t.Errorf("%s: %q answered by %s, want %s", c.collation, c.stmt, who, wantWho)
		}
		if strings.ReplaceAll(got, "copy|", "live|") != want {
			t.Errorf("%s: %q through the port:\n  got  %s\n  want %s, the source's own answer", c.collation, c.stmt, got, want)
		}
	}
	// An answer with such a character, on a session whose results alone are
	// utf8mb3: MySQL sends it as '?', and so does the port. (The literal
	// keeps it on MySQL already, #2533; the port's own check of the copy's
	// answers is covered in internal/shim.)
	const emoOut = "SELECT side, k, 'x\U0001F600' AS e FROM emo ORDER BY k"
	for _, cs := range []string{"utf8mb4", "utf8mb3"} {
		pc, err := openRaw(t, portDSN).Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		lc, err := openRaw(t, liveDSN).Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, cn := range []*sql.Conn{pc, lc} {
			if _, err := cn.ExecContext(context.Background(), "SET character_set_results = "+cs); err != nil {
				t.Fatal(err)
			}
		}
		got, want := connAnswer(t, pc, emoOut), connAnswer(t, lc, emoOut)
		t.Logf("results %-8s port %-70.200s %s (source %s)", cs, got, emoOut, connAnswer(t, lc, session))
		if strings.ReplaceAll(got, "copy|", "live|") != want {
			t.Errorf("results %s: %q through the port:\n  got  %s\n  want %s, the source's own answer", cs, emoOut, got, want)
		}
		pc.Close()
		lc.Close()
	}

	// A SET NAMES of the client's own, later: the copy answers once the
	// session compares as it does, on the one connection.
	ctxT := context.Background()
	pconn, err := openRaw(t, withCollation(portDSN, "utf8mb4_general_ci")).Conn(ctxT)
	if err != nil {
		t.Fatal(err)
	}
	defer pconn.Close()
	lconn, err := openRaw(t, withCollation(liveDSN, "utf8mb4_general_ci")).Conn(ctxT)
	if err != nil {
		t.Fatal(err)
	}
	defer lconn.Close()
	setNames := "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci"
	for _, cn := range []*sql.Conn{pconn, lconn} {
		if _, err := cn.ExecContext(ctxT, setNames); err != nil {
			t.Fatal(err)
		}
	}
	for _, stmt := range []string{session, copyReadText} {
		got, want := connAnswer(t, pconn, stmt), connAnswer(t, lconn, stmt)
		t.Logf("after SET NAMES: port %-70.200s %s", got, stmt)
		if strings.ReplaceAll(got, "copy|", "live|") != want {
			t.Errorf("after %s, %q through the port:\n  got  %s\n  want %s", setNames, stmt, got, want)
		}
		if stmt == copyReadText && !strings.Contains(got, "copy|") {
			t.Errorf("after %s, %q was not answered by the copy: %s", setNames, stmt, got)
		}
	}

	// COM_RESET_CONNECTION: the session goes back to what the handshake
	// asked for, on the port as on the source.
	srcAddr, srcUser, srcPass := sourceAddr(t, liveDSN)
	ends := []struct{ addr, user, pass string }{
		{ln.Addr().String(), ent.ID, "tok"},
		{srcAddr, srcUser, srcPass},
	}
	for _, coll := range []string{"latin1_swedish_ci", "utf8mb4_general_ci"} {
		var after [2]string
		for i, addr := range ends {
			c, err := client.Connect(addr.addr, addr.user, addr.pass, srcName, func(c *client.Conn) error { return c.SetCollation(coll) })
			if err != nil {
				t.Fatalf("connect (%s): %v", coll, err)
			}
			if _, err := c.Execute("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci"); err != nil {
				t.Fatal(err)
			}
			if r := resetConnection(t, c); r.closed || r.code != 0 {
				t.Fatalf("COM_RESET_CONNECTION (%s): %+v", coll, r)
			}
			res, err := c.Execute(session)
			if err != nil {
				t.Fatal(err)
			}
			for j := 0; j < 4; j++ {
				v, _ := res.GetString(0, j)
				after[i] += v + "|"
			}
			c.Close()
		}
		t.Logf("after a reset, asked %s: port %s, source %s", coll, after[0], after[1])
		if after[0] != after[1] {
			t.Errorf("after COM_RESET_CONNECTION on a connection that asked for %s: the port's session is %s, the source's %s", coll, after[0], after[1])
		}
	}

	// A read-only port: a client that asks for gbk does not get it (its
	// screen reads a statement's bytes as utf8mb4 or latin1 would), so the
	// bytes BF 5C, a letter in gbk and a letter and a backslash to the
	// screen, cannot end a string the screen reads as going on. The
	// statement below is one string literal to the screen; under gbk it
	// would be a string and then a second column naming the character set.
	roLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	roCtx, roCancel := context.WithCancel(context.Background())
	roServed := make(chan struct{})
	go func() {
		_ = serveFlashback(roCtx, srv, roLn, flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}, RouteReadOnly: true})
		close(roServed)
	}()
	t.Cleanup(func() { roCancel(); <-roServed })
	ro := openRaw(t, withCollation(fmt.Sprintf("%s:tok@tcp(%s)/%s", ent.ID, roLn.Addr().String(), srcName), "gbk_chinese_ci"))
	// The port's login's own: utf8mb4_0900_ai_ci on MySQL, MariaDB's
	// fallback for utf8mb4 there.
	if got := answerText(ro, session); strings.Contains(got, "gbk") || !strings.Contains(got, "|utf8mb4|utf8mb4|utf8mb4") {
		t.Errorf("a gbk client on a read-only port: the session is %s, want utf8mb4", got)
	}
	hidden := "SELECT '\xbf\\' , @@character_set_client -- '"
	got := answerText(ro, hidden)
	t.Logf("read-only, gbk: %q answered %q", hidden, got)
	if strings.Contains(got, "gbk") || strings.Count(got, "|") > 0 {
		t.Errorf("a gbk client on a read-only port: %q was read as two columns by the source: %q", hidden, got)
	}
}

// openDriverDefault is openRaw without testCollation: the collation
// go-sql-driver asks for itself.
func openDriverDefault(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// connAnswer is answerText on one connection.
func connAnswer(t *testing.T, c *sql.Conn, stmt string) string {
	t.Helper()
	rows, err := c.QueryContext(context.Background(), stmt)
	if err != nil {
		return "ERROR " + err.Error()
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "ERROR " + err.Error()
	}
	var out []string
	for rows.Next() {
		cells := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "ERROR " + err.Error()
		}
		parts := make([]string, len(cells))
		for i, b := range cells {
			parts[i] = string(b)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		return "ERROR " + err.Error()
	}
	return strings.Join(out, " / ")
}

// sourceAddr is the address, user and password of a source DSN, for a
// go-mysql client.
func sourceAddr(t *testing.T, dsn string) (string, string, string) {
	t.Helper()
	cfg, err := drivermysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Addr, cfg.User, cfg.Passwd
}
