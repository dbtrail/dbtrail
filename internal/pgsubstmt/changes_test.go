package pgsubstmt

import (
	"math/rand"
	"strings"
	"testing"
	"time"
)

// The cases a reader of PostgreSQL text gets wrong, each one written before
// the reader: case, blanks of every kind, comments that nest, every way
// PostgreSQL quotes a string or a name, a second statement, the same word
// as a table's or a column's name, and text that never closes.
func TestChanges(t *testing.T) {
	yes := []string{
		"CREATE SUBSCRIPTION s CONNECTION 'host=h' PUBLICATION p",
		"create subscription s connection 'host=h' publication p",
		"cReAtE SuBsCrIpTiOn s CONNECTION 'x' PUBLICATION p",
		"ALTER SUBSCRIPTION s ENABLE",
		"ALTER SUBSCRIPTION s CONNECTION 'password=x'",
		"DROP SUBSCRIPTION s",
		"DROP SUBSCRIPTION IF EXISTS s",
		"drop subscription s cascade;",
		// blanks of every kind between the two words
		"CREATE\tSUBSCRIPTION s",
		"CREATE\nSUBSCRIPTION s",
		"CREATE\r\nSUBSCRIPTION s",
		"CREATE\fSUBSCRIPTION s",
		"CREATE\vSUBSCRIPTION s",
		"   \n  DROP   SUBSCRIPTION s  ;  ",
		// comments between the words, nested ones included
		"CREATE/**/SUBSCRIPTION s",
		"CREATE /* a /* nested */ comment */ SUBSCRIPTION s",
		"CREATE -- a line comment\nSUBSCRIPTION s",
		"CREATE -- a line comment\rSUBSCRIPTION s",
		"/* first */ DROP SUBSCRIPTION s",
		// anywhere in the message: a second statement, after other words
		"SELECT 1; DROP SUBSCRIPTION s",
		"SELECT 1;DROP SUBSCRIPTION s;SELECT 2",
		"BEGIN; CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p; COMMIT",
		"EXPLAIN DROP SUBSCRIPTION s",
		"(DROP SUBSCRIPTION s)",
		// the words as quoted names: never the statement on PostgreSQL, and
		// refused all the same (read conservatively)
		`"CREATE" "SUBSCRIPTION" s`,
		`DROP "subscription" s`,
		`U&"DROP" SUBSCRIPTION s`,
		// inside a quoted value, every kind of string PostgreSQL has
		"SELECT 'drop subscription s'",
		"SELECT 'it''s time to DROP SUBSCRIPTION s'",
		"SELECT E'DROP SUBSCRIPTION s'",
		"SELECT e'DROP SUBSCRIPTION s'",
		`SELECT E'\x44ROP SUBSCRIPTION s'`,
		`SELECT E'\104ROP SUBSCRIPTION s'`,
		`SELECT E'\u0044ROP SUBSCRIPTION s'`,
		`SELECT E'\U00000044ROP SUBSCRIPTION s'`,
		`SELECT E'DROP\tSUBSCRIPTION s'`,
		`SELECT E'DROP \SUBSCRIPTION s'`,
		`SELECT U&'\0044ROP SUBSCRIPTION s'`,
		`SELECT U&'\+000044ROP SUBSCRIPTION s'`,
		`SELECT U&'!0044ROP SUBSCRIPTION s' UESCAPE '!'`,
		`SELECT u&'!0044ROP SUBSCRIPTION s' uescape '!'`,
		"SELECT N'DROP SUBSCRIPTION s'",
		"SELECT $$DROP SUBSCRIPTION s$$",
		"SELECT $tag$DROP SUBSCRIPTION s$tag$",
		"SELECT $a$ $$ DROP SUBSCRIPTION s $$ $a$",
		"DO $$BEGIN EXECUTE 'CREATE SUBSCRIPTION s CONNECTION ''host=h'' PUBLICATION p WITH (connect = false)'; END$$",
		"SELECT 'DROP SUB'\n'SCRIPTION s'",
		"SELECT 'DROP SUB' -- the rest\n  'SCRIPTION s'",
		`SELECT E'DROP \x53UBSCRIPTION s'`,
		`SELECT U&'DROP !0053UBSCRIPTION s' UESCAPE '!'`,
		// a value inside a value
		"SELECT 'SELECT ''DROP SUBSCRIPTION s'''",
		"SELECT $$ SELECT 'DROP SUBSCRIPTION s' $$",
		// standard_conforming_strings off: a backslash escapes the quote, so
		// what the other reading takes for a comment is the statement
		`SELECT 'a\' DROP SUBSCRIPTION s --'`,
		`SELECT '\' /* ' DROP SUBSCRIPTION s -- */`,
		"SELECT '\\' -- '\nDROP SUBSCRIPTION s",
		// text that never closes: what follows is read too
		"SELECT 'DROP SUBSCRIPTION s",
		"SELECT $$DROP SUBSCRIPTION s",
		`SELECT "DROP SUBSCRIPTION s`,
		"CREATE SUBSCRIPTION s CONNECTION 'host=h password=x",
		"CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p /* never closed",
		// a password full of what ends things elsewhere
		`CREATE SUBSCRIPTION s CONNECTION 'password=a;b''c"d\e--f/*g' PUBLICATION p`,
	}
	for _, q := range yes {
		if !Changes(q) {
			t.Errorf("Changes(%q) = false, want true", q)
		}
	}
	no := []string{
		"",
		";",
		"SELECT 1",
		"SELECT * FROM subscription",
		"SELECT subscription FROM t",
		"CREATE TABLE subscription (id int)",
		"DROP TABLE subscription",
		"ALTER TABLE subscription ADD COLUMN x int",
		"SELECT * FROM create_subscription",
		"SELECT create_subscription()",
		"CREATESUBSCRIPTION",
		"CREATE SUBSCRIPTIONS",
		"CREATE TABLE x; SELECT subscription FROM t",
		"CREATE/**/x SUBSCRIPTION",
		"DROP SUBSCR/**/IPTION s",
		"SELECT 'subscription'",
		"SELECT 'create', 'subscription'",
		"COMMENT ON SUBSCRIPTION s IS 'x'",
		"SELECT * FROM pg_subscription",
		"SELECT * FROM pg_stat_subscription",
		// comments are never run
		"/* DROP SUBSCRIPTION s */ SELECT 1",
		"-- DROP SUBSCRIPTION s\nSELECT 1",
		"SELECT 1 /* DROP SUBSCRIPTION s",
		// PostgreSQL folds only A to Z: a long s is not an s
		"DROP ſubscription s",
		// two strings on one line are two values (and a syntax error), not
		// one: never the statement
		"SELECT 'drop' 'subscription'",
		`SELECT 'drop' "subscription"`,
		// a bit string holds no text
		"SELECT X'44524f50'",
	}
	for _, q := range no {
		if Changes(q) {
			t.Errorf("Changes(%q) = true, want false", q)
		}
	}
}

// The fast path is never stricter than the full read: a text the full read
// refuses always passes the fast path first. Checked on the cases above and
// on random texts built of the pieces that matter.
func TestMayHoldNeverStricter(t *testing.T) {
	pieces := []string{
		"create", "CREATE", "alter", "drop", "DROP", "subscription", "SUBSCRIPTION", "subscr", "iption", "SUB", "SCRIPTION",
		" ", "\n", "\t", ";", "'", "''", `"`, "$$", "$a$", "$1", "E'", "e'", "U&'", `U&"`, "N'", "X'",
		"/*", "*/", "--", "\\", `\x44`, `\104`, `\0044`, `\u0044`, "UESCAPE", "uescape", "'!'", "!0044", "(", ")", ",", "=", "s", "x",
		// the pair, and the pair written so that only an escape, a
		// UESCAPE or a string in pieces spells it
		"drop subscription", "CREATE SUBSCRIPTION", "alter\tsubscription", "drop/**/subscription", "drop ",
		`\x53UBSCRIPTION`, `\123UBSCRIPTION`, "!0053UBSCRIPTION", `\0053UBSCRIPTION`, "SUB'\n'SCRIPTION", "SUB' --c\n 'SCRIPTION",
	}
	r := rand.New(rand.NewSource(3324))
	refused := 0
	for range 200000 {
		var b strings.Builder
		for range 1 + r.Intn(10) {
			b.WriteString(pieces[r.Intn(len(pieces))])
		}
		q := b.String()
		if changes(q, 0) {
			refused++
			if !mayHold(q) {
				t.Fatalf("mayHold(%q) = false, but the full read refuses it", q)
			}
		}
	}
	if refused < 2000 {
		t.Fatalf("only %d random texts were refused: the test checks nothing", refused)
	}
}

// A text built to make a reader go back over it, in the fast path and in
// the full read, costs its length, not its square: the port reads every
// statement, and one may be megabytes.
func TestChangesIsLinear(t *testing.T) {
	texts := map[string]string{
		"quotes in a line comment":   strings.Repeat("'--", 100000),
		"quotes and blanks":          "--" + strings.Repeat("' ", 150000),
		"a string in many pieces":    "SELECT " + strings.Repeat("'ab'\n", 60000),
		"escapes in many pieces":     "SELECT E" + strings.Repeat("'a\\x41'\n", 40000),
		"dollar quotes never closed": strings.Repeat("$a$ ", 100000),
		"comments nested deep":       strings.Repeat("/*", 100000) + strings.Repeat("*/", 100000) + " SELECT 1",
	}
	for name, q := range texts {
		start := time.Now()
		Changes(q)
		if d := time.Since(start); d > 3*time.Second {
			t.Errorf("%s (%d bytes): %v", name, len(q), d)
		}
	}
}

// The fast path costs nothing on the statements that pass it.
func TestMayHoldAllocatesNothing(t *testing.T) {
	q := "SELECT id, name FROM orders WHERE created_at > now() - interval '1 day' ORDER BY id LIMIT 10"
	if n := testing.AllocsPerRun(100, func() { Changes(q) }); n != 0 {
		t.Fatalf("Changes allocates %v times on a statement without the words", n)
	}
}
