package replicastmt

import (
	"strings"
	"testing"
)

// TestChanges is the screen in front of the port's forwarding (#3257): each
// row is a text and whether a server could run a replication statement that
// changes something from it.
func TestChanges(t *testing.T) {
	rows := []struct {
		name string
		text string
		want bool
	}{
		// The statements, both vocabularies, MariaDB's forms.
		{"change source", "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h'", true},
		{"change master", "CHANGE MASTER TO MASTER_HOST='h'", true},
		{"change master mariadb name", "CHANGE MASTER 'c1' TO MASTER_HOST='h'", true},
		{"change filter", "CHANGE REPLICATION FILTER REPLICATE_DO_DB=(d)", true},
		{"start replica", "START REPLICA", true},
		{"start slave", "start slave", true},
		{"start all slaves", "START ALL SLAVES", true},
		{"start all replicas", "START ALL REPLICAS", true},
		{"stop replica", "STOP REPLICA FOR CHANNEL 'x'", true},
		{"stop slave io", "STOP SLAVE IO_THREAD", true},
		{"stop all slaves", "STOP ALL SLAVES", true},
		{"reset replica all", "RESET REPLICA ALL", true},
		{"reset slave", "RESET SLAVE", true},
		// Case and white space.
		{"mixed case", "ChAnGe MaStEr To MaStEr_HoSt='h'", true},
		{"tabs and newlines", "\tCHANGE\n\nREPLICATION\r\n SOURCE TO SOURCE_HOST='h'", true},
		{"latin1 nbsp as space", "START\xa0REPLICA", true},
		// Comments.
		{"block comment before", "/* x */ START REPLICA", true},
		{"block comment between", "START /* x */ REPLICA", true},
		{"dash comment before", "-- note\nSTOP REPLICA", true},
		{"hash comment before", "# note\nSTOP REPLICA", true},
		{"hint comment", "/*+ hint */ START REPLICA", true},
		{"inside a comment only", "/* START REPLICA */ SELECT 1", false},
		{"inside a dash comment only", "SELECT 1 -- START REPLICA", false},
		{"inside a hash comment only", "SELECT 1 # STOP SLAVE", false},
		// Executable comments run on the server whose version passes.
		{"executable comment", "/*!80023 CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' */", true},
		{"executable no version", "/*! STOP REPLICA */", true},
		{"mariadb executable", "/*M!100500 STOP SLAVE */", true},
		{"executable after select", "SELECT 1; /*!50000 START SLAVE */", true},
		// `--` before a byte above 0x7f: a comment under latin1, code under
		// utf8mb4.
		{"dash high byte", "SELECT 1 --\xa0START REPLICA", true},
		{"dash high byte hides", "SELECT 1 --\xc3\xa9 START REPLICA", true},
		// Several statements in one packet: the source takes them.
		{"second statement", "SELECT 1; CHANGE MASTER TO MASTER_HOST='h'", true},
		{"third statement", "SELECT 1;SELECT 2;STOP REPLICA", true},
		{"after an unterminated string", "STOP REPLICA; SELECT 'open", true},
		{"before an unterminated comment", "START SLAVE; /* open", true},
		// Strings and quoted names are not keywords.
		// Quoted values: the rule is conservative. A literal can be run later
		// (SET, SELECT ... INTO, := put it in a variable), so the words in
		// one refuse the statement, an application's text included.
		{"literal that is the statement", "SELECT 'CHANGE MASTER TO'", true},
		{"double-quoted literal statement", `SELECT "start replica"`, true},
		{"literal mentions the words", "INSERT INTO notes VALUES ('remember to stop slave first')", true},
		{"literal mentions change master", "SELECT 'please change master password'", true},
		{"quoted names", "SELECT `change` `master` FROM t", false},
		{"second statement in a literal", "SELECT 'a;START REPLICA'", true},
		{"doubled quote", "SELECT 'it''s; START REPLICA'", true},
		{"doubled quote closed", "SELECT 'x ''it''''s''; START REPLICA'", true},
		{"doubled quote, words only", "SELECT 'it''s; not START REPLICA'", true},
		// A backslash: every reading. Under NO_BACKSLASH_ESCAPES the string
		// ends at \' and START REPLICA is code.
		{"backslash reading", `SELECT 'a\'; START REPLICA; SELECT '`, true},
		// Only under NO_BACKSLASH_ESCAPES does the string end at \', leaving a hex
		// literal that spells START REPLICA.
		{"backslash reading hides hex", `SELECT 'a\' X'5354415254205245504c494341'`, true},
		{"backslash harmless", `SELECT 'a\\b'`, false},
		// Compound statements and dynamic SQL with the text in a literal.
		{"mariadb compound", "BEGIN NOT ATOMIC CHANGE MASTER TO MASTER_HOST='h'; END", true},
		{"prepare from literal", "PREPARE s FROM 'START REPLICA'", true},
		{"prepare escaped quotes", `PREPARE s FROM 'CHANGE MASTER TO MASTER_HOST=\'h\''`, true},
		{"execute immediate", "EXECUTE IMMEDIATE 'STOP SLAVE'", true},
		{"set variable", "SET @s = 'RESET REPLICA ALL'", true},
		{"select into variable", "SELECT 'START SLAVE' INTO @s", true},
		{"nested prepare", `PREPARE a FROM 'PREPARE b FROM ''STOP REPLICA'''`, true},
		// Spelled without writing the word: hex literals, escaped letters.
		{"prepare hex literal", "PREPARE s FROM X'5354415254205245504c494341'", true},
		{"set 0x literal", "SET @s = 0x53544f5020534c415645", true},
		{"escaped letters", `PREPARE s FROM 'ST\ART REPLICA'`, true},
		{"hex in a select", "SELECT X'5354415254205245504c494341'", true},
		// What MySQL makes of a literal (security review of #3257).
		{"adjacent strings", "SET @s = 'CHANGE REPLICATION' ' SOURCE TO SOURCE_HOST=1'", true},
		{"adjacent strings split a word", "SET @s = 'CHA' 'NGE MASTER TO'", true},
		{"adjacent with a comment", "SET @s = 'STA' /* x */ 'RT SLAVE'", true},
		{"adjacent with a newline comment", "SET @s = 'STA' -- x\n 'RT SLAVE'", true},
		{"introducer", "SET @s = _utf8mb4'STA' 'RT SLAVE'", true},
		{"national string", "SET @s = N'STOP SLAVE'", true},
		{"bit literal", "SET @s = b'0101001101010100010011110101000000100000010100110100110001000001010101100100010" + "1'", true},
		{"0b literal", "SET @s = 0b01010011010101000100111101010000001000000101001101001100010000010101011001000101", true},
		{"utf16 hex", "SET @s = _utf16 0x0053005400410052005400200053004c004100560045", true},
		{"utf16 hex padded", "SET @s = _utf16 X'0053005400410052005400200053004c00410056004500'", true},
		{"nul bytes in a string", "SET @s = 'S\x00T\x00O\x00P\x00 \x00S\x00L\x00A\x00V\x00E'", true},
		{"literal in DO", "DO (SELECT 'STOP SLAVE' INTO @x)", true},
		{"literal in CALL", "CALL run_it('RESET REPLICA ALL')", true},
		{"assignment in a select", "SELECT @s := 'START REPLICA'", true},
		{"assignment elsewhere", "SELECT id, @s := 'STOP REPLICA' FROM t", true},
		// Second review: wherever the words are.
		{"set statement for", "SET STATEMENT max_statement_time=1 FOR START SLAVE", true},
		{"label and compound", "lbl: BEGIN NOT ATOMIC STOP SLAVE; END", true},
		{"if block", "IF 1 THEN START SLAVE; END IF", true},
		{"while block", "WHILE 0 DO RESET REPLICA ALL; END WHILE", true},
		{"loop with label", "l: LOOP CHANGE MASTER TO MASTER_HOST='h'; LEAVE l; END LOOP", true},
		{"case block", "CASE WHEN 1 THEN STOP REPLICA; END CASE", true},
		{"prepare of set statement", "PREPARE s FROM 'SET STATEMENT x=1 FOR STOP SLAVE'", true},
		{"prepare of a compound", "PREPARE s FROM 'BEGIN NOT ATOMIC STOP SLAVE; END'", true},
		{"execute immediate of a label", "EXECUTE IMMEDIATE 'l: BEGIN NOT ATOMIC START SLAVE; END'", true},
		{"reset replication words", "RESET REPLICATION", true},
		// Reads and other statements are not.
		{"show replica status", "SHOW REPLICA STATUS", false},
		{"show slave status", "SHOW SLAVE STATUS FOR CHANNEL 'x'", false},
		{"show all slaves status", "SHOW ALL SLAVES STATUS", false},
		{"show slave hosts", "SHOW SLAVE HOSTS", false},
		{"start transaction", "START TRANSACTION", false},
		{"start transaction read only", "START TRANSACTION READ ONLY", false},
		{"reset master", "RESET MASTER", false},
		{"change in a select", "SELECT `change`, master FROM t", false},
		{"start column", "SELECT start, stop FROM t", false},
		{"set names", "SET NAMES 'utf8mb4'", false},
		{"start group replication", "START GROUP_REPLICATION", true},
		{"stop group replication", "stop group_replication", true},
		{"empty", "", false},
		{"only spaces", "   \n\t", false},
		{"only a comment", "/* */", false},
		{"start alone", "START", false},
		{"start all alone", "START ALL", false},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if got := Changes(r.text); got != r.want {
				t.Errorf("Changes(%q) = %v, want %v", r.text, got, r.want)
			}
			// The fast path never answers differently from the full read.
			if !mayHold(r.text) && changes(r.text, 0) {
				t.Errorf("mayHold(%q) = false, and the full read finds a replication statement", r.text)
			}
		})
	}
}

// TestRunsUnreadSQL: SQL built at run time is SQL no screen can read
// (security review of #3257).
func TestRunsUnreadSQL(t *testing.T) {
	for _, c := range []struct {
		text string
		want bool
	}{
		{"PREPARE p FROM @s", true},
		{"prepare p from @s; execute p", true},
		{"SET @s = CONCAT('CHANGE ', 'MASTER TO'); PREPARE p FROM @s; EXECUTE p", true},
		{"PREPARE p FROM CONCAT('STA', 'RT SLAVE')", true},
		{"PREPARE p FROM 'SELECT 1' 'x' + 1", true},
		{"EXECUTE IMMEDIATE @s", true},
		{"EXECUTE IMMEDIATE CONCAT('a', 'b')", true},
		{"EXECUTE IMMEDIATE", true},
		{"PREPARE p FROM 'PREPARE q FROM @s'", true},
		{"/*!50000 PREPARE p FROM @s */", true},
		{"PREPARE p FROM 'SELECT 1'", false},
		{"PREPARE p FROM 'SELECT ' '1'", false},
		{"PREPARE p FROM _utf8mb4'SELECT 1'", false},
		{"PREPARE p FROM X'53454c4543542031'", false},
		{"EXECUTE IMMEDIATE 'SELECT ?' USING 1", false},
		{"EXECUTE p USING @a", false},
		{"SELECT 1", false},
		// Conservative: a literal holding such a PREPARE counts too.
		{"SELECT 'prepare p from @s'", true},
		// Anywhere, and MariaDB compound statements (second review).
		{"SELECT 1; prepare p from @v", true},
		{"BEGIN NOT ATOMIC PREPARE p FROM @s; END", true},
		{"l: BEGIN NOT ATOMIC SELECT 1; END", true},
		{"BEGIN NOT ATOMIC SELECT 1; END", true},
		{"IF 1 THEN SELECT 1; END IF", true},
		{"WHILE 0 DO SELECT 1; END WHILE", true},
		{"REPEAT SELECT 1; UNTIL 1 END REPEAT", true},
		{"FOR i IN 1..2 DO SELECT 1; END FOR", true},
		{"x: LOOP LEAVE x; END LOOP", true},
		{"CASE WHEN 1 THEN SELECT 1; END CASE", true},
		{"SELECT 1 FROM t WHERE x = 1; EXECUTE IMMEDIATE @s", true},
		{"BEGIN", false},
		{"begin work", false},
		{"SELECT CASE WHEN 1 THEN 2 END", false},
		{"SELECT IF(1, 2, 3), IFNULL(a, 0) FROM t", false},
		{"SELECT '10:00'", false},
		{"SELECT * FROM t FOR UPDATE", false},
		{"", false},
	} {
		if got := RunsUnreadSQL(c.text); got != c.want {
			t.Errorf("RunsUnreadSQL(%q) = %v, want %v", c.text, got, c.want)
		}
	}
}

// TestChangesFastPathAllocs: the statements an application sends every
// millisecond cost the port nothing extra.
func TestChangesFastPathAllocs(t *testing.T) {
	q := "SELECT id, name, created_at FROM orders WHERE customer_id = 42 AND status = 'paid' ORDER BY id DESC LIMIT 10"
	if n := testing.AllocsPerRun(100, func() { _ = Changes(q) }); n != 0 {
		t.Errorf("Changes on a plain SELECT allocates %v times, want 0", n)
	}
}

// TestShow: the read the port leaves as it is today (#3257, B6).
func TestShow(t *testing.T) {
	for text, want := range map[string]bool{
		"SHOW REPLICA STATUS":                  true,
		"show slave status for channel 'x'":    true,
		"SHOW SLAVE 'c1' STATUS":               true,
		"SHOW ALL SLAVES STATUS":               true,
		"SHOW ALL REPLICAS STATUS;":            true,
		"SHOW SLAVE HOSTS":                     false,
		"SHOW REPLICAS":                        false,
		"SHOW TABLES":                          false,
		"START REPLICA":                        false,
		"SHOW REPLICA STATUS; SHOW TABLES":     false,
		"/*!80000 SHOW REPLICA STATUS */":      false,
		"SHOW REPLICA STATUS FOR CHANNEL ' x'": false,
	} {
		if got := Show(text); got != want {
			t.Errorf("Show(%q) = %v, want %v", text, got, want)
		}
	}
}

// propertyBases are the forms of the three security reviews of #3257, and
// plain reads beside them.
var propertyBases = []struct {
	text    string
	changes bool // the full read refuses it as a replication statement
	unread  bool // the full read reports SQL it cannot read
}{
	{"CHANGE REPLICATION SOURCE TO SOURCE_HOST='h'", true, false},
	{"CHANGE MASTER TO MASTER_HOST='h'", true, false},
	{"START REPLICA", true, false},
	{"STOP SLAVE", true, false},
	{"RESET REPLICA ALL", true, false},
	{"START GROUP_REPLICATION", true, false},
	{"SET @s = 'CHA' 'NGE MASTER TO'", true, false},
	{"SET @s = _utf8mb4'STA' /* x */ 'RT SLAVE'", true, false},
	{"SET @s = X'5354415254205245504c494341'", true, false},
	{"SET @s = 0b01010011010101000100111101010000001000000101001101001100010000010101011001000101", true, false},
	{"SET @s = _utf16 0x0053005400410052005400200053004c004100560045", true, false},
	{"DO (SELECT 'STOP SLAVE' INTO @x)", true, false},
	{"SET STATEMENT max_statement_time=1 FOR START SLAVE", true, false},
	{"l: BEGIN NOT ATOMIC STOP SLAVE; END", true, true},
	{"PREPARE p FROM @s", false, true},
	{"EXECUTE IMMEDIATE @s", false, true},
	{"BEGIN NOT ATOMIC SELECT 1; END", false, true},
	{"WHILE 0 DO SELECT 1; END WHILE", false, true},
	{"SELECT 1", false, false},
	{"SELECT name FROM t WHERE id = 1", false, false},
}

// propertyWrappers put a base where the fast path could miss it: executable
// comments with and without a version, bytes above 0x7f against the words,
// comments, labels, a second statement.
var propertyWrappers = []string{
	"%s", "/*!80023 %s */", "/*!80023%s*/", "/*!%s*/", "/*M!100500 %s */", "/*M!%s*/",
	"\xa0%s", "x\xa0%s", "%s\xa0", "\xc3\xa9%s", "SELECT 1;\xa0%s", "-- c\n%s", "/* c */%s",
	"SELECT 1; %s", "/*!50000 SELECT 1; */ %s",
}

// TestFastPathNeverStricter (security review of #3257): whatever the full
// read refuses, the fast path sends to it. Every base under every wrapper,
// and with every space between its words turned into latin1's 0xA0.
func TestFastPathNeverStricter(t *testing.T) {
	for _, b := range propertyBases {
		for _, w := range propertyWrappers {
			for _, base := range []string{b.text, strings.ReplaceAll(b.text, " ", "\xa0")} {
				text := strings.Replace(w, "%s", base, 1)
				if changes(text, 0) && !mayHold(text) {
					t.Errorf("mayHold(%q) = false, and the full read refuses it", text)
				}
				if unread(text, 0) && !mayUnread(text) {
					t.Errorf("mayUnread(%q) = false, and the full read reports it", text)
				}
			}
		}
	}
}

// TestExecutableCommentsAreCode: the full read enters /*! */ and /*M! */,
// with a version number or without, as the server runs their content.
func TestExecutableCommentsAreCode(t *testing.T) {
	for _, b := range propertyBases {
		for _, w := range []string{"/*!80023 %s */", "/*!80023%s*/", "/*!%s*/", "/*M!100500 %s */", "/*M!%s*/"} {
			text := strings.Replace(w, "%s", b.text, 1)
			if b.changes && !Changes(text) {
				t.Errorf("Changes(%q) = false, want the content read as code", text)
			}
			if b.unread && !RunsUnreadSQL(text) {
				t.Errorf("RunsUnreadSQL(%q) = false, want the content read as code", text)
			}
		}
	}
}
