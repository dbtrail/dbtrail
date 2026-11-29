package replicastmt

import "testing"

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
		{"in a string", "SELECT 'CHANGE MASTER TO'", false},
		{"in a double-quoted string", `SELECT "start replica"`, false},
		{"quoted names", "SELECT `change` `master` FROM t", false},
		{"semicolon inside a string", "SELECT 'a;START REPLICA'", false},
		{"doubled quote", "SELECT 'it''s; START REPLICA'", false},
		// A backslash: every reading. Under NO_BACKSLASH_ESCAPES the string
		// ends at \' and START REPLICA is code.
		{"backslash reading", `SELECT 'a\'; START REPLICA; SELECT '`, true},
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
		{"hex in a select", "SELECT X'5354415254205245504c494341'", false},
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
		{"select string not into", "SELECT 'START SLAVE'", false},
		{"start group replication", "START GROUP_REPLICATION", false},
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
