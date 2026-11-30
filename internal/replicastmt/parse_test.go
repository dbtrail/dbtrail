package replicastmt

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func mustParse(t *testing.T, text string) *Statement {
	t.Helper()
	st, err := Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	return st
}

func TestParseChange(t *testing.T) {
	st := mustParse(t, `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'primary.example',
  SOURCE_PORT = 3306,
  SOURCE_USER = "dbtrail_capture",
  SOURCE_PASSWORD = 'p;a''s"s\\w#--/*',
  SOURCE_AUTO_POSITION = 1
  FOR CHANNEL 'Orders';`)
	if st.Verb != VerbChangeSource || st.Spelling != SpellingReplica {
		t.Fatalf("verb/spelling = %v/%v", st.Verb, st.Spelling)
	}
	if !st.ChannelGiven || st.Channel != "orders" {
		t.Errorf("channel = %q given=%v, want orders (MySQL stores channels lower-cased)", st.Channel, st.ChannelGiven)
	}
	want := map[string]string{
		"SOURCE_HOST": "primary.example", "SOURCE_PORT": "3306", "SOURCE_USER": "dbtrail_capture",
		"SOURCE_PASSWORD": `p;a's"s\w#--/*`, "SOURCE_AUTO_POSITION": "1",
	}
	for name, v := range want {
		o, ok := st.Option(name)
		if !ok || o.Value != v {
			t.Errorf("%s = %q (given %v), want %q", name, o.Value, ok, v)
		}
	}
}

func TestParseChangeMasterSpellings(t *testing.T) {
	st := mustParse(t, "change master to master_host='h', master_port=3307, master_log_file='binlog.000002', master_log_pos=4")
	if st.Verb != VerbChangeSource || st.Spelling != SpellingSlave || st.ChannelGiven {
		t.Fatalf("got %+v", st)
	}
	// The old keywords read as the new ones.
	if o, _ := st.Option("SOURCE_PORT"); o.Value != "3307" {
		t.Errorf("SOURCE_PORT = %q", o.Value)
	}
	if o, _ := st.Option("SOURCE_LOG_FILE"); o.Value != "binlog.000002" {
		t.Errorf("SOURCE_LOG_FILE = %q", o.Value)
	}
	// MySQL 8.0 takes either vocabulary under either statement, mixed too.
	for _, text := range []string{
		"CHANGE MASTER TO SOURCE_HOST='h'",
		"CHANGE REPLICATION SOURCE TO MASTER_HOST='h'",
		"CHANGE MASTER TO MASTER_HOST='h', SOURCE_PORT=1",
	} {
		mustParse(t, text)
	}
}

func TestParseMariaDB(t *testing.T) {
	st := mustParse(t, "CHANGE MASTER 'C1' TO MASTER_HOST='h', MASTER_USE_GTID=slave_pos, DO_DOMAIN_IDS=(1,2)")
	if st.Channel != "c1" || !st.ChannelGiven {
		t.Errorf("channel = %q", st.Channel)
	}
	if o, _ := st.Option("MASTER_USE_GTID"); o.Value != "slave_pos" {
		t.Errorf("MASTER_USE_GTID = %q", o.Value)
	}
	if o, _ := st.Option("DO_DOMAIN_IDS"); !reflect.DeepEqual(o.List, []string{"1", "2"}) {
		t.Errorf("DO_DOMAIN_IDS = %v", o.List)
	}
	if st := mustParse(t, "START SLAVE 'c1'"); st.Channel != "c1" || st.Verb != VerbStart {
		t.Errorf("start slave 'c1' = %+v", st)
	}
	if st := mustParse(t, "SHOW SLAVE 'c1' STATUS"); st.Channel != "c1" || st.Verb != VerbShow {
		t.Errorf("show slave 'c1' status = %+v", st)
	}
	if st := mustParse(t, "SHOW ALL SLAVES STATUS"); !st.All || st.Verb != VerbShow {
		t.Errorf("show all slaves status = %+v", st)
	}
	if st := mustParse(t, "STOP ALL SLAVES IO_THREAD"); !st.All || !st.IOThread || st.Verb != VerbStop {
		t.Errorf("stop all slaves = %+v", st)
	}
	if _, err := Parse("CHANGE MASTER 'a' TO MASTER_HOST='h' FOR CHANNEL 'b'"); err == nil {
		t.Error("a connection name and FOR CHANNEL together must be refused")
	}
}

// TestParseConnectionName (#3257): a channel named MariaDB's way is told
// apart from FOR CHANNEL, since SHOW SLAVE 'x' STATUS answers with MariaDB's
// columns and SHOW SLAVE STATUS FOR CHANNEL 'x' with MySQL's.
func TestParseConnectionName(t *testing.T) {
	for text, want := range map[string]bool{
		"SHOW SLAVE 'C1' STATUS":                true,
		"show replica 'c1' status":              true,
		"SHOW SLAVE `c1` STATUS":                true,
		"SHOW SLAVE c1 STATUS":                  true,
		"SHOW SLAVE '' STATUS":                  true,
		"START SLAVE 'c1'":                      true,
		"CHANGE MASTER 'c1' TO MASTER_HOST='h'": true,
		"SHOW SLAVE STATUS FOR CHANNEL 'c1'":    false,
		"SHOW REPLICA STATUS":                   false,
		"SHOW ALL SLAVES STATUS":                false,
		"START REPLICA FOR CHANNEL 'c1'":        false,
	} {
		st := mustParse(t, text)
		if st.ConnectionName != want {
			t.Errorf("Parse(%q).ConnectionName = %v, want %v", text, st.ConnectionName, want)
		}
	}
}

func TestParseStartStopResetShow(t *testing.T) {
	cases := []struct {
		text string
		want Statement
	}{
		{"START REPLICA", Statement{Verb: VerbStart}},
		{"start slave for channel ''", Statement{Verb: VerbStart, Spelling: SpellingSlave, ChannelGiven: true}},
		{"START REPLICA IO_THREAD, SQL_THREAD FOR CHANNEL 'x'", Statement{Verb: VerbStart, IOThread: true, SQLThread: true, Channel: "x", ChannelGiven: true}},
		{"START REPLICA SQL_THREAD UNTIL SQL_AFTER_MTS_GAPS", Statement{Verb: VerbStart, SQLThread: true, Until: true}},
		{"START REPLICA USER='u' PASSWORD='secret' FOR CHANNEL 'x'", Statement{Verb: VerbStart, ConnectionOptions: []string{"USER", "PASSWORD"}, Channel: "x", ChannelGiven: true}},
		{"STOP REPLICA", Statement{Verb: VerbStop}},
		{"STOP SLAVE SQL_THREAD", Statement{Verb: VerbStop, Spelling: SpellingSlave, SQLThread: true}},
		{"RESET REPLICA ALL FOR CHANNEL 'x'", Statement{Verb: VerbReset, ResetAll: true, Channel: "x", ChannelGiven: true}},
		{"RESET SLAVE", Statement{Verb: VerbReset, Spelling: SpellingSlave}},
		{"SHOW REPLICA STATUS FOR CHANNEL 'X'", Statement{Verb: VerbShow, Channel: "x", ChannelGiven: true}},
		{"SHOW SLAVE STATUS", Statement{Verb: VerbShow, Spelling: SpellingSlave}},
		{"CHANGE REPLICATION FILTER REPLICATE_DO_DB = (d1, `d2`), REPLICATE_WILD_DO_TABLE = ('d.t%')", Statement{Verb: VerbChangeFilter,
			Options: []Option{{Name: "REPLICATE_DO_DB", List: []string{"d1", "d2"}}, {Name: "REPLICATE_WILD_DO_TABLE", List: []string{"d.t%"}}}}},
	}
	for _, c := range cases {
		got, err := Parse(c.text)
		if err != nil {
			t.Errorf("Parse(%q): %v", c.text, err)
			continue
		}
		if !reflect.DeepEqual(*got, c.want) {
			t.Errorf("Parse(%q) =\n %+v\nwant\n %+v", c.text, *got, c.want)
		}
	}
}

// TestParseLastWins: MySQL 8.0, 8.4 and MariaDB 11.4 keep the last of an
// option given twice (verified); the old and the new keyword are one option.
func TestParseLastWins(t *testing.T) {
	st := mustParse(t, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='a', MASTER_HOST='b', SOURCE_HOST='c'")
	if o, _ := st.Option("SOURCE_HOST"); o.Value != "c" {
		t.Errorf("SOURCE_HOST = %q, want the last, c", o.Value)
	}
}

func TestParseCommentsAndCase(t *testing.T) {
	for _, text := range []string{
		"/* x */ CHANGE MASTER TO MASTER_HOST='h'",
		"CHANGE /* x */ MASTER TO MASTER_HOST='h'",
		"-- x\nCHANGE MASTER TO MASTER_HOST='h'",
		"# x\nchange master to master_host='h'",
		"CHANGE\tMASTER\nTO\r\nMASTER_HOST\t=\t'h'  ;  ",
	} {
		st := mustParse(t, text)
		if o, _ := st.Option("SOURCE_HOST"); o.Value != "h" {
			t.Errorf("Parse(%q): SOURCE_HOST = %q", text, o.Value)
		}
	}
	// Values keep their case and inner spaces.
	st := mustParse(t, "CHANGE MASTER TO MASTER_HOST='Db One'")
	if o, _ := st.Option("SOURCE_HOST"); o.Value != "Db One" {
		t.Errorf("SOURCE_HOST = %q", o.Value)
	}
	// A channel with a space inside is a name MySQL takes (verified).
	if st := mustParse(t, "START REPLICA FOR CHANNEL 'a b'"); st.Channel != "a b" {
		t.Errorf("channel = %q", st.Channel)
	}
}

func TestParseNotReplication(t *testing.T) {
	for _, text := range []string{
		"", " ", "SELECT 1", "START TRANSACTION", "SHOW SLAVE HOSTS", "SHOW REPLICAS", "RESET MASTER",
		"SET NAMES utf8mb4", "/* only */", "SHOW TABLES",
	} {
		if _, err := Parse(text); !errors.Is(err, ErrNotReplication) {
			t.Errorf("Parse(%q) = %v, want ErrNotReplication", text, err)
		}
	}
}

// TestParseRefusals: each refusal and its MySQL code. secret marks every
// value, so the message can be checked for it.
func TestParseRefusals(t *testing.T) {
	const secret = "s3cr3t-value"
	cases := []struct {
		name string
		text string
		code uint16
	}{
		{"quoted number (MySQL: 1064)", "CHANGE REPLICATION SOURCE TO SOURCE_PORT='3306', SOURCE_PASSWORD='" + secret + "'", CodeParse},
		{"unquoted string", "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD=" + secret, CodeParse},
		{"backtick string", "CHANGE REPLICATION SOURCE TO SOURCE_HOST=`" + secret + "`", CodeParse},
		{"unknown option", "CHANGE REPLICATION SOURCE TO SOURCE_HOSTX='" + secret + "'", CodeParse},
		{"unknown word as option", "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h', " + secret, CodeParse},
		{"no options", "CHANGE REPLICATION SOURCE TO FOR CHANNEL 'a'", CodeParse},
		{"no options at all", "CHANGE REPLICATION SOURCE TO", CodeParse},
		{"trailing comma", "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD='" + secret + "', FOR CHANNEL 'a'", CodeParse},
		{"missing equals", "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD '" + secret + "'", CodeParse},
		{"open string", "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD='" + secret, CodeParse},
		{"open comment", "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD='" + secret + "' /* x", CodeParse},
		{"two statements", "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD='" + secret + "'; START REPLICA", CodeParse},
		{"statement after", "START REPLICA; SELECT '" + secret + "'", CodeParse},
		{"executable comment", "/*!80023 CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD='" + secret + "' */", CodeParse},
		{"junk after", "START REPLICA FOR CHANNEL 'a' '" + secret + "'", CodeParse},
		{"channel as backticks", "START REPLICA FOR CHANNEL `" + secret + "`", CodeParse},
		{"channel spaces (MySQL: 3076)", "CHANGE MASTER TO MASTER_PASSWORD='" + secret + "' FOR CHANNEL ' sp '", CodeChannelInvalid},
		{"channel too long (MySQL: 3076)", "START REPLICA FOR CHANNEL '" + strings.Repeat("a", 65) + "'", CodeChannelInvalid},
		{"start connection password unquoted", "START REPLICA USER='u' PASSWORD=" + secret, CodeParse},
		{"use_gtid bad word", "CHANGE MASTER TO MASTER_USE_GTID=" + secret, CodeParse},
		{"list not closed", "CHANGE REPLICATION SOURCE TO IGNORE_SERVER_IDS=(1,2", CodeParse},
		{"filter unknown", "CHANGE REPLICATION FILTER " + secret + "=(a)", CodeParse},
		{"start all with channel", "START ALL SLAVES FOR CHANNEL 'x'", CodeParse},
		{"show channel cut", "SHOW REPLICA STATUS FOR '" + secret + "'", CodeParse},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(c.text)
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("Parse(%q) = %v, want an *Error", c.text, err)
			}
			if e.Code != c.code {
				t.Errorf("code = %d, want %d (%s)", e.Code, c.code, e.Message)
			}
			if strings.Contains(e.Message, secret) || strings.Contains(strings.ToLower(e.Message), secret) {
				t.Errorf("the message repeats a value of the statement: %s", e.Message)
			}
		})
	}
}

// TestParseChannelLength: 64 is MySQL's longest channel name.
func TestParseChannelLength(t *testing.T) {
	mustParse(t, "START REPLICA FOR CHANNEL '"+strings.Repeat("a", 64)+"'")
}

// TestEveryOptionReads: each option of the table reads with a value of its
// kind, under its keyword and its old one.
func TestEveryOptionReads(t *testing.T) {
	sample := map[valueKind]string{
		kString: "'x'", kNumber: "1", kStringOrNull: "NULL", kUser: "'u'@'h'", kList: "(1, 2)",
	}
	for _, d := range optionDefs {
		v, ok := sample[d.kind]
		if !ok {
			for w := range d.words {
				v = w
				break
			}
		}
		for _, kw := range []string{d.name, d.alias} {
			if kw == "" {
				continue
			}
			text := "CHANGE REPLICATION SOURCE TO " + kw + " = " + v
			st, err := Parse(text)
			if err != nil {
				t.Errorf("Parse(%q): %v", text, err)
				continue
			}
			if _, ok := st.Option(d.name); !ok {
				t.Errorf("Parse(%q): option %s not read", text, d.name)
			}
		}
	}
}
