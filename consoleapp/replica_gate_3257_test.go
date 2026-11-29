package consoleapp

import (
	"errors"
	"strings"
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
)

func wantDenied(t *testing.T, what string, err error) {
	t.Helper()
	var me *gomysql.MyError
	if !errors.As(err, &me) || me.Code != gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR {
		t.Fatalf("%s: got %v, want error 1227", what, err)
	}
	if !strings.HasPrefix(me.Message, "Access denied; you need (at least one of) the SUPER or REPLICATION_SLAVE_ADMIN privilege(s) for this operation.") {
		t.Errorf("%s: the message does not start with MySQL's own: %s", what, me.Message)
	}
	if me.State != "42000" {
		t.Errorf("%s: SQLSTATE %q, want MySQL's 42000", what, me.State)
	}
}

// TestReplicationGateEveryConnection (#3257): a replication statement that
// changes something is refused before the connection's own handling, on a
// connection bound to nothing, on a monitor connection, and prepared.
func TestReplicationGateEveryConnection(t *testing.T) {
	const change = "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h', SOURCE_PASSWORD='pw-3257' FOR CHANNEL 'x'"

	unbound := &routingHandler{fail: errors.New("bind failed")}
	_, err := unbound.HandleQuery(change)
	wantDenied(t, "unbound connection", err)
	if strings.Contains(err.Error(), "pw-3257") {
		t.Errorf("the refusal repeats the password: %v", err)
	}
	// Anything else goes on to the connection's own answer, as before.
	if _, err := unbound.HandleQuery("SELECT 1"); err == nil || err.Error() != "bind failed" {
		t.Errorf("SELECT 1 on an unbound connection = %v, want its bind failure", err)
	}

	mon := &routingHandler{monitor: true}
	_, err = mon.HandleQuery("STOP SLAVE")
	wantDenied(t, "monitor connection", err)
	if _, err := mon.HandleQuery("SET wait_timeout=28800"); err != nil {
		t.Errorf("the monitor's SET wait_timeout: %v", err)
	}

	prep := &routingHandler{fail: errors.New("bind failed")}
	_, _, _, err = prep.HandleStmtPrepare("START REPLICA FOR CHANNEL 'x'")
	wantDenied(t, "COM_STMT_PREPARE", err)
	if _, _, _, err := prep.HandleStmtPrepare("SELECT ?"); err == nil || err.Error() != "bind failed" {
		t.Errorf("a plain prepare = %v, want the bind failure", err)
	}

	// SHOW REPLICA STATUS changes nothing: it is the connection's to answer.
	if _, err := unbound.HandleQuery("SHOW REPLICA STATUS"); err == nil || err.Error() != "bind failed" {
		t.Errorf("SHOW REPLICA STATUS = %v, want it to reach the connection", err)
	}
}

// TestReplicationGateShowWarnings: the SHOW WARNINGS right after a refusal
// reads it, as on MySQL, once; a reset or a change of user forgets it.
func TestReplicationGateShowWarnings(t *testing.T) {
	r := &routingHandler{fail: errors.New("bind failed")}
	if _, err := r.HandleQuery("RESET REPLICA ALL"); err == nil {
		t.Fatal("RESET REPLICA ALL was not refused")
	}
	res, err := r.HandleQuery("show warnings;")
	if err != nil || res == nil || res.Resultset == nil || len(res.RowDatas) != 1 {
		t.Fatalf("SHOW WARNINGS after the refusal = %+v, %v", res, err)
	}
	if row := string(res.RowDatas[0]); !strings.Contains(row, "Error") || !strings.Contains(row, "1227") || !strings.Contains(row, "REPLICATION_SLAVE_ADMIN") {
		t.Errorf("the warning row = %q, want Error 1227 and the refusal", row)
	}
	// Read once: the next SHOW WARNINGS is the connection's again.
	if _, err := r.HandleQuery("SHOW WARNINGS"); err == nil || err.Error() != "bind failed" {
		t.Errorf("a second SHOW WARNINGS = %v, want the connection's own answer", err)
	}

	for name, forget := range map[string]func(){
		"reset":       func() { _ = r.ResetConnection() },
		"change user": func() { _ = r.ChangeUser("u", "", nil) },
		"a statement": func() { _, _ = r.HandleQuery("SELECT 1") },
	} {
		_, _ = r.HandleQuery("START REPLICA")
		forget()
		if _, err := r.HandleQuery("SHOW WARNINGS"); err == nil || err.Error() != "bind failed" {
			t.Errorf("after %s, SHOW WARNINGS = %v, want the refusal forgotten", name, err)
		}
	}
}

// TestReplicationGateUnreadSQL: on a port that forwards writes, a PREPARE
// FROM a variable is refused, since no screen can read what it would run
// (security review of #3257). With the read-only screen on, the connection
// answers it as before: that screen refuses every PREPARE itself (1290).
func TestReplicationGateUnreadSQL(t *testing.T) {
	const q = "PREPARE p FROM @s"
	rw := &routingHandler{fail: errors.New("bind failed")}
	_, err := rw.HandleQuery(q)
	var me *gomysql.MyError
	if !errors.As(err, &me) || me.Code != gomysql.ER_NOT_SUPPORTED_YET || !strings.Contains(me.Message, "PREPARE") {
		t.Fatalf("%q on a read-write port: %v, want error 1235", q, err)
	}
	res, err := rw.HandleQuery("SHOW WARNINGS")
	if err != nil || res == nil || res.Resultset == nil || len(res.RowDatas) != 1 || !strings.Contains(string(res.RowDatas[0]), "1235") {
		t.Errorf("SHOW WARNINGS after it = %+v, %v; want the 1235 row", res, err)
	}
	if _, _, _, err := rw.HandleStmtPrepare("EXECUTE IMMEDIATE @s"); !errors.As(err, &me) || me.Code != gomysql.ER_NOT_SUPPORTED_YET {
		t.Errorf("EXECUTE IMMEDIATE @s prepared on a read-write port: %v, want 1235", err)
	}
	ro := &routingHandler{fail: errors.New("bind failed"), replication: replicationGate{readOnly: true}}
	if _, err := ro.HandleQuery(q); err == nil || err.Error() != "bind failed" {
		t.Errorf("%q on a read-only port = %v, want it to reach the connection (whose screen refuses it)", q, err)
	}
	// A PREPARE of a literal is read, and passes when it is not one of them.
	if _, err := rw.HandleQuery("PREPARE p FROM 'SELECT 1'"); err == nil || err.Error() != "bind failed" {
		t.Errorf("PREPARE of a plain literal = %v, want it to reach the connection", err)
	}
}

// TestReplicationGateCompound: MariaDB's compound statements can run SQL the
// screen cannot read. The read-only screen refuses them already (its answer
// is kept there); a port that forwards writes refuses them with 1235.
func TestReplicationGateCompound(t *testing.T) {
	forms := []string{
		"BEGIN NOT ATOMIC SELECT 1; END",
		"l: BEGIN NOT ATOMIC SELECT 1; END",
		"IF 1 THEN SELECT 1; END IF",
		"WHILE 0 DO SELECT 1; END WHILE",
		"REPEAT SELECT 1; UNTIL 1 END REPEAT",
		"FOR i IN 1..2 DO SELECT 1; END FOR",
		"CASE WHEN 1 THEN SELECT 1; END CASE",
		"PREPARE p FROM @s",
		"EXECUTE IMMEDIATE @s",
	}
	for _, q := range forms {
		if readrouter.ReadOnlyRefusal(q) == "" {
			t.Errorf("%q: the read-only screen lets it through, so the gate must refuse it on a read-only port too", q)
		}
		rw := &routingHandler{fail: errors.New("bind failed")}
		_, err := rw.HandleQuery(q)
		var me *gomysql.MyError
		if !errors.As(err, &me) || me.Code != gomysql.ER_NOT_SUPPORTED_YET {
			t.Errorf("%q on a read-write port: %v, want 1235", q, err)
		}
	}
}
