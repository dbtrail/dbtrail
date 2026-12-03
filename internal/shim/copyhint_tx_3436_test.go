package shim

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
)

// fakeMySQLSession moves a fakeRouter's session the way MySQL moves it for
// each statement, as seen on real servers
// (TestIntegrationCopyHintTransaction_3436): with autocommit off a statement
// opens a transaction; BEGIN
// opens one; COMMIT and ROLLBACK close it, but not COMMIT AND CHAIN, nor
// ROLLBACK TO SAVEPOINT; DDL commits it; LOCK TABLES opens one only with
// autocommit off.
type fakeMySQLSession struct {
	r       *fakeRouter
	ac      bool
	inTrans bool
}

func newFakeMySQLSession(r *fakeRouter) *fakeMySQLSession {
	s := &fakeMySQLSession{r: r, ac: true}
	s.apply()
	r.onForward = s.run
	r.onExecute = s.run
	return s
}

func (s *fakeMySQLSession) run(stmt string) {
	low := strings.ToLower(strings.Join(strings.Fields(stmt), " "))
	if strings.HasPrefix(low, "/*") {
		low = strings.TrimSpace(low[strings.Index(low, "*/")+2:])
	}
	switch {
	case strings.HasPrefix(low, "set autocommit"):
		s.ac = strings.HasSuffix(low, "1")
		s.inTrans = false
	case strings.HasPrefix(low, "begin"), strings.HasPrefix(low, "start transaction"):
		s.inTrans = true
	case strings.HasPrefix(low, "commit and chain"), strings.HasPrefix(low, "rollback to"),
		strings.HasPrefix(low, "savepoint"), strings.HasPrefix(low, "release"):
	case strings.HasPrefix(low, "commit"), strings.HasPrefix(low, "rollback"), strings.HasPrefix(low, "create table"):
		s.inTrans = false
	case strings.HasPrefix(low, "lock tables"):
		s.inTrans = !s.ac
	default:
		if !s.ac {
			s.inTrans = true
		}
	}
	s.apply()
}

func (s *fakeMySQLSession) apply() {
	var st uint16
	if s.ac {
		st |= mysql.SERVER_STATUS_AUTOCOMMIT
	}
	if s.inTrans {
		st |= mysql.SERVER_STATUS_IN_TRANS
	}
	s.r.sessStatus, s.r.sessKnown = st, true
	s.r.resultStatus = &st
	s.r.inTxn = s.inTrans || !s.ac
}

const hintedInTx = "SELECT /*+ DBTRAIL_COPY */ status, count(*) FROM t GROUP BY status"

// A statement with the copy hint inside a transaction: the copy answers it
// unless the transaction may have changed something, which the copy would
// not see. Each case sends its statements on a routed connection, as a
// client would, and then the hinted one.
func TestCopyHint_transaction_3436(t *testing.T) {
	const (
		changed  = "has sent a statement that can change data"
		writers  = "can see views or stored functions"
		notAsked = "could not be asked whether a view or a stored function"
		failed   = "INSERT INTO t VALUES (1) -- fails"
	)
	cases := []struct {
		name   string
		before []string
		// writerAnswer is MySQL's answer to whether the account can see a
		// view or a stored function; "err" fails the question.
		writerAnswer string
		wantInErr    string // "" when the copy answers
		wantProbes   int
	}{
		// Not in a transaction: as before the change, the copy answers.
		{"autocommit, a write committed", []string{"INSERT INTO t VALUES (1)"}, "1", "", 0},
		{"autocommit, a write that failed", []string{failed}, "1", "", 0},

		// In a transaction that changed nothing.
		{"BEGIN alone", []string{"BEGIN"}, "1", "", 0},
		{"autocommit off, nothing else", []string{"SET autocommit = 0"}, "1", "", 0},
		{"autocommit off, a read, no view or function", []string{"SET autocommit = 0", "SELECT * FROM t WHERE id = 1"}, "0", "", 1},
		{"BEGIN, a read, no view or function", []string{"BEGIN", "SELECT * FROM t WHERE id = 1"}, "0", "", 1},
		{"transaction control only", []string{"BEGIN", "SAVEPOINT s1", "RELEASE SAVEPOINT s1"}, "1", "", 0},
		{"a write, then COMMIT, autocommit off", []string{"SET autocommit = 0", "INSERT INTO t VALUES (1)", "COMMIT"}, "1", "", 0},
		{"a write, then ROLLBACK, autocommit off", []string{"SET autocommit = 0", "INSERT INTO t VALUES (1)", "ROLLBACK"}, "1", "", 0},
		{"a write, then DDL, autocommit off", []string{"SET autocommit = 0", "INSERT INTO t VALUES (1)", "CREATE TABLE t9 (id INT)"}, "1", "", 0},
		{"a failed write in autocommit, then BEGIN", []string{failed, "BEGIN"}, "1", "", 0},
		{"a write, then BEGIN (which commits it)", []string{"BEGIN", "INSERT INTO t VALUES (1)", "BEGIN"}, "1", "", 0},
		{"LOCK TABLES and a write, autocommit on", []string{"LOCK TABLES t WRITE", "INSERT INTO t VALUES (1)"}, "1", "", 0},

		// In a transaction that may have changed something.
		{"a write", []string{"BEGIN", "INSERT INTO t VALUES (1)"}, "0", changed, 0},
		{"a write to another table", []string{"BEGIN", "INSERT INTO other VALUES (1)"}, "0", changed, 0},
		{"a write, autocommit off", []string{"SET autocommit = 0", "UPDATE t SET a = 1"}, "0", changed, 0},
		{"a write in lower case over lines", []string{"begin", "delete\n  from\tother\n where id = 1"}, "0", changed, 0},
		{"a write behind a comment", []string{"BEGIN", "/* app */ UPDATE t SET a = 1"}, "0", changed, 0},
		{"a write that failed", []string{"BEGIN", failed}, "0", changed, 0},
		{"a write and a read", []string{"BEGIN", "INSERT INTO t VALUES (1)", "SELECT * FROM t"}, "0", changed, 0},
		{"ROLLBACK TO SAVEPOINT", []string{"BEGIN", "SAVEPOINT s1", "INSERT INTO t VALUES (1)", "ROLLBACK TO SAVEPOINT s1"}, "0", changed, 0},
		{"COMMIT AND CHAIN", []string{"BEGIN", "INSERT INTO t VALUES (1)", "COMMIT AND CHAIN"}, "0", changed, 0},
		{"a locking read", []string{"BEGIN", "SELECT * FROM t WHERE id = 1 FOR UPDATE"}, "0", changed, 0},
		{"a shared locking read", []string{"BEGIN", "SELECT * FROM t WHERE id = 1 LOCK IN SHARE MODE"}, "0", changed, 0},
		{"LOCK TABLES, autocommit off", []string{"SET autocommit = 0", "LOCK TABLES t WRITE"}, "0", changed, 0},
		{"WITH in front of an UPDATE", []string{"BEGIN", "WITH x AS (SELECT 1 AS id) UPDATE t, x SET t.a = 1 WHERE t.id = x.id"}, "0", changed, 0},
		{"a read and a write on one line", []string{"BEGIN", "SELECT 1; DELETE FROM t"}, "0", changed, 0},
		{"CALL", []string{"BEGIN", "CALL p()"}, "0", changed, 0},
		{"DO", []string{"BEGIN", "DO f()"}, "0", changed, 0},
		{"BEGIN NOT ATOMIC", []string{"BEGIN NOT ATOMIC INSERT INTO t VALUES (1); END"}, "0", changed, 0},
		{"an executable comment", []string{"BEGIN", "/*!40101 INSERT INTO t VALUES (1) */"}, "0", changed, 0},
		{"a read, views or functions to see", []string{"SET autocommit = 0", "SELECT * FROM t WHERE id = 1"}, "1", writers, 1},
		{"SET from a function, views or functions to see", []string{"BEGIN", "SET @x = f()"}, "1", writers, 1},
		{"a read, the question fails", []string{"BEGIN", "SELECT f()"}, "err", notAsked, 1},
		{"a read, an answer that is not 0 or 1", []string{"BEGIN", "SELECT f()"}, "", "could not be read", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &fakeRouter{toCopy: false, reason: "cheap", forwardOK: true, writerAnswer: tc.writerAnswer}
			if tc.writerAnswer == "err" {
				r.writerErr = mysql.NewError(mysql.ER_DBACCESS_DENIED_ERROR, "denied")
			}
			newFakeMySQLSession(r)
			r.answer = func(stmt string, _ readrouter.RowSink) (*mysql.Result, error, bool) {
				if stmt == failed {
					return nil, mysql.NewError(mysql.ER_DUP_ENTRY, "Duplicate entry '1' for key 't.PRIMARY'"), true
				}
				return nil, nil, false
			}
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
			rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
			for _, q := range tc.before {
				_, _ = rig.h.HandleQuery(q)
			}
			sent := len(r.forwarded)
			res, err := rig.h.HandleQuery(hintedInTx)
			if r.writerProbes != tc.wantProbes {
				t.Errorf("MySQL was asked about views and functions %d times, want %d", r.writerProbes, tc.wantProbes)
			}
			if len(r.forwarded) != sent || len(r.explained) != 0 {
				t.Errorf("the hinted statement reached MySQL: forwarded %q, EXPLAIN %q", r.forwarded[sent:], r.explained)
			}
			if tc.wantInErr == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				if got := firstCell(t, res); got != "copy" {
					t.Errorf("answered by %s, want the copy", got)
				}
				return
			}
			var me *mysql.MyError
			if !errors.As(err, &me) || me.Code != mysql.ER_NOT_SUPPORTED_YET || !strings.Contains(me.Message, tc.wantInErr) ||
				!strings.HasSuffix(me.Message, "The statement was not sent to MySQL.") {
				t.Errorf("error %v, want 1235 saying %q", err, tc.wantInErr)
			}
			if f.calls != 0 {
				t.Errorf("the copy was asked %d times", f.calls)
			}
			t.Logf("the client reads: %v", err)
		})
	}
}

// The same through prepared statements: a write prepared on the source and
// executed in a transaction refuses a hinted statement after it, a read
// asks about views and functions, and a hinted template executed after a
// write is refused too.
func TestCopyHint_transactionPrepared_3436(t *testing.T) {
	cases := []struct {
		name      string
		prepared  string
		wantInErr string
		probes    int
	}{
		{"a prepared write", "INSERT INTO t VALUES (?)", "has sent a statement that can change data", 0},
		{"a prepared read", "SELECT * FROM t WHERE id = ?", "", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &fakeRouter{toCopy: false, reason: "cheap", writerAnswer: "0"}
			newFakeMySQLSession(r)
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
			rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
			if _, err := rig.h.HandleQuery("BEGIN"); err != nil {
				t.Fatal(err)
			}
			_, _, st, err := rig.h.HandleStmtPrepare(tc.prepared)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rig.h.HandleStmtExecute(st, "", []any{int64(1)}); err != nil {
				t.Fatal(err)
			}
			_, _, hinted, err := rig.h.HandleStmtPrepare("SELECT /*+ DBTRAIL_COPY */ status FROM t WHERE id = ?")
			if err != nil {
				t.Fatal(err)
			}
			for name, run := range map[string]func() error{
				"text":     func() error { _, err := rig.h.HandleQuery(hintedInTx); return err },
				"prepared": func() error { _, err := rig.h.HandleStmtExecute(hinted, "", []any{int64(1)}); return err },
			} {
				err := run()
				switch {
				case tc.wantInErr == "" && err != nil:
					t.Errorf("%s: refused: %v", name, err)
				case tc.wantInErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantInErr)):
					t.Errorf("%s: %v, want a refusal saying %q", name, err, tc.wantInErr)
				}
			}
			if r.writerProbes != 2*tc.probes {
				t.Errorf("asked about views and functions %d times, want %d", r.writerProbes, 2*tc.probes)
			}
		})
	}
}

// A hinted locking read is refused inside a transaction that changed
// nothing, as on a <server>@copy connection: the copy takes no locks, and
// the client would believe it holds them.
func TestCopyHint_lockingReadInTransaction_3436(t *testing.T) {
	for _, stmt := range []string{
		"SELECT /*+ DBTRAIL_COPY */ * FROM t WHERE id = 1 FOR UPDATE",
		"SELECT /*+ DBTRAIL_COPY */ * FROM t WHERE id = 1 FOR SHARE",
		"SELECT /*+ DBTRAIL_COPY */ * FROM t WHERE id = 1 LOCK IN SHARE MODE",
	} {
		r := &fakeRouter{toCopy: false, reason: "cheap", forwardOK: true}
		newFakeMySQLSession(r)
		f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
		rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
		if _, err := rig.h.HandleQuery("BEGIN"); err != nil {
			t.Fatal(err)
		}
		_, err := rig.h.HandleQuery(stmt)
		if err == nil || !strings.Contains(err.Error(), "the copy takes no locks") {
			t.Errorf("%s: %v, want the copy's refusal of a locking read", stmt, err)
		}
		if f.calls != 0 || len(r.forwarded) != 1 {
			t.Errorf("%s: copy asked %d times, forwarded %q", stmt, f.calls, r.forwarded)
		}
	}
}
