package shim

import (
	"errors"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// #3718: the drivers' default collation (probe 11001, the _general_ci
// family) no longer sends every statement with a string literal to MySQL.
// The copy answers one whose literals are all ASCII and whose ordering is
// anchored to a column, a number or a value call; the rest stay on MySQL.
func TestRoutedSession_generalCIASCIILiterals_3718(t *testing.T) {
	rig := narrowRig(t, "utf8mb4", "utf8mb4", "11001")
	for _, stmt := range []string{
		"SELECT status, count(*) FROM t WHERE status = 'paid' GROUP BY status", // the issue's case
		"SELECT id FROM t WHERE d >= '2026-01-01'",                             // a column anchors the ordering
		"SELECT id FROM t WHERE d BETWEEN '2026-01-01' AND '2026-02-01'",
		"SELECT id FROM t WHERE s LIKE 'A%'",
		"SELECT id FROM t WHERE s IN ('a', 'b')",
		"SELECT MAX(d) FROM t HAVING MAX(d) > '2026-01-01'",
	} {
		if got := firstCell(t, rig.run(t, stmt)); got != "copy" {
			t.Errorf("%q answered by %s (%s), want the copy\n%s", stmt, got, rig.last(), rig.logs.String())
		}
	}
	for _, stmt := range []string{
		"SELECT status, count(*) FROM t WHERE status = 'señal' GROUP BY status", // outside ASCII
		"SELECT 'a' < 'B'",                          // ordering between two of the connection's texts
		"SELECT id FROM t WHERE (SELECT 'a') < 'b'", // a subquery is no anchor
		"SELECT id FROM t WHERE s = 'a' AND 'b' < 'c'",
	} {
		calls := rig.f.calls
		if got := firstCell(t, rig.run(t, stmt)); got != "mysql" || rig.last() != "mysql/session_differs" {
			t.Errorf("%q answered by %s (%s), want mysql/session_differs", stmt, got, rig.last())
		}
		if rig.f.calls != calls {
			t.Errorf("%q: the copy was asked", stmt)
		}
	}
	// A hex literal is another rung's veto (binary bytes), reached before
	// the collation's: MySQL's either way.
	calls := rig.f.calls
	if got := firstCell(t, rig.run(t, "SELECT id FROM t WHERE b = X'C3A9'")); got != "mysql" || rig.last() != "mysql/veto" {
		t.Errorf("X'C3A9' answered by %s (%s), want mysql/veto", got, rig.last())
	}
	if rig.f.calls != calls {
		t.Error("X'C3A9': the copy was asked")
	}
}

// Another collation the copy does not reproduce (not the measured general_ci
// behavior) keeps the old rule: only CollationFree statements are answered.
func TestRoutedSession_otherCollationKeepsOldRule_3718(t *testing.T) {
	rig := narrowRig(t, "utf8mb4", "utf8mb4", "11000")
	if got := firstCell(t, rig.run(t, "SELECT id FROM t ORDER BY k")); got != "copy" {
		t.Errorf("CollationFree statement answered by %s, want the copy", got)
	}
	calls := rig.f.calls
	const stmt = "SELECT status, count(*) FROM t WHERE status = 'paid' GROUP BY status"
	if got := firstCell(t, rig.run(t, stmt)); got != "mysql" || rig.last() != "mysql/session_differs" {
		t.Errorf("%q answered by %s (%s), want mysql/session_differs", stmt, got, rig.last())
	}
	if rig.f.calls != calls {
		t.Error("the copy was asked")
	}
}

// The copy-hint path applies the same rule: an ASCII report with the hint is
// answered by the copy under 11001, and an ordering between two of the
// connection's texts is refused (1235) without asking the copy.
func TestCopyHint_generalCIASCII_3718(t *testing.T) {
	r := &fakeRouter{toCopy: true}
	r.src = stockSource()
	r.src.coll = "11001"
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	res, err := rig.h.HandleQuery("SELECT /*+ DBTRAIL_COPY */ status, COUNT(*) FROM t WHERE status = 'paid' GROUP BY status")
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, res); got != "copy" {
		t.Errorf("answered by %s, want copy", got)
	}

	r2 := &fakeRouter{toCopy: true}
	r2.src = stockSource()
	r2.src.coll = "11001"
	f2 := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig2 := newHintRig(t, r2, f2, RouterConfig{AnyCopyAge: true})
	_, err = rig2.h.HandleQuery("SELECT /*+ DBTRAIL_COPY */ 'a' < 'B' FROM t")
	var me *mysql.MyError
	if !errors.As(err, &me) || me.Code != mysql.ER_NOT_SUPPORTED_YET {
		t.Errorf("error %v, want 1235 (ER_NOT_SUPPORTED_YET) for the ordering between two literals", err)
	}
	if f2.calls != 0 {
		t.Error("the copy was asked")
	}
}

// The row cap and the collation are decided in their own order: a safe ASCII
// report over the cap is counted under the cap, and an unsafe statement under
// the collation, as before.
func TestRoutedSession_rowCapGeneralCI_3718(t *testing.T) {
	rig := newSessRig(t)
	rig.r.src.coll = "11001"
	rig.f.rowCap, rig.r.resultRows = 10, 1000
	if got := firstCell(t, rig.run(t, "SELECT status, COUNT(*) FROM t WHERE status = 'paid' GROUP BY status")); got != "mysql" {
		t.Fatalf("answered by %s, want mysql", got)
	}
	if rig.last() != "mysql/result_over_row_cap" {
		t.Errorf("observed %q, want mysql/result_over_row_cap", rig.last())
	}

	rig2 := newSessRig(t)
	rig2.r.src.coll = "11001"
	rig2.f.rowCap, rig2.r.resultRows = 10, 1000
	if got := firstCell(t, rig2.run(t, "SELECT 'a' < 'B' FROM t")); got != "mysql" {
		t.Fatalf("answered by %s, want mysql", got)
	}
	if rig2.last() != "mysql/session_differs" {
		t.Errorf("observed %q, want mysql/session_differs", rig2.last())
	}
}

// A prepared statement is routed with its template, which still holds the
// placeholder: the collation keeps it on MySQL even with an ASCII argument.
// An optimization that interpolates first must apply the same rule to the
// interpolated text, as the copy-hint path does.
func TestRoutedSession_generalCIPrepared_3718(t *testing.T) {
	rig := narrowRig(t, "utf8mb4", "utf8mb4", "11001")
	_, _, sel, err := rig.h.HandleStmtPrepare("SELECT status, count(*) FROM t WHERE status = ? GROUP BY status")
	if err != nil {
		t.Fatal(err)
	}
	calls := rig.f.calls
	res, err := rig.h.HandleStmtExecute(sel, "", []any{strArg("paid")})
	if err != nil || binaryFirstCell(t, res) != "mysql" || rig.last() != "mysql/session_differs" {
		t.Errorf("%v (%s), want mysql/session_differs", err, rig.last())
	}
	if rig.f.calls != calls {
		t.Error("the copy was asked")
	}
}

// The read-back marks the measured general_ci behavior only on probe 11001.
func TestSessionFromReadBack_generalCIFlag_3718(t *testing.T) {
	instants := zoneProbeInstants(time.Now())
	for _, tc := range []struct {
		coll string
		want bool
	}{
		{"11001", true},  // utf8mb4_general_ci / utf8mb3_general_ci
		{"11110", false}, // utf8mb4_0900_ai_ci: reproducible, no veto at all
		{"11111", false}, // utf8mb4_unicode_ci: reproducible with the PAD SPACE note
		{"11000", false}, // another collation: the old rule
		{"11100", false},
	} {
		src := stockSource()
		src.cs, src.csConn, src.coll = "utf8mb4", "utf8mb4", tc.coll
		rs, err := sessionFromReadBack(src.sessionRow(sessionReadBackSQL(instants)), instants, nil)
		if err != nil {
			t.Fatal(err)
		}
		if rs.collationGeneralCI != tc.want {
			t.Errorf("probe %s: collationGeneralCI = %v, want %v", tc.coll, rs.collationGeneralCI, tc.want)
		}
		if tc.coll == "11001" && rs.collationDiffers == "" {
			t.Error("probe 11001: collationDiffers must stay set for what the rule still refuses")
		}
		if tc.coll != "11001" && rs.collationGeneralCI {
			t.Errorf("probe %s: flag set outside the measured behavior", tc.coll)
		}
	}
}
