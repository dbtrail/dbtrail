package reconstruct

import (
	"strings"
	"testing"
	"time"
)

func TestWindowStatementsSaid_3749(t *testing.T) {
	at := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	row := func(pos uint64, q string, inside bool) windowDDL {
		return windowDDL{destructiveDDL: destructiveDDL{ID: pos, Type: "ALTER TABLE", DetectedAt: at, File: "binlog.000003", Pos: pos, AfterSince: inside, AtOrBeforeUntil: inside}, Query: q}
	}
	w := DDLWindow{}
	long := "ALTER TABLE t ADD COLUMN c INT COMMENT '" + strings.Repeat("é", 400) + "'"
	got := windowStatementsSaid([]windowDDL{
		row(10, "ALTER TABLE t DROP COLUMN old_one", false),
		row(20, "ALTER TABLE t\n  MODIFY a   BIGINT", true),
		row(20, "ALTER TABLE t\n  MODIFY a   BIGINT", true),
		row(30, long, true),
		row(40, "", true),
		row(50, "ALTER TABLE t DROP COLUMN d", true),
		row(60, "ALTER TABLE t DROP COLUMN e", true),
	}, w)
	for _, want := range []string{
		"`ALTER TABLE t MODIFY a BIGINT` at 2026-12-24T12:00:00Z (binlog.000003:20); ",
		" ...` at 2026-12-24T12:00:00Z (binlog.000003:30); `ALTER TABLE` at ",
		"; and 2 more",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("want %q in: %s", want, got)
		}
	}
	if strings.Contains(got, "old_one") || strings.Count(got, "MODIFY a") != 1 || strings.Contains(got, "\uFFFD") || len(got) > 700 {
		t.Errorf("a statement outside the window, one said twice, a cut character or too long a text: %s", got)
	}
	if said := windowStatementsSaid([]windowDDL{row(10, "ALTER TABLE t DROP COLUMN x", false)}, w); said != "" {
		t.Errorf("nothing inside the window, yet: %s", said)
	}
}
