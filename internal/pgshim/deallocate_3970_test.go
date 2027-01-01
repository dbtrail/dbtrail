package pgshim

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestDeallocateStmt(t *testing.T) {
	for q, want := range map[string]string{
		"DEALLOCATE ALL":                     "ALL",
		"deallocate prepare all;":            "ALL",
		`DEALLOCATE "_pg3_0"`:                "name _pg3_0",
		"DEALLOCATE PREPARE Abc":             "name abc",
		"DEALLOCATE prepare":                 "name prepare",
		`DEALLOCATE "ALL"`:                   "name ALL",
		`DEALLOCATE "all"`:                   "name all",
		"DEALLOCATE":                         "",
		"DEALLOCATE a b":                     "",
		"DEALLOCATE ALL; DELETE FROM orders": "",
		"DEALLOCATE 'a'":                     "",
		`"deallocate" a`:                     "",
		"PREPARE a AS SELECT 1":              "",
	} {
		got := ""
		if c := deallocateStmt(q); c != nil {
			got = "name " + c.name
			if c.all {
				got = "ALL"
			}
		}
		if got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}

// A connection that the copy alone answers: the statement is gone after its
// DEALLOCATE, its name can be prepared again, and ALL leaves none.
func TestDeallocate_onTheCopy(t *testing.T) {
	conn := dialEcho(t, &echoLogin{}, pgx.QueryExecModeExec)
	pc := conn.PgConn()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	prepare := func(name string) {
		t.Helper()
		if _, err := pc.Prepare(ctx, name, "SELECT stmt FROM t WHERE id = 1", nil); err != nil {
			t.Fatalf("prepare %s: %v", name, err)
		}
	}
	run := func(name string) string { return pgCode(pc.ExecPrepared(ctx, name, nil, nil, nil).Read().Err) }
	dealloc := func(q, tag, code string) {
		t.Helper()
		got, err := pc.Exec(ctx, q).ReadAll()
		if pgCode(err) != code || code == "" && (err != nil || got[0].CommandTag.String() != tag) {
			t.Fatalf("%s: %v, %v, want %q %q", q, got, err, tag, code)
		}
	}
	prepare("a")
	prepare("B")
	dealloc("DEALLOCATE a", "DEALLOCATE", "")
	if got := run("a"); got != "26000" {
		t.Errorf("a after its DEALLOCATE: %q", got)
	}
	if got := run("B"); got != "" {
		t.Errorf("B, which was not dropped: %q", got)
	}
	dealloc("DEALLOCATE b", "", "26000") // B, in quotes, is another name
	prepare("a")
	dealloc("DEALLOCATE ALL", "DEALLOCATE ALL", "")
	dealloc("DEALLOCATE ALL", "DEALLOCATE ALL", "")
	for _, n := range []string{"a", "B"} {
		if got := run(n); got != "26000" {
			t.Errorf("%s after DEALLOCATE ALL: %q", n, got)
		}
	}
	// In a failed block it is refused, as on PostgreSQL.
	dealloc("BEGIN", "BEGIN", "")
	dealloc("DEALLOCATE nosuch", "", "26000")
	dealloc("DEALLOCATE ALL", "", "25P02")
	dealloc("ROLLBACK", "ROLLBACK", "")
}
