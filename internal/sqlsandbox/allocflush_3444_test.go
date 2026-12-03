package sqlsandbox

import (
	"context"
	"database/sql"
	"io"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

const flushThresholdSetting = "allocator_bulk_deallocation_flush_threshold"

func flushThreshold(t *testing.T, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) string {
	t.Helper()
	var v string
	if err := q.QueryRowContext(context.Background(), "SELECT current_setting('"+flushThresholdSetting+"')::VARCHAR").Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// The default this setting replaces, so an engine bump that changes it is
// noticed: the reason for the setting is how high the default is.
func TestFlushThreshold_engineDefault_3444(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := flushThreshold(t, db); got != "512.0 MiB" {
		t.Errorf("the engine's default is %q, was 512.0 MiB when 64MB was chosen: measure again (#3444)", got)
	}
}

// Every worker's session has it, from the moment it opens and after the
// lockdown: 64 MB, decimal, which a 64 MiB reservation is larger than.
func TestFlushThreshold_inTheSession_3444(t *testing.T) {
	sess := openSession(io.Discard)
	defer sess.close()
	if sess.err != nil {
		t.Fatal(sess.err)
	}
	if got := flushThreshold(t, sess.conn); got != "61.0 MiB" {
		t.Errorf("after openSession: %q, want 61.0 MiB (64 MB)", got)
	}
}

func TestFlushThreshold_inTheLockdown_3444(t *testing.T) {
	for _, c := range []struct {
		name  string
		after []string
	}{{"MySQL", nil}, {"PostgreSQL", postgresSettings}} {
		t.Run(c.name, func(t *testing.T) {
			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			lock := lockdownStatements([]string{t.TempDir()}, spillSpec{})
			stmts := append(append([]string{}, lock[:len(lock)-1]...), c.after...)
			for _, s := range append(stmts, lock[len(lock)-1]) {
				if _, err := conn.ExecContext(context.Background(), s); err != nil {
					t.Fatalf("%s: %v", s, err)
				}
			}
			if got := flushThreshold(t, conn); got != "61.0 MiB" {
				t.Errorf("after the lockdown: %q, want 61.0 MiB (64 MB)", got)
			}
			if _, err := conn.ExecContext(context.Background(), "SET "+flushThresholdSetting+" = '1GB'"); err == nil {
				t.Error("a statement could change it after the lock")
			}
		})
	}
}
