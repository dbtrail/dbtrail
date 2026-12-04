package console

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// What the PostgreSQL port says of a server before its first snapshot: the
// command that makes it, the name as one shell word. The MySQL port keeps the
// words it had.
func TestPGNoCopyYet(t *testing.T) {
	for name, word := range map[string]string{"shop": "shop", "my shop": "'my shop'", "o'brien": `'o'\''brien'`, "Tienda-Ñ": "'Tienda-Ñ'"} {
		got := pgNoCopyYet(name)
		t.Log(got)
		for _, want := range []string{`has no copy yet`, "`dbtrail snapshot run " + word + "`", "`dbtrail snapshot status " + word + "`", "with sudo"} {
			if !strings.Contains(got, want) {
				t.Errorf("%s: lacks %q: %s", name, want, got)
			}
		}
		if strings.Contains(got, "MySQL") || strings.Contains(got, "archived") || strings.Contains(got, "baseline") {
			t.Errorf("%s: %s", name, got)
		}
	}
}

func TestSQLOnCopyBeforeTheFirstSnapshot(t *testing.T) {
	f := newSQLFixture(t, &fakeSQLRunner{}, false)
	f.s.cm.boot.baselineSrc = ""
	q := &SQLOnCopy{s: f.s, b: f.s.cm.boot, user: "u", id: "shop"}
	want := pgNoCopyYet("shop")
	says := func(where string, err error, want string) {
		t.Helper()
		var un *sqlsandbox.UnavailableError
		if !errors.As(err, &un) || un.Reason != want {
			t.Errorf("%s: %v\nwant %s", where, err, want)
		}
	}
	_, err := q.PGCopyViewNames(context.Background())
	if got := q.PGNoCopyYet(err); got != want {
		t.Errorf("the capture gate's list: %v, %q", err, got)
	}
	if got := q.PGNoCopyYet(nil) + q.PGNoCopyYet(errors.New("disk")); got != "" {
		t.Errorf("any other error: %q", got)
	}
	_, err = q.Run(context.Background(), "SELECT 1 FROM orders", "", sqlsandbox.Session{PostgresRules: true})
	says("a statement of the PostgreSQL port", err, want)
	_, err = q.Run(context.Background(), "SELECT 1 FROM orders", "", sqlsandbox.Session{})
	says("a statement of the MySQL port", err, sqlNoCopyMessage)
	// A folder that cannot be read is not "no copy yet".
	if os.Geteuid() == 0 {
		return // root reads it
	}
	f.s.cm.boot.baselineSrc = f.root
	if err := os.Chmod(f.root, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(f.root, 0o755) })
	if _, err = q.PGCopyViewNames(context.Background()); err == nil || q.PGNoCopyYet(err) != "" {
		t.Errorf("a folder that cannot be read: %v", err)
	}
}
