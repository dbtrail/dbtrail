//go:build integration

package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/audittest"
)

// CREATE, ALTER and DROP SUBSCRIPTION on the PostgreSQL port (#3324): every
// connection is refused with 42501 before anything reads the text, so a
// connection string's password reaches no log line, no audit record, no row
// of the port's status and no source, whichever protocol or shape carried it.

const subMarker = "MARCA3324"

func TestIntegrationPGRouterSubscriptionRefused(t *testing.T) {
	logs := &lockedBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	rec := &audittest.Recorder{}
	ext.SetAuditSink(rec)
	t.Cleanup(func() { ext.SetAuditSink(nil) })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env, source := pgFwdEnv(t, ctx, 2)

	conn := "'host=db.example user=rep password=" + subMarker + " dbname=app'"
	simple := []struct{ name, sql string }{
		{"create", "CREATE SUBSCRIPTION s1 CONNECTION " + conn + " PUBLICATION p1"},
		{"create, lower case", "create subscription s1 connection " + conn + " publication p1"},
		{"create, dollar quoted", "CREATE SUBSCRIPTION s1 CONNECTION $$host=h password=" + subMarker + "$$ PUBLICATION p1"},
		{"create, tagged dollar quote", "CREATE SUBSCRIPTION s1 CONNECTION $x$host=h password=" + subMarker + "$x$ PUBLICATION p1"},
		{"create, E string", "CREATE SUBSCRIPTION s1 CONNECTION E'host=h password=" + subMarker + "' PUBLICATION p1"},
		{"create, U& string", "CREATE SUBSCRIPTION s1 CONNECTION U&'host=h password=" + subMarker + "' PUBLICATION p1"},
		{"create, connection string not quoted", "CREATE SUBSCRIPTION s1 CONNECTION host=h password=" + subMarker + " PUBLICATION p1"},
		{"create, comment between the words", "CREATE /* a /* nested */ comment */ SUBSCRIPTION s1 CONNECTION " + conn + " PUBLICATION p1"},
		{"create, line comment between the words", "CREATE -- c\n SUBSCRIPTION s1 CONNECTION " + conn + " PUBLICATION p1"},
		{"create, comment never closed", "CREATE SUBSCRIPTION s1 CONNECTION " + conn + " PUBLICATION p1 /* open"},
		{"create, string never closed", "CREATE SUBSCRIPTION s1 CONNECTION 'host=h password=" + subMarker},
		{"alter connection", "ALTER SUBSCRIPTION s1 CONNECTION " + conn},
		{"drop", "DROP SUBSCRIPTION s1"},
		{"drop if exists", "DROP SUBSCRIPTION IF EXISTS s1"},
		{"second statement of a message", "SELECT 1; CREATE SUBSCRIPTION s1 CONNECTION " + conn + " PUBLICATION p1"},
		{"inside a DO block", "DO $$BEGIN EXECUTE 'CREATE SUBSCRIPTION s1 CONNECTION ''host=h password=" + subMarker + "'' PUBLICATION p1 WITH (connect = false)'; END$$"},
	}
	for _, tc := range simple {
		t.Run("simple: "+tc.name, func(t *testing.T) {
			c := pgClient(t, ctx, env.portDSN(), nil)
			_, err := c.Exec(ctx, tc.sql).ReadAll()
			if code := sqlState(err); code != "42501" {
				t.Errorf("answered %v, want 42501", err)
			}
			// The connection goes on: the refusal is a statement's error.
			if got := one(ctx, c, "SELECT 1"); got != "1" {
				t.Errorf("after the refusal: %q", got)
			}
		})
	}

	t.Run("simple: inside a transaction block, which then fails", func(t *testing.T) {
		c := pgClient(t, ctx, env.portDSN(), nil)
		one(ctx, c, "BEGIN")
		_, err := c.Exec(ctx, "CREATE SUBSCRIPTION s1 CONNECTION "+conn+" PUBLICATION p1").ReadAll()
		if code := sqlState(err); code != "42501" {
			t.Errorf("answered %v, want 42501", err)
		}
		if c.TxStatus() != 'E' {
			t.Errorf("transaction status %c, want E (failed)", c.TxStatus())
		}
		one(ctx, c, "ROLLBACK")
	})

	t.Run("extended: the statement's text", func(t *testing.T) {
		c := pgClient(t, ctx, env.portDSN(), nil)
		res := c.ExecParams(ctx, "CREATE SUBSCRIPTION s1 CONNECTION "+conn+" PUBLICATION p1", nil, nil, nil, nil).Read()
		if code := sqlState(res.Err); code != "42501" {
			t.Errorf("answered %v, want 42501", res.Err)
		}
		if got := one(ctx, c, "SELECT 1"); got != "1" {
			t.Errorf("after the refusal: %q", got)
		}
	})

	t.Run("extended: the connection string as $1, never read", func(t *testing.T) {
		c := pgClient(t, ctx, env.portDSN(), nil)
		res := c.ExecParams(ctx, "CREATE SUBSCRIPTION s1 CONNECTION $1 PUBLICATION p1",
			[][]byte{[]byte("host=h password=" + subMarker)}, nil, nil, nil).Read()
		if code := sqlState(res.Err); code != "42501" {
			t.Errorf("answered %v, want 42501", res.Err)
		}
	})

	t.Run("extended: a named statement is never kept", func(t *testing.T) {
		c := pgClient(t, ctx, env.portDSN(), nil)
		_, err := c.Prepare(ctx, "sub", "ALTER SUBSCRIPTION s1 CONNECTION "+conn, nil)
		if code := sqlState(err); code != "42501" {
			t.Errorf("Parse answered %v, want 42501", err)
		}
		res := c.ExecPrepared(ctx, "sub", nil, nil, nil).Read()
		if code := sqlState(res.Err); code != "26000" {
			t.Errorf("the statement was kept: Execute answered %v, want 26000", res.Err)
		}
	})

	// A password written without quotes in statements that are not
	// subscription statements (a typo of one included): refused as not a
	// read, and kept out of the port's status all the same.
	t.Run("unquoted passwords in other statements", func(t *testing.T) {
		c := pgClient(t, ctx, env.portDSN(), nil)
		for _, q := range []string{
			"CREATE SUBSCRIPTON s1 CONNECTION host=h password=" + subMarker + " PUBLICATION p1",
			"ALTER ROLE app PASSWORD " + subMarker,
			"CREATE USER u PASSWORD " + subMarker,
			"CREATE USER MAPPING FOR u SERVER s OPTIONS (user 'x', password " + subMarker + ")",
			"ALTER USER app WITH PASSWORD=ab-" + subMarker,
			"SELECT 1; ALTER ROLE app PASSWORD " + subMarker,
			"SELECT 1; CREATE SUBSCRIPTON s1 CONNECTION host=h password=" + subMarker + " PUBLICATION p1",
			subMarker,
		} {
			if _, err := c.Exec(ctx, q).ReadAll(); err == nil {
				t.Errorf("%s: answered without an error", q)
			}
		}
		if got := one(ctx, c, "SELECT 1"); got != "1" {
			t.Errorf("after the refusals: %q", got)
		}
	})

	// What a DBA sees in psql: every psql on this machine (the one on the
	// PATH, and each version a PGDG install keeps apart), the full answer
	// with its DETAIL and HINT.
	t.Run("psql", func(t *testing.T) {
		var psqls []string
		if p, err := exec.LookPath("psql"); err == nil {
			psqls = append(psqls, p)
		}
		for _, v := range []string{"15", "16", "17", "18"} {
			if p := "/usr/lib/postgresql/" + v + "/bin/psql"; fileExists(p) {
				psqls = append(psqls, p)
			}
		}
		if len(psqls) == 0 {
			if os.Getenv("BINTRAIL_REQUIRE_PSQL") != "" {
				t.Fatal("psql is not installed, and BINTRAIL_REQUIRE_PSQL says it must be")
			}
			t.Skip("psql is not installed here; the wire was read with pgconn alone")
		}
		for _, psql := range psqls {
			for _, c := range []struct{ sql, want string }{
				{"CREATE SUBSCRIPTION shop CONNECTION " + conn + " PUBLICATION p1", "ERROR:  permission denied to create subscription"},
				{"DROP SUBSCRIPTION shop", "ERROR:  must be owner of subscription shop"},
			} {
				cmd := exec.CommandContext(ctx, psql, "-h", env.host, "-p", env.port, "-U", "anyone", "-d", "pgsrv", "-X", "-c", c.sql)
				cmd.Env = append(os.Environ(), "PGPASSWORD=tok", "PGSSLMODE=disable", "PGCONNECT_TIMEOUT=10")
				b, err := cmd.CombinedOutput()
				out := string(b)
				t.Logf("%s -c %q\n%s", psql, c.sql, out)
				if err == nil || !strings.Contains(out, c.want) || !strings.Contains(out, "DETAIL:  ") || !strings.Contains(out, "HINT:  ") {
					t.Errorf("%s: err %v, printed:\n%s\nwant %q with a DETAIL and a HINT", psql, err, out, c.want)
				}
			}
		}
	})

	// Nothing of the text anywhere: the logs at debug level, the audit
	// records, the port's status with its per-statement table, the source.
	if leaked(logs.String()) {
		t.Errorf("the password reached the log:\n%s", excerpt(strings.ToLower(logs.String()), strings.ToLower(subMarker)))
	}
	for _, ev := range rec.Events() {
		if b, _ := json.Marshal(ev); leaked(string(b)) {
			t.Errorf("the password reached an audit record: %s", b)
		}
	}
	status, err := json.Marshal(env.routes.doc(""))
	if err != nil {
		t.Fatal(err)
	}
	if leaked(string(status)) {
		t.Errorf("the password reached the port's status:\n%s", excerpt(strings.ToLower(string(status)), strings.ToLower(subMarker)))
	}
	if strings.Contains(strings.ToLower(string(status)), "subscription") {
		t.Errorf("a subscription statement was counted in the port's status:\n%s", excerpt(strings.ToLower(string(status)), "subscription"))
	}
	if got := one(ctx, source, "SELECT count(*) FROM pg_stat_activity WHERE query ILIKE '%"+subMarker+"%' AND pid <> pg_backend_pid()"); got != "0" {
		t.Errorf("the source saw the text: %s", got)
	}
	if got := one(ctx, source, "SELECT count(*) FROM pg_subscription"); got != "0" {
		t.Errorf("the source holds %s subscriptions", got)
	}
}

// sqlState is err's SQLSTATE, "" when it is not a PostgreSQL error.
func sqlState(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// leaked says whether s holds the marker, in any case: the port's
// fingerprint of a statement writes its words in lower case.
func leaked(s string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(subMarker))
}

// excerpt is the text around each place s holds sub, for a failure message.
func excerpt(s, sub string) string {
	var out []string
	for i := 0; i < len(s) && len(out) < 8; {
		j := strings.Index(s[i:], sub)
		if j < 0 {
			break
		}
		j += i
		lo, hi := max(0, j-300), min(len(s), j+len(sub)+100)
		out = append(out, fmt.Sprintf("...%s...", s[lo:hi]))
		i = j + len(sub)
	}
	return strings.Join(out, "\n")
}
