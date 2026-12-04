//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3457: a result set the port forwards reaches the client with the warning
// count the source gave it. Every count is compared with what the same
// statement says on the source itself.
func TestIntegrationForwardedWarningCount_3457(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestDB(t)
	forwardedWarningCount(t, srcDB, testutil.IntegrationDSN(srcName), srcName)
}

func TestIntegrationForwardedWarningCountMariaDB_3457(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	testutil.SkipIfNoMariaDB(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	forwardedWarningCount(t, srcDB, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true", srcName)
}

func forwardedWarningCount(t *testing.T, srcDB *sql.DB, sourceDSN, srcName string) {
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	const digits = "(SELECT 0 d UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9)"
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'live')",
		"CREATE TABLE nums (n INT NOT NULL PRIMARY KEY)",
		"INSERT INTO nums SELECT 1+a.d+10*b.d+100*c.d FROM " + digits + " a, " + digits + " b, (SELECT 0 d UNION SELECT 1 UNION SELECT 2) c",
		"ANALYZE TABLE orders, nums",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var version string
	if err := srcDB.QueryRow("SELECT @@version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Log("source:", version)
	routeDSN := routeAccountDSN(t, sourceDSN)
	baseDir := t.TempDir()
	writeRoutingBaseline(t, baseDir, srcName, time.Minute, 2)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeDSN, BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: time.Hour, ScanRows: 2},
		StatementShape: readrouter.Fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}, RouteStatus: true})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })

	cfg, err := drivermysql.ParseDSN(routeDSN)
	if err != nil {
		t.Fatal(err)
	}
	// go-mysql's client asks for CLIENT_DEPRECATE_EOF unless told not to, and
	// against the source it reads a result set's count only when it did not.
	// The port agrees to it for no client and ends its result sets with an
	// EOF for both.
	dial := func(t *testing.T, addr, user, pass string, deprecateEOF bool, attrs map[string]string) *client.Conn {
		t.Helper()
		c, err := client.Connect(addr, user, pass, srcName, func(c *client.Conn) error {
			if !deprecateEOF {
				c.UnsetCapability(gomysql.CLIENT_DEPRECATE_EOF)
			}
			if attrs != nil {
				c.SetAttributes(attrs)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	direct := func(t *testing.T) *client.Conn { return dial(t, cfg.Addr, cfg.User, cfg.Passwd, false, nil) }
	port := func(t *testing.T, attrs map[string]string) *client.Conn {
		return dial(t, ln.Addr().String(), ent.ID, "tok", true, attrs)
	}
	text := func(c *client.Conn, q string) (*gomysql.Result, error) { return c.Execute(q) }
	prepared := func(c *client.Conn, q string) (*gomysql.Result, error) {
		st, err := c.Prepare(q)
		if err != nil {
			return nil, err
		}
		defer st.Close()
		return st.Execute()
	}
	// shown is what SHOW WARNINGS lists, as "code|message", and the count its
	// own answer carries.
	shown := func(t *testing.T, c *client.Conn) ([]string, uint16) {
		t.Helper()
		r, err := c.Execute("SHOW WARNINGS")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for i := range r.Values {
			code, _ := r.GetString(i, 1)
			msg, _ := r.GetString(i, 2)
			out = append(out, code+"|"+msg)
		}
		return out, r.Warnings
	}

	const many = "SELECT 1/0 FROM nums a, nums b"
	statements := []struct {
		q    string
		want int // the count, -1 for whatever the source says
	}{
		{"SELECT 1/0", 1},
		{"SELECT 1", 0},
		{"SELECT 1/0, 2/0, CAST('1a' AS UNSIGNED)", 3},
		{"SELECT status FROM orders WHERE id = 99", 0},
		{"SELECT n, 1/0 FROM nums WHERE n <= 5 ORDER BY n", -1},
		{"SELECT n FROM nums WHERE n <= 5 AND n/0 IS NOT NULL", -1},
		{"SELECT 1/0, REPEAT('x', 70000)", 1},
		{many, -1},
		{"SET @x = CAST('1a' AS UNSIGNED)", 1},
		{"SELECT 2", 0},
		{"INSERT IGNORE INTO orders VALUES (9, CONCAT('a', 1/0))", -1},
		{"SELECT id FROM orders WHERE id = 1", 0},
	}
	compare := func(t *testing.T, how string, pc, dc *client.Conn, fixed bool, run func(*client.Conn, string) (*gomysql.Result, error)) {
		t.Helper()
		// In a transaction every statement is the source's; one at a time,
		// for the row they both insert.
		type answer struct {
			count, showCount uint16
			rows             int
			shown            []string
		}
		ask := func(c *client.Conn) []answer {
			t.Helper()
			var out []answer
			if _, err := c.Execute("START TRANSACTION"); err != nil {
				t.Fatal(err)
			}
			for _, s := range statements {
				r, err := run(c, s.q)
				if err != nil {
					t.Fatalf("%s: %s: %v", how, s.q, err)
				}
				a := answer{count: r.Warnings}
				if r.Resultset != nil {
					a.rows = r.RowNumber()
				}
				a.shown, a.showCount = shown(t, c)
				out = append(out, a)
			}
			if _, err := c.Execute("ROLLBACK"); err != nil {
				t.Fatal(err)
			}
			return out
		}
		ps, ds := ask(pc), ask(dc)
		for i, s := range statements {
			p, d := ps[i], ds[i]
			if p.count != d.count || (fixed && s.want >= 0 && int(p.count) != s.want) {
				t.Errorf("%s: %s: %d warnings through the port, %d on the source, want %d", how, s.q, p.count, d.count, s.want)
			}
			if p.rows != d.rows || strings.Join(p.shown, "\n") != strings.Join(d.shown, "\n") || p.showCount != d.showCount {
				t.Errorf("%s: %s: through the port %d rows and %d lines of SHOW WARNINGS (count %d), on the source %d and %d (count %d)",
					how, s.q, p.rows, len(p.shown), p.showCount, d.rows, len(d.shown), d.showCount)
			}
			if s.q == "SELECT 1/0" && fixed && (len(p.shown) != 1 || !strings.HasPrefix(p.shown[0], "1365|Division by")) {
				t.Errorf("%s: SHOW WARNINGS after SELECT 1/0: %q", how, p.shown)
			}
			if s.q == many {
				t.Logf("%s: %s: %d rows, count %d, %d lines", how, s.q, p.rows, p.count, len(p.shown))
				if p.rows != 90000 {
					t.Errorf("%s: %d rows", s.q, p.rows)
				}
			}
		}
	}
	for _, deprecateEOF := range []bool{true, false} {
		name := "client without CLIENT_DEPRECATE_EOF"
		if deprecateEOF {
			name = "client with CLIENT_DEPRECATE_EOF"
		}
		t.Run(name, func(t *testing.T) {
			pc, dc := dial(t, ln.Addr().String(), ent.ID, "tok", deprecateEOF, nil), direct(t)
			compare(t, "text", pc, dc, true, text)
			compare(t, "prepared", pc, dc, true, prepared)
			// The ends of what a session keeps.
			for _, limit := range []string{"0", "65535"} {
				for _, c := range []*client.Conn{pc, dc} {
					if _, err := c.Execute("SET SESSION max_error_count = " + limit); err != nil {
						t.Fatal(err)
					}
				}
				compare(t, "text, max_error_count "+limit, pc, dc, limit != "0", text)
			}
		})
	}

	t.Run("an error part way, and what comes after", func(t *testing.T) {
		pc, dc := port(t, nil), direct(t)
		const fails = "SELECT a.n, 1/0, REPEAT('x', 500), (SELECT b.n FROM nums b WHERE a.n >= 300 AND b.n < 3) FROM nums a ORDER BY a.n"
		for _, c := range []*client.Conn{pc, dc} {
			if _, err := c.Execute("START TRANSACTION"); err != nil {
				t.Fatal(err)
			}
			rows := 0
			err := c.ExecuteSelectStreaming(fails, &gomysql.Result{}, func([]gomysql.FieldValue) error { rows++; return nil }, nil)
			if err == nil || !strings.Contains(err.Error(), "1242") || rows == 0 {
				t.Fatalf("%d rows, error %v: want 1242 after the first rows", rows, err)
			}
			r, err := c.Execute("SELECT 1")
			if err != nil || r.Warnings != 0 {
				t.Fatalf("after the error: %+v, %v; want no warnings", r, err)
			}
			if r, err = c.Execute("SELECT 1/0"); err != nil || r.Warnings != 1 {
				t.Fatalf("SELECT 1/0 after the error: %+v, %v; want 1 warning", r, err)
			}
		}
	})

	t.Run("not carried to what the port answers itself", func(t *testing.T) {
		pc := port(t, nil)
		raise := func() {
			t.Helper()
			if r, err := pc.Execute("SELECT 1/0"); err != nil || r.Warnings != 1 {
				t.Fatalf("SELECT 1/0: %+v, %v", r, err)
			}
		}
		raise()
		if r, err := pc.Execute("SHOW ROUTER STATUS"); err != nil || r.Warnings != 0 {
			t.Errorf("SHOW ROUTER STATUS: %+v, %v; want no warnings", r, err)
		}
		// A refusal of the port's, read again with SHOW WARNINGS.
		raise()
		if _, err := pc.Execute("START REPLICA"); err == nil {
			t.Error("START REPLICA was not refused")
		}
		if got, n := shown(t, pc); len(got) != 1 || !strings.HasPrefix(got[0], "1227|") || n != 0 {
			t.Errorf("SHOW WARNINGS after the refusal: %q, count %d", got, n)
		}
		raise()
		if _, err := pc.Execute("USE " + srcName); err != nil {
			t.Fatal(err)
		}
		if err := pc.Ping(); err != nil {
			t.Fatal(err)
		}
		// The copy's answer, right after: as it was.
		raise()
		r, err := pc.Execute("SELECT status, count(*) FROM orders GROUP BY status")
		if err != nil {
			t.Fatal(err)
		}
		if side, _ := r.GetString(0, 0); side != "copy" || r.Warnings != 0 {
			t.Errorf("the copy's answer: %s, %d warnings, want the copy's with none", side, r.Warnings)
		}
		if got, n := shown(t, pc); len(got) != 0 || n != 0 {
			t.Errorf("SHOW WARNINGS after the copy's answer: %q, count %d", got, n)
		}
		raise()
		if res := resetConnection(t, pc); res.code != 0 || res.closed {
			t.Fatalf("reset: %+v", res)
		}
		if got, n := shown(t, pc); len(got) != 0 || n != 0 {
			t.Errorf("SHOW WARNINGS after a reset: %q, count %d", got, n)
		}
	})

	t.Run("the note of a terminal adds one", func(t *testing.T) {
		for _, name := range []string{"mysql", "mysqlsh"} {
			pc := port(t, map[string]string{"program_name": name})
			// The one with no warnings reads a table: MariaDB keeps the list of
			// the statement before for one that reads none.
			for q, want := range map[string]uint16{"SELECT status FROM orders WHERE id = 1": 1, "SELECT 1/0": 2, "SELECT 1/0, 2/0": 3} {
				r, err := pc.Execute(q)
				if err != nil || r.Warnings != want {
					t.Errorf("%s, %s: %+v, %v; want %d warnings", name, q, r, err, want)
				}
				if got, n := shown(t, pc); len(got) != int(want) || n != 0 {
					t.Errorf("%s, %s: SHOW WARNINGS %q, count %d; want %d lines and 0", name, q, got, n, want)
				}
			}
		}
	})

	// The connection to the source itself: encrypted and not, asking for
	// session tracking and not, as text and prepared.
	// A row of more than one frame, where the source lets one through.
	const wide = "SELECT 1/0, IF(@@max_allowed_packet > 20000000, REPEAT('x', 20000000), 'small')"
	for _, mode := range []string{"disabled", "preferred"} {
		for _, track := range []bool{true, false} {
			name := "to the source, ssl " + mode
			if track {
				name += ", session tracked"
			}
			t.Run(name, func(t *testing.T) {
				f, err := readrouter.NewForwarder(routeDSN, config.SSL{Mode: mode}, readrouter.DefaultPolicy(), time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				f.TrackSession = track
				ctx := context.Background()
				for q, want := range map[string]uint16{"SELECT 1/0": 1, "SELECT 1": 0, wide: 1} {
					for range 2 {
						sink := &readrouter.BufferSink{}
						res, err := f.Forward(ctx, q, sink)
						if err != nil || res.Warnings != want || len(sink.Rows) != 1 {
							t.Fatalf("%s: %+v, %d rows, %v; want %d warnings", q, res, len(sink.Rows), err, want)
						}
						if q == wide {
							t.Logf("the wide row: %d bytes", len(sink.Rows[0][1].([]byte)))
						}
						st, err := f.Prepare(ctx, q)
						if err != nil {
							t.Fatal(err)
						}
						sink = &readrouter.BufferSink{}
						res, err = st.Execute(ctx, nil, sink)
						if err != nil || res.Warnings != want || len(sink.Rows) != 1 {
							t.Fatalf("prepared %s: %+v, %d rows, %v; want %d warnings", q, res, len(sink.Rows), err, want)
						}
						st.Close()
					}
				}
				cipher := &readrouter.BufferSink{}
				if _, err := f.Forward(ctx, "SHOW STATUS LIKE 'Ssl_cipher'", cipher); err != nil || len(cipher.Rows) != 1 {
					t.Fatalf("Ssl_cipher: %d rows, %v", len(cipher.Rows), err)
				}
				t.Logf("cipher %q", cipher.Rows[0][1])
				if f.SessionTracked() != track {
					t.Errorf("the session is tracked: %v, want %v", f.SessionTracked(), track)
				}
				if track {
					f.TakeSessionChanged()
					if _, err := f.Forward(ctx, "SET SESSION sql_select_limit = 5", &readrouter.BufferSink{}); err != nil || !f.TakeSessionChanged() {
						t.Errorf("a change to the session was not reported (%v)", err)
					}
				}
			})
		}
	}
}
