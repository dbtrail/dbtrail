package pgshim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/shim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// A connection that reads a group sends nothing to a source: the copy
// answers, the reason says why, and an answer PostgreSQL may give otherwise
// comes with a notice that says so. One the copy answers the same has none.
func TestGroup_answersOnTheCopyAndSaysWhatMayDiffer(t *testing.T) {
	var mu sync.Mutex
	var notices []string
	var routed []RouteNote
	engine := shim.NewHandlerWithConfig(nil, shim.Config{NoArchive: true}, discardLogger())
	engine.BindTimeTravelGroup(func(context.Context) ([]shim.GroupMember, error) {
		return nil, errors.New(`server "pgb" cannot be opened`)
	})
	login := func(_ context.Context, _, database string, password *Password, _ func()) (*Binding, *Error) {
		if !password.Matches([]string{portPassword}) {
			return nil, &Error{Code: "28P01", Message: "no"}
		}
		return &Binding{Actor: "group:shards", Schema: "public", Group: database, TimeTravel: engine,
			Run: func(_ context.Context, stmt string, opts RunOptions) (sqlsandbox.Result, error) {
				if opts.Probe && opts.TimeZone != "" {
					// The question about a time zone: each instant in it.
					loc, err := time.LoadLocation(opts.TimeZone)
					if err != nil {
						return sqlsandbox.Result{}, err
					}
					var res sqlsandbox.Result
					var row []any
					for _, m := range regexp.MustCompile(`TIMESTAMPTZ '([^+]+)\+00'`).FindAllStringSubmatch(stmt, -1) {
						at, err := time.Parse(time.DateTime, m[1])
						if err != nil {
							return sqlsandbox.Result{}, err
						}
						res.Columns = append(res.Columns, sqlsandbox.Column{Name: "c", Type: "VARCHAR"})
						row = append(row, at.In(loc).Format(time.DateTime))
					}
					res.Rows = [][]any{row}
					return res, nil
				}
				return sqlsandbox.Result{Columns: []sqlsandbox.Column{{Name: "n", Type: "INTEGER"}}, Rows: [][]any{{json.Number("1")}}}, nil
			},
			Catalog: func(context.Context) ([]CatalogTable, error) {
				return []CatalogTable{{Schema: "public", Name: "orders", OID: 16400, Columns: []CatalogColumn{
					{Name: "dbtrail_server", Type: "VARCHAR", SourceType: 25, SourceTypeMod: -1},
					{Name: "id", Type: "INTEGER", SourceType: 23, SourceTypeMod: -1}}}}, nil
			},
			Routed: func(n RouteNote) {
				mu.Lock()
				defer mu.Unlock()
				routed = append(routed, n)
			}}, nil
	}
	addr := serveAddrCfg(t, Config{Login: login})
	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://app:%s@%s/shards", portPassword, addr))
	if err != nil {
		t.Fatal(err)
	}
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		mu.Lock()
		defer mu.Unlock()
		notices = append(notices, n.Message)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, c := range []struct{ stmt, may string }{
		{"SELECT count(*) FROM orders", ""},
		{"SELECT id FROM orders WHERE id > 1 ORDER BY id", ""},
		{"SELECT count(*) FROM orders WHERE now() > '2026-01-01'", "now()"},
		{"SHOW TABLES", ""},
	} {
		mu.Lock()
		notices, routed = nil, nil
		mu.Unlock()
		if _, err := conn.PgConn().Exec(ctx, c.stmt).ReadAll(); err != nil {
			t.Errorf("%s: %v", c.stmt, err)
			continue
		}
		mu.Lock()
		all := strings.Join(notices, " | ")
		if (c.may == "") != (all == "") || !strings.Contains(all, c.may) {
			t.Errorf("%s: notices = %q, want one about %q", c.stmt, all, c.may)
		}
		if len(routed) != 1 || routed[0].Side != RouteCopy || routed[0].Reason != ReasonServerGroup {
			t.Errorf("%s: routed = %+v", c.stmt, routed)
		}
		mu.Unlock()
	}
	// Another time zone: compared in UTC only.
	if _, err := conn.PgConn().Exec(ctx, "SET TimeZone = 'America/Bogota'").ReadAll(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	notices = nil
	mu.Unlock()
	if _, err := conn.PgConn().Exec(ctx, "SELECT count(*) FROM orders").ReadAll(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if all := strings.Join(notices, " | "); !strings.Contains(all, "America/Bogota") {
		t.Errorf("a session in another zone: notices = %q", all)
	}
	mu.Unlock()
	if _, err := conn.PgConn().Exec(ctx, "SET TimeZone = 'UTC'").ReadAll(); err != nil {
		t.Fatal(err)
	}
	_, err = conn.PgConn().Exec(ctx, "SELECT * FROM _snapshot.orders AS OF '5 minutes ago' WHERE id = 1").ReadAll()
	if pe := requirePgError(t, err); !strings.Contains(pe.Message, "pgb") {
		t.Errorf("time travel over a group that cannot be read: %s", pe.Message)
	}
}
