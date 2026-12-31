package mongobaseline

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// A result is cut by its cells, as on the PostgreSQL port of the console, so what
// it takes in memory is bounded.
const (
	portMaxRows     = 200_000
	portMaxCells    = 1_000_000
	portFloorRows   = 10_000
	portResultBytes = 1 << 30
)

// PortConfig is what ServePort needs.
type PortConfig struct {
	Dir      string // the folder of the copies
	Password string
	MaxConns int
	Runner   *sqlsandbox.Runner
	Limits   sqlsandbox.Limits
}

// ServePort answers PostgreSQL clients from the newest copy until ctx ends. The
// database a client names is one of MongoDB's, and any username does.
func ServePort(ctx context.Context, ln net.Listener, cfg PortConfig) error {
	defer context.AfterFunc(ctx, func() { ln.Close() })() // Serve does not
	pgshim.WarmPasswords([]string{cfg.Password})
	return pgshim.Serve(ctx, ln, pgshim.Config{MaxConns: cfg.MaxConns, ResultBudget: pgshim.NewResultBudget(portResultBytes), Login: portLogin(cfg)})
}

func portLogin(cfg PortConfig) pgshim.LoginFunc {
	dir, limits := cfg.Dir, cfg.Limits
	limits.MaxRows = portMaxRows
	return func(ctx context.Context, user, database string, given *pgshim.Password, _ func()) (*pgshim.Binding, *pgshim.Error) {
		if !given.Matches([]string{cfg.Password}) {
			return nil, &pgshim.Error{Code: "28P01", Message: fmt.Sprintf("password authentication failed for user %q", user)}
		}
		c, err := Open(ctx, dir)
		if err != nil {
			return nil, &pgshim.Error{Code: "08006", Message: err.Error()}
		}
		schema, have := "", []string{}
		for _, t := range c.Collections {
			if t.DB == database {
				schema = t.DB
			}
			if !slices.Contains(have, t.DB) {
				have = append(have, t.DB)
			}
		}
		sort.Strings(have)
		if schema == "" {
			return nil, &pgshim.Error{Code: "3D000", Message: fmt.Sprintf("the copy has no database %q; it has %s", database, strings.Join(have, ", "))}
		}
		return &pgshim.Binding{
			Actor:      user,
			Schema:     schema,
			NoPostgres: true,
			// The copy is opened again each time: a refresh changes it.
			Run: func(ctx context.Context, statement string, opts pgshim.RunOptions) (sqlsandbox.Result, error) {
				c, err := Open(ctx, dir)
				if err != nil {
					return sqlsandbox.Result{}, &pgshim.Error{Code: "55000", Message: err.Error()}
				}
				in := opts.Schema
				if in == "" {
					in = schema
				}
				return c.Query(ctx, cfg.Runner, in, statement, limits, sqlsandbox.Session{TimeZone: opts.TimeZone, KeepJoinOrder: opts.KeepJoinOrder,
					PostgresRules: true, PostgresNames: true, SkipCommonSubplan: true, ImpliedInFilters: true,
					RetryOutOfMemoryInWrittenOrder: true, MaxCells: portMaxCells, CellsFloorRows: portFloorRows})
			},
			Catalog: func(ctx context.Context) ([]pgshim.CatalogTable, error) {
				c, err := Open(ctx, dir)
				if err != nil {
					return nil, &pgshim.Error{Code: "55000", Message: err.Error()}
				}
				var out []pgshim.CatalogTable
				for _, t := range c.Tables() {
					ct := pgshim.CatalogTable{Schema: t.Schema, Name: t.Name, PrimaryKey: t.Key}
					for _, col := range t.Columns {
						// Metabase asks for the substring of a list and then knows
						// nothing of the table. The list's own table is listed.
						if col.List {
							continue
						}
						ct.Columns = append(ct.Columns, pgshim.CatalogColumn{Name: col.Name, Type: col.Type, SourceTypeMod: -1, NotNull: slices.Contains(t.Key, col.Name)})
					}
					out = append(out, ct)
				}
				return out, nil
			},
			CatalogStamp: func(ctx context.Context) (string, error) {
				c, err := Open(ctx, dir)
				if err != nil {
					return "", err
				}
				return c.Dir() + " " + strconv.FormatUint(c.Position, 10), nil
			},
			Status: func(ctx context.Context, last pgshim.LastAnswer) [][2]string {
				if c, err := Open(ctx, dir); err == nil && c.Position != 0 {
					return append([][2]string{{"changes_until", c.AsOf()}}, last.Rows()...)
				}
				return last.Rows()
			},
		}, nil
	}
}
