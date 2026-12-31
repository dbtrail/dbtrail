package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/shim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// A server group on the PostgreSQL port (#3925).
//
// The database name picks a server there, so it picks a group the same way:
// dbname=<group> reads every server of the group as one, with the column
// dbtrail_server in front. A group is matched only after every server's id
// and name, and only for the port's own password: an application login opens
// its server and no other.
//
// The copies answer everything. There is no one PostgreSQL a statement could
// be sent to, so nothing is forwarded, whatever the servers' forwarding users
// are, and none is needed. The port otherwise serves no connection that
// reaches the copy alone, because for some statements the copy's rows are not
// PostgreSQL's. Here the ones it knows how to refuse are refused, and an
// answer that may differ comes with a NOTICE that says what in the statement
// may differ (pgshim.Binding.Group).

// pgGroupForwardingOff is why nothing of a group's connection is sent to a
// source, for SHOW dbtrail.router_status.
const pgGroupForwardingOff = "the connection reads a group of servers, which has no one source to send a statement to"

// pgGroupLogin is what pgPortLogin binds for a connection to group g.
func pgGroupLogin(ctx context.Context, srv *console.Server, g console.FlashbackGroupTarget, timeout time.Duration, gate *shim.Gate, logger *slog.Logger, lanes *pgCopyLanes, orders *pgWrittenOrders) (*pgshim.Binding, *pgshim.Error) {
	members, err := g.Members(ctx)
	if err != nil {
		return nil, &pgshim.Error{Code: "08006", Message: err.Error()}
	}
	for _, m := range members {
		if !srv.SourceIsPostgres(m.ID) {
			return nil, &pgshim.Error{Code: "0A000", Message: fmt.Sprintf(
				"the servers of group %q are not PostgreSQL servers, and this port serves PostgreSQL servers only; read the group with a MySQL client on the MySQL port", g.Name)}
		}
	}
	actor := "group:" + g.Name
	cfg := flashbackConfig{QueryTimeout: timeout}.withDefaults()
	engine := shim.NewHandlerWithConfig(nil, flashbackShimConfig(console.FlashbackTarget{NoArchive: true}, cfg, gate), logger)
	engine.BindActor(actor)
	engine.BindTimeTravelGroup(groupTimeTravel(g, cfg, gate, logger))
	bound := &pgshim.Binding{Actor: actor, Schema: pgPortSchema, Group: g.Name, TimeTravel: engine, Close: engine.Close}
	bound.TimeTravelRefusal = func() string {
		members, err := g.Members(ctx)
		if err != nil {
			return "" // the statement says it
		}
		for _, m := range members {
			if why := m.TimeTravelRefusal(); why != "" {
				return "server " + m.Name + ": " + why
			}
		}
		return ""
	}
	bound.Status = func(ctx context.Context, last pgshim.LastAnswer) [][2]string {
		out := [][2]string{{"group", g.Name}}
		if now, err := g.Members(ctx); err != nil {
			out = append(out, [2]string{"servers", "unknown: " + err.Error()})
		} else {
			names := make([]string, len(now))
			for i, m := range now {
				names[i] = m.Name
			}
			out = append(out, [2]string{"servers", strings.Join(names, ", ")})
		}
		out = append(out, [2]string{"forwarding", "off"}, [2]string{"forwarding_off_reason", pgGroupForwardingOff}, [2]string{"forwarding_account", "none"})
		return append(out, last.Rows()...)
	}
	if g.SQL == nil {
		why := g.SQLUnavailable
		bound.Run = func(context.Context, string, pgshim.RunOptions) (sqlsandbox.Result, error) {
			return sqlsandbox.Result{}, &pgshim.Error{Code: "55000", Message: "SQL on the copy is not available for this group: " + why}
		}
		return bound, nil
	}
	copySQL := g.SQL
	bound.WrittenOrders = orders.of(actor)
	// within is ctx held to the port's own cap: an index that hangs must not
	// hold the statement.
	within := func(ctx context.Context) (context.Context, context.CancelFunc) {
		if timeout > 0 {
			return context.WithTimeout(ctx, timeout)
		}
		return ctx, func() {}
	}
	bound.NotCaptured = func(ctx context.Context) ([]pgshim.TableNotCaptured, error) {
		ctx, cancel := within(ctx)
		defer cancel()
		lost, err := copySQL.PGTablesNotCaptured(ctx)
		return pgNotCapturedTables(lost), err
	}
	bound.CaptureState = pgGroupCaptureState(srv, g, logger)
	lane := &pgConnLane{lanes: lanes}
	bound.Place = lane.placeWithin(timeout)
	bound.Run = func(ctx context.Context, statement string, opts pgshim.RunOptions) (sqlsandbox.Result, error) {
		ctx, cancel := within(ctx)
		defer cancel()
		schema := opts.Schema
		if schema == "" {
			schema = pgPortSchema
		}
		return lane.run(ctx, opts, func(ctx context.Context) (sqlsandbox.Result, error) {
			return copySQL.Run(pgRunContext(ctx, opts), statement, schema, pgCopySession(opts))
		})
	}
	noCopyYet := func(err error) error {
		if why := copySQL.PGNoCopyYet(err); why != "" {
			return &pgshim.Error{Code: "55000", Message: why}
		}
		return err
	}
	bound.CopyTableNames = func(ctx context.Context) ([][2]string, error) {
		ctx, cancel := within(ctx)
		defer cancel()
		names, err := copySQL.PGCopyViewNames(ctx)
		return names, noCopyYet(err)
	}
	bound.CatalogStamp = func(ctx context.Context) (string, error) {
		ctx, cancel := within(ctx)
		defer cancel()
		stamp, err := copySQL.PGCopyStamp(ctx)
		return stamp, noCopyYet(err)
	}
	bound.Catalog = func(ctx context.Context) ([]pgshim.CatalogTable, error) {
		ctx, cancel := within(ctx)
		defer cancel()
		// The servers' sources are not asked about their collations (nil):
		// the snapshots' record stands, and what it does not say is unknown.
		tables, err := pgCopyCatalog(ctx, copySQL, func(ctx context.Context, statement string) (sqlsandbox.Result, error) {
			return copySQL.Run(console.WithPGCatalogRead(ctx), statement, pgPortSchema, pgCatalogSession)
		}, nil)
		return tables, noCopyYet(err)
	}
	return bound, nil
}

// pgGroupCaptureState is the worst of the servers' own verdicts
// (pgPortCaptureState), with the server it is about.
func pgGroupCaptureState(srv *console.Server, g console.FlashbackGroupTarget, logger *slog.Logger) func(context.Context) (pgshim.CaptureState, error) {
	return func(ctx context.Context) (pgshim.CaptureState, error) {
		members, err := g.Members(ctx)
		if err != nil {
			return pgshim.CaptureState{}, err
		}
		var worst pgshim.CaptureState
		for _, m := range members {
			ask := pgPortCaptureState(m.ID, m.IndexDB, srv.PostgresForwardTarget(m.ID).DSN, logger)
			if ask == nil {
				ask = pgCaptureStateNoSource(m.IndexDB)
			}
			st, err := ask(ctx)
			if err != nil {
				return pgshim.CaptureState{}, err
			}
			if st.Kind == "" || worst.Kind == pgshim.CaptureStale || worst.Kind == st.Kind {
				continue
			}
			worst = pgshim.CaptureState{Kind: st.Kind, Why: "server " + m.Name + ": " + st.Why}
		}
		return worst, nil
	}
}

var errPGNoAccountToAsk = &pgCaptureAskError{cause: "it has no forwarding user to ask its PostgreSQL with whether it wrote since",
	err: errors.New("the server has no forwarding user")}
