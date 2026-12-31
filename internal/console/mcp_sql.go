package console

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/auth"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/mcptools"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The console half of the MCP sql tool (#2456): the tool (mcptools.MakeSQLTool)
// owns the caps, the echoed statement, the access-rule refusal and the audit
// record; this binds it to the same path POST /api/sql runs (runSQL: the
// local-copy gates, the slot, the per-statement views) and turns that path's
// errors into text an MCP client can be shown.

// mcpSQLRunner binds the sql tool to one server's bundle.
func (s *Server) mcpSQLRunner(b *bundle) mcptools.SQLRunFunc {
	return func(ctx context.Context, statement, schema string, maxRows int) (mcptools.SQLAnswer, error) {
		if b.noArchive {
			return mcptools.SQLAnswer{}, errors.New("archive access is disabled for this server, so its copy cannot be read")
		}
		// The other servers the statement may name with three parts (#3928),
		// under the rules of the SQL page (#3927). No session reaches /mcp,
		// and access rules, which are the process's here, already refused the
		// call in the tool: what is left to ask of another server is that
		// its archive access is on.
		guests := s.sqlGuestCandidates(ctx, func(g *bundle) bool { return g != nil && !g.noArchive && s.sqlRunner != nil }, b, statement)
		out, err := s.runSQL(withSQLGuests(ctx, guests), b, mcpSQLUser(ctx), statement, schema, maxRows, s.sqlCopySession(b))
		if err != nil {
			return mcptools.SQLAnswer{}, mcpSQLError(s.sqlUnknownServer(err, b))
		}
		ans := mcptools.SQLAnswer{Result: out.Result, CopyUpdatedAt: out.CopyUpdatedAt, OlderCopy: out.OlderCopyNote}
		if guests != nil {
			ans.OtherServers = mcpServersRead(guests.read)
		}
		return ans, nil
	}
}

func mcpServersRead(read []sqlGuestRead) []mcptools.SQLOtherServer {
	var out []mcptools.SQLOtherServer
	for _, g := range read {
		out = append(out, mcptools.SQLOtherServer{ID: g.ID, Name: g.Name, CopyUpdatedAt: g.CopyUpdatedAt})
	}
	return out
}

// mcpSQLGroups gives the sql tool the installation's server groups (#3925),
// nil for a token that may not read the server list (servers:read): the
// groups' own list needs that permission, and an answer over a group names
// its servers.
func (s *Server) mcpSQLGroups(pol *ext.AccessPolicy) *mcptools.SQLGroups {
	if !pol.Allows(ext.PermServersRead) {
		return nil
	}
	return &mcptools.SQLGroups{Names: s.groupNames(), Run: func(ctx context.Context, name, statement, schema string, maxRows int) (mcptools.SQLAnswer, error) {
		if s.profileActive || len(s.denyTables) > 0 || len(s.redactCols) > 0 {
			return mcptools.SQLAnswer{}, mcptools.ErrSQLAccessRules
		}
		g, ok := s.cm.reg.Group(name)
		if !ok {
			quoted := make([]string, 0)
			for _, n := range s.groupNames() {
				quoted = append(quoted, strconv.Quote(n))
			}
			if len(quoted) == 0 {
				return mcptools.SQLAnswer{}, fmt.Errorf("unknown group %q: there is no server group here; pass server instead", name)
			}
			return mcptools.SQLAnswer{}, fmt.Errorf("unknown group %q: use one of %s", name, strings.Join(quoted, ", "))
		}
		out, err := s.runSQLGroup(ctx, g, func(b *bundle) bool { return b != nil && !b.noArchive }, mcpSQLUser(ctx), statement, schema, maxRows, nil)
		if err != nil {
			return mcptools.SQLAnswer{}, mcpSQLError(err)
		}
		oldest, _ := sqlGroupAges(out.Read)
		return mcptools.SQLAnswer{Result: out.Result, CopyUpdatedAt: oldest, Group: g.Name, GroupServers: mcpServersRead(out.Read)}, nil
	}}
}

func (s *Server) groupNames() []string {
	var out []string
	for _, g := range s.cm.reg.Groups() {
		out = append(out, g.Name)
	}
	return out
}

// mcpSQLUser keys the one-query-at-a-time slot for an MCP call: the token's
// identity, so an agent calling in a loop waits its turn behind its own last
// statement like a person on the SQL page does, and two different tokens do
// not wait on each other.
func mcpSQLUser(ctx context.Context) string {
	if ti := auth.TokenInfoFromContext(ctx); ti != nil && ti.UserID != "" {
		return "mcp:" + ti.UserID
	}
	return "mcp"
}

// sqlEventsInS3MCPMessage is sqlEventsInS3Message for an MCP client, which
// has no Events page but has the history tools.
const sqlEventsInS3MCPMessage = "the change history for this server is on S3, so events cannot be read with SQL here; the tables can. " +
	"For the history of rows, use the query or reconstruct tools"

// mcpSQLError maps runSQL's errors to what an MCP client is shown. The
// runner's typed errors already read as sentences and pass through; a worker
// failure, whose text can carry host paths, and anything unknown are logged
// and replaced, as writeSQLError does for the browser.
func mcpSQLError(err error) error {
	var refusal *sqlRefusal
	var refused *sqlsandbox.RefusedError
	var qerr *sqlsandbox.QueryError
	var timeout *sqlsandbox.TimeoutError
	var busy *sqlsandbox.BusyError
	var werr *sqlsandbox.WorkerError
	switch {
	case errors.As(err, &refusal):
		switch refusal.Message {
		case sqlCopyNotLocalMessage:
			return errors.New(sqlCopyNotLocalPortMessage)
		case sqlEventsInS3Message:
			return errors.New(sqlEventsInS3MCPMessage)
		}
		return errors.New(refusal.Message)
	case errors.Is(err, sqlsandbox.ErrCopyNotLocal):
		return errors.New(sqlCopyNotLocalPortMessage)
	case errors.As(err, &timeout):
		return fmt.Errorf("%w; narrow it (a WHERE on a table, or a smaller window on events)", timeout)
	case errors.As(err, &refused), errors.As(err, &qerr), errors.As(err, &busy),
		errors.Is(err, sqlsandbox.ErrBusy), errors.Is(err, sqlsandbox.ErrResultTooLarge),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.As(err, &werr):
		slog.Error("console: the SQL worker failed", "error", err, "surface", "mcp")
		return errors.New(sqlWorkerFailedMessage)
	default:
		slog.Error("console: sql query failed", "error", err, "surface", "mcp")
		return errors.New("the query could not be run; DBTrail's log has the details")
	}
}
