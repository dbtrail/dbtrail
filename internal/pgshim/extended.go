package pgshim

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The extended query protocol (#2767): Parse, Bind, Describe, Execute, Close,
// Sync and Flush, which JDBC, pgx in its default mode, psycopg 3 and
// node-postgres with parameters speak. Every statement still runs the way a
// simple query does (session.run, the same refusals with the same codes):
// what this adds is statements and portals with names, arguments written into
// the statement (params.go), a statement's columns said before it runs, an
// Execute that hands its rows over a few at a time, and PostgreSQL's error
// rule: after an error everything up to the next Sync is discarded, and Sync
// says the transaction status.

// Caps on what one connection keeps open. PostgreSQL has none, but there each
// is a plan; here an open portal holds its whole answer in memory.
const (
	maxStatements = 1000
	maxPortals    = 64
	// flushAfterBytes: an Execute that sends more than this flushes at its
	// end instead of keeping the rows in the buffer until the client's Sync.
	flushAfterBytes = 1 << 20
)

// maxStatementBytes is the most text the prepared statements of one
// connection may hold together, and maxPortalBytes the most answer its open
// portals may: the port runs in the process that may also capture, so one
// client must not be able to fill its memory. Variables so a test can lower
// them.
var (
	maxStatementBytes = 64 << 20
	maxPortalBytes    = 256 << 20
)

// preparedStatement is a statement Parse made.
type preparedStatement struct {
	name  string
	query string
	tmpl  template
	// paramOIDs is one type per parameter: the one the client declared, or
	// 0 when it declared none.
	paramOIDs []uint32
	// declaredOIDs are the types as the client's Parse sent them, which is
	// how the statement is parsed on the source (forward_ext.go).
	declaredOIDs []uint32
	// describedOnSource says the Describe the client got came from the
	// source, not from the copy.
	describedOnSource bool
	// capturePassed is where the capture gate let this statement through
	// (#3054): the connection, its batch and its search_path. A later
	// message of the same batch for it is not checked again.
	capturePassed *capturePass
	// rd is who reads the statement once its arguments are written in.
	rd reader
	// describedNames are the columns a Describe of the statement named,
	// which a time-travel execution is put into (runPortal).
	describedNames []string
	// describedTypes are the types a Describe of a statement for the copy
	// announced its columns with (nil for time travel, whose columns are
	// text): the client decodes every execution's cells by them.
	describedTypes []colType
	// described is the column count a Describe of the statement told the
	// client (-1 for none, and for no rows: noRows), which every portal
	// bound from it must keep: the client decodes the rows by that answer.
	described int
	// fallback is why the statement goes to the source since the copy
	// could not answer it (route.go), "" while it has not been sent there.
	fallback string
	// byCost is the side the source's plan gave the statement
	// (route_cost.go), kept once decided; zero while it was not.
	byCost routeDecision
	// byCostOneTable: the plan byCost was decided by reads one table and
	// joins nothing (fastlane.go).
	byCostOneTable bool
}

// fastLaneFor says whether st, answered by the copy under d, runs in the
// copy's lane for short statements: its plan read one table alone.
func fastLaneFor(st *preparedStatement, d routeDecision) bool {
	return d.side == RouteCopy && st.byCost.side == RouteCopy && st.byCostOneTable
}

// portal is a statement with its arguments, ready to run.
type portal struct {
	name          string
	stmt          *preparedStatement
	text          string
	resultFormats []int16
	// onSource is set for a portal bound on the source (forward_ext.go):
	// its Describe, Execute and Close are sent there.
	onSource bool
	// sourcePath is the search_path the source had when the portal was
	// bound there, under which it resolved the statement's names.
	sourcePath string
	// args are the arguments bound, judged before the copy runs the
	// portal (looseArguments).
	args []arg
	// ran is set once the statement ran; what it answered is below.
	ran   bool
	empty bool
	cols  []string // nil: the statement returns no rows
	types []colType
	rows  [][][]byte
	tag   string
	// sent is how many of rows earlier Executes handed over.
	sent int
	// bytes is about how much memory rows hold.
	bytes int
	// held is what rows count in the port's result budget while the portal
	// keeps them (resultbudget.go): from the run until the last of them is
	// sent, or the portal ends.
	held int64
	// bind is the client's Bind of a portal bound on the copy, kept so the
	// portal can be bound on the source if the copy does not answer it
	// (route.go); nil on a connection that cannot reach its source.
	bind *pgproto3.Bind
	// route is which side answers the portal, and why, for the port's
	// status; noted is set once it was told (session.routeNote).
	route routeDecision
	noted bool
	// For a portal the source answers (#3256): recorded is set once its
	// audit record was written; relayed counts the rows its Executes
	// relayed; unread is set while its last Execute stopped at the row
	// limit, and the record waits for the portal's end (recordOpenPortal).
	// auditParams lists its arguments when text could not have them
	// written in (sourceAuditText).
	recorded    bool
	relayed     int
	unread      bool
	auditParams string
	// copyFailure is the copy's run of the portal's statement that failed
	// (runPortal): recorded at the portal's end unless the source ran the
	// statement after (recordOpenPortal, recordPortal).
	copyFailure *copyFail
}

// extState is the extended protocol's state on one connection.
type extState struct {
	stmts   map[string]*preparedStatement
	portals map[string]*portal
	// skip is set by an error: messages are discarded up to the next Sync.
	skip bool
}

// noRows is preparedStatement.described for a statement said to return no
// rows (NoData).
const noRows = -2

// statementBytes is the text the named statements hold.
func (e *extState) statementBytes() int {
	n := 0
	for name, st := range e.stmts {
		if name != "" {
			n += len(st.query)
		}
	}
	return n
}

// portalBytes is the answer the open portals hold, but skip's.
func (e *extState) portalBytes(skip *portal) int {
	n := 0
	for _, p := range e.portals {
		if p != skip {
			n += p.bytes
		}
	}
	return n
}

// dropUnnamed ends the unnamed statement and portal.
func (s *session) dropUnnamed() {
	delete(s.ext.stmts, "")
	s.dropPortal("")
}

// dropPortals ends every portal: the end of a transaction, explicit or the
// implicit one a Sync closes, and of the connection.
func (s *session) dropPortals() {
	for name := range s.ext.portals {
		s.dropPortal(name)
	}
}

// dropPortal ends one portal, and gives back what its kept rows count in the
// port's result budget. Every way a portal ends goes through here.
func (s *session) dropPortal(name string) {
	p, ok := s.ext.portals[name]
	if !ok {
		return
	}
	delete(s.ext.portals, name)
	s.recordOpenPortal(p)
	s.releasePortal(p)
}

// releasePortal gives back what p's rows count in the budget and lets them
// go.
func (s *session) releasePortal(p *portal) {
	if p.held != 0 && s.budget != nil {
		s.budget.held.Add(-p.held)
	}
	// An Execute after this one finds the portal at its end and sends no row.
	p.held, p.rows, p.sent = 0, nil, 0
}

// extFail sends an extended-protocol error and discards the rest of the
// client's messages up to its Sync.
func (s *session) extFail(perr *pgErr) {
	s.fail(perr)
	s.ext.skip = true
}

// handleParse answers Parse.
func (s *session) handleParse(m *pgproto3.Parse) {
	// A Parse into the unnamed statement ends the one before, even when it
	// fails, as on PostgreSQL: a Bind after it finds none (26000), never
	// the statement before.
	if m.Name == "" {
		delete(s.ext.stmts, "")
	}
	// A subscription statement carries the source's password: refused
	// before anything else reads the text, and never kept to bind
	// (subscription_3324.go).
	if e := s.subscriptionRefusal(m.Query); e != nil {
		s.refuseSubscription(e)
		s.ext.skip = true
		return
	}
	if perr := s.abortedRefusal(m.Query); perr != nil {
		s.extFail(perr)
		return
	}
	if m.Name != "" {
		if _, ok := s.ext.stmts[m.Name]; ok {
			s.extFail(&pgErr{"42P05", fmt.Sprintf("prepared statement %q already exists", m.Name)})
			return
		}
		if s.ext.statementBytes()+len(m.Query) > maxStatementBytes {
			s.extFail(&pgErr{"54000", fmt.Sprintf("this connection's prepared statements already hold close to %d MB of text, the most it keeps; close some", maxStatementBytes>>20)})
			return
		}
		if len(s.ext.stmts) >= maxStatements {
			s.extFail(&pgErr{"54000", fmt.Sprintf("this connection already has %d prepared statements, the most it keeps; close some", maxStatements)})
			return
		}
	}
	tmpl, perr := splitParams(m.Query)
	if perr != nil {
		s.extFail(perr)
		return
	}
	n := max(tmpl.highest, len(m.ParameterOIDs))
	if n > maxParams {
		s.extFail(&pgErr{"54000", fmt.Sprintf("a statement takes at most %d parameters", maxParams)})
		return
	}
	oids := make([]uint32, n)
	copy(oids, m.ParameterOIDs)
	st := &preparedStatement{name: m.Name, query: m.Query, tmpl: tmpl, paramOIDs: oids, described: -1,
		declaredOIDs: append([]uint32(nil), m.ParameterOIDs...)}
	// Which parser reads the statement decides how an argument is written
	// into it, and the arguments do not exist yet: ask with a stand-in.
	if s.classify(st.probeText()).timeTravel {
		st.rd = readTimeTravel
	}
	if s.ext.stmts == nil {
		s.ext.stmts = map[string]*preparedStatement{}
	}
	s.ext.stmts[m.Name] = st
	s.be.Send(&pgproto3.ParseComplete{})
}

// probeArgument stands in for every placeholder when Parse asks which parser
// reads a statement: a quoted string the time-travel parser takes both as a
// key and as the moment of an AS OF.
const probeArgument = "'1 second ago'"

func (st *preparedStatement) probeText() string {
	var b strings.Builder
	for i, part := range st.tmpl.parts {
		b.WriteString(part)
		if i < len(st.tmpl.refs) {
			b.WriteString(" " + probeArgument + " ")
		}
	}
	return b.String()
}

// handleBind answers Bind.
func (s *session) handleBind(m *pgproto3.Bind) {
	st, ok := s.ext.stmts[m.PreparedStatement]
	if !ok {
		s.extFail(&pgErr{"26000", fmt.Sprintf("prepared statement %q does not exist", m.PreparedStatement)})
		return
	}
	if perr := s.abortedRefusal(st.query); perr != nil {
		s.extFail(perr)
		return
	}
	// Decided once for the Bind: asked again, it would read the copy's list
	// of columns again, and a busy copy would make it wait twice.
	route := s.stmtRoute(st)
	if route.side == RouteSource || route.side == RouteRefused {
		// The source reads the arguments and the formats itself; only the
		// port's own limits are asked here.
		if m.DestinationPortal != "" {
			if _, ok := s.ext.portals[m.DestinationPortal]; ok {
				s.extFail(&pgErr{"42P03", fmt.Sprintf("portal %q already exists", m.DestinationPortal)})
				return
			}
			if len(s.ext.portals) >= maxPortals {
				s.extFail(&pgErr{"54000", fmt.Sprintf("this connection already has %d open portals, the most it keeps; close some", maxPortals)})
				return
			}
		}
		s.bindOnSource(st, m, route)
		s.noteIfFailed(st)
		return
	}
	if len(m.Parameters) != len(st.paramOIDs) {
		s.extFail(&pgErr{"08P01", fmt.Sprintf("bind message supplies %d parameters, but prepared statement %q requires %d",
			len(m.Parameters), st.name, len(st.paramOIDs))})
		return
	}
	nf := len(m.ParameterFormatCodes)
	if nf != 0 && nf != 1 && nf != len(m.Parameters) {
		s.extFail(&pgErr{"08P01", fmt.Sprintf("bind message has %d parameter formats but %d parameters", nf, len(m.Parameters))})
		return
	}
	for _, f := range m.ResultFormatCodes {
		if f != 0 && f != 1 {
			s.extFail(&pgErr{"22023", fmt.Sprintf("unsupported format code: %d", f)})
			return
		}
	}
	if m.DestinationPortal != "" {
		if _, ok := s.ext.portals[m.DestinationPortal]; ok {
			s.extFail(&pgErr{"42P03", fmt.Sprintf("portal %q already exists", m.DestinationPortal)})
			return
		}
		if len(s.ext.portals) >= maxPortals {
			s.extFail(&pgErr{"54000", fmt.Sprintf("this connection already has %d open portals, the most it keeps; close some", maxPortals)})
			return
		}
	}
	args := make([]arg, len(m.Parameters))
	for i, raw := range m.Parameters {
		var format int16
		switch nf {
		case 1:
			format = m.ParameterFormatCodes[0]
		case len(m.Parameters):
			format = m.ParameterFormatCodes[i]
		}
		a, perr := decodeArg(i, st.paramOIDs[i], format, raw)
		if perr != nil {
			s.extFail(perr)
			return
		}
		args[i] = a
	}
	text, perr := st.tmpl.fill(args, st.rd)
	if perr != nil {
		s.extFail(perr)
		return
	}
	if s.classify(text).timeTravel != (st.rd == readTimeTravel) {
		// The arguments were written for one parser and the finished text
		// would be read by the other. Never run text under the parser it
		// was not written for.
		s.extFail(&pgErr{"22023", "an argument changes how this prepared statement is read; write the value in the statement's text"})
		return
	}
	if s.ext.portals == nil {
		s.ext.portals = map[string]*portal{}
	}
	// The unnamed portal a new Bind replaces gives back what it kept.
	s.dropPortal(m.DestinationPortal)
	p := &portal{
		name: m.DestinationPortal, stmt: st, text: text, args: args,
		// The message's buffer is reused for the next one.
		resultFormats: append([]int16(nil), m.ResultFormatCodes...),
		route:         route,
	}
	if p.route.side == RouteCopy && s.canFallBack() {
		p.bind = cloneBind(m)
	}
	s.ext.portals[m.DestinationPortal] = p
	s.be.Send(&pgproto3.BindComplete{})
}

// handleDescribe answers Describe of a statement ('S') or a portal ('P').
func (s *session) handleDescribe(m *pgproto3.Describe) {
	switch m.ObjectType {
	case 'S':
		st, ok := s.ext.stmts[m.Name]
		if !ok {
			s.extFail(&pgErr{"26000", fmt.Sprintf("prepared statement %q does not exist", m.Name)})
			return
		}
		s.busyRefused, s.shapeDescribe = "", false
		var perr *pgErr
		lane := false
		if s.abortedRefusal(st.query) == nil {
			d := s.stmtRoute(st)
			lane = fastLaneFor(st, d)
			switch {
			case d.side == RouteSource || d.side == RouteRefused:
				s.describeOnSource(st)
				s.noteIfFailed(st)
				return
			case busyOnCopy(d):
				// For the copy, which was too busy to list its columns
				// (#3109, route.go): refused, not sent to the source.
				s.busyRefused = d.reason
				perr = busyRefusal(d.reason)
			}
		}
		var cols []string
		var types []colType
		held := false
		if perr == nil {
			// Its describe runs on the copy: in the lane its executions take.
			s.fastLane = lane
			cols, types, held, perr = s.describeStatement(st)
			s.fastLane = false
		}
		if perr == nil && (st.fallback != "" || s.shapeDescribe) && s.canFallBack() {
			// The copy could not describe it (route.go), or a table it reads
			// changed on the source (shape_3251.go): the source does.
			s.shapeDescribe = false
			s.describeOnSource(st)
			s.noteIfFailed(st)
			return
		}
		if perr != nil {
			// What fails here PostgreSQL reports at Parse, where the
			// statement then never exists. It goes, so that a client that
			// prepares it again under the same name (pgx's statement cache
			// does, after an error) is not told it already exists.
			s.closeStatement(m.Name)
			s.extFail(perr)
			if why := s.takeBusyRefused(); why != "" {
				// It will not reach an Execute: its refusal is counted here.
				s.routeNote(st.query, routeDecision{RouteRefused, why}, 0, true)
			}
			return
		}
		s.be.Send(&pgproto3.ParameterDescription{ParameterOIDs: st.paramOIDs})
		st.described, st.describedTypes = -1, nil
		if cols == nil {
			if held {
				st.described = noRows
			}
			s.be.Send(&pgproto3.NoData{})
			return
		}
		st.described, st.describedNames, st.describedTypes = len(cols), cols, types
		s.rowDescription(cols, types, nil)
	case 'P':
		p, ok := s.ext.portals[m.Name]
		if !ok {
			s.extFail(&pgErr{"34000", fmt.Sprintf("portal %q does not exist", m.Name)})
			return
		}
		if p.onSource {
			s.describePortalOnSource(p)
			return
		}
		if !p.ran {
			// A statement that returns no rows says so without running: a
			// BEGIN described must not open its block before it executes.
			if c := s.classify(p.text); s.emptyQuery(p.text) || c.kind == kindProbe {
				s.be.Send(&pgproto3.NoData{})
				return
			}
		}
		if !p.noted && !p.ran {
			// Run here, for its columns: its note is this one.
			p.noted = true
			started := time.Now()
			defer func() { s.routeNote(p.stmt.query, p.route, time.Since(started), s.ext.skip) }()
		}
		if perr := s.runPortal(p); perr != nil {
			if s.fallBackPortal(p) {
				if p.onSource {
					s.describePortalOnSource(p)
				}
				return
			}
			s.extFail(perr)
			return
		}
		if p.cols == nil {
			s.commitShapeNote()
			s.be.Send(&pgproto3.NoData{})
			return
		}
		if perr := checkResultFormats(p); perr != nil {
			s.dropShapeNote()
			s.extFail(perr)
			return
		}
		s.commitShapeNote()
		s.rowDescription(p.cols, p.types, p.resultFormats)
	default:
		s.extFail(&pgErr{"08P01", fmt.Sprintf("invalid DESCRIBE message subtype %d", m.ObjectType)})
	}
}

// describeStatement says, before any argument exists, what a statement
// returns: its columns, or nil for none. It reads no row, and it meets every
// gate the statement would. held is false when the answer is not one the
// statement's executions are held to (a statement the copy could not
// describe, see describeFree).
func (s *session) describeStatement(st *preparedStatement) (cols []string, types []colType, held bool, perr *pgErr) {
	if perr := s.abortedRefusal(st.query); perr != nil {
		return nil, nil, false, perr
	}
	if s.emptyQuery(st.query) {
		return nil, nil, true, nil
	}
	c := s.classify(st.probeText())
	switch c.kind {
	case kindRefused:
		return nil, nil, false, c.perr
	case kindProbe:
		// A session statement returns no rows; one that is refused is
		// refused when it executes, with its own arguments.
		return nil, nil, true, nil
	case kindLocal:
		// SHOW and the connect-time functions: their columns are known
		// without running them.
		cols, types, perr := s.localColumns(c.cmd)
		return cols, types, perr == nil, perr
	case kindCatalog:
		cols, types := catalogColumns(c.cat)
		return cols, types, true, nil
	case kindTimeTravel:
		// The gates first: the table's columns are something said about it.
		if perr := s.timeTravelGates(c.q, false); perr != nil {
			return nil, nil, false, perr
		}
		ctx, cancel := s.h.QueryContext()
		q, err := s.h.MatchColumns(ctx, c.q)
		cancel()
		if err != nil {
			return nil, nil, false, pgColumnsError(err)
		}
		cols := s.h.ColumnsFor(nil, q)
		if len(cols) == 0 {
			// No schema snapshot names the table's columns: there is
			// nothing true to describe, and an answer of no columns would
			// hold every execution to it.
			return nil, nil, false, &pgErr{"55000", fmt.Sprintf(
				"the columns of %s.%s cannot be described: no schema snapshot of the table is recorded; run the statement with the simple query protocol",
				c.q.Schema, c.q.Table)}
		}
		// Text, as the simple protocol announces them.
		return cols, nil, true, nil
	}
	return s.describeFree(st)
}

// describeFree finds the columns of a statement for the copy with NULL for
// every argument, through the executor the connection is bound to, so the
// copy's own rules (its views, what a server hides) hold for it as they do
// for the statement. It asks with the statement inside a subquery that
// returns no row, which costs the copy nothing, and never runs the statement
// itself: a Describe reads no row.
//
// A statement that cannot stand in a subquery (a write, a syntax error, SHOW)
// is described as returning no rows (NoData), and nothing is held against
// its Execute: that runs the statement as a simple query runs it, and
// answers the error a simple query gets, with its code, where the subquery's
// error would name another statement than the client's. described returns
// false then.
func (s *session) describeFree(st *preparedStatement) (cols []string, types []colType, described bool, perr *pgErr) {
	// A table whose columns on the source are not its snapshot's
	// (shape_3251.go): the copy would describe the old ones. The source
	// describes it (shapeDescribe), this Describe only: the reason is the
	// moment's, and each execution is checked again, so once the table's
	// next snapshot records its columns the copy answers it again, with the
	// columns the source described. Where nothing goes to the source, the
	// Describe is refused. Where the columns could not be compared, the copy
	// describes it, and its executions say so (runFree).
	ctx, done := s.statementContext()
	shape, perr := s.copyShapeDiffers(ctx, RewriteForCopy(st.query))
	done()
	if perr != nil {
		return nil, nil, false, perr
	}
	if shape.why != "" {
		if s.canFallBack() {
			s.logger.Debug("pgshim: a statement reads a table changed on the source since its snapshot; the source describes it", "why", shape.why)
			s.shapeDescribe = true
			return nil, nil, false, nil
		}
		s.busyRefused = ReasonCopyShapeDiffers
		return nil, nil, false, shapeCopyOnlyError(shape.why, s.copyOnly)
	}
	got, perr, err := s.describeWith(st, "")
	if perr != nil {
		return nil, nil, false, perr
	}
	// A statement routed to the copy that the copy cannot answer the way
	// PostgreSQL does goes to the source (route.go), described there. Only
	// a query: a command of the copy's own (SHOW TABLES) cannot stand in
	// the subquery, and runs on the copy as before.
	selectLike := s.canFallBack() && isSelectLike(st.query)
	if err == nil {
		if selectLike && writtenOtherwise(got) != "" {
			st.fallback = ReasonCopyColumnsDiffer
			return nil, nil, false, nil
		}
		types = columnTypes(sandboxTypes(got))
		if perr := s.untypedArgumentsAsText(st, types); perr != nil {
			return nil, nil, false, perr
		}
		s.sourceTextTypes(st.query, types)
		return columnNames(got), types, true, nil
	}
	perr = freeError(err, s.logger)
	why := s.copyFallback(err, perr)
	if selectLike && isBusyReason(why) {
		// The copy is busy (#3109, route.go): the Describe is refused with
		// the reason, and nothing is kept against the statement, so its
		// next Describe tries the copy again.
		s.busyRefused = why
		return nil, nil, false, busyRefusal(why)
	}
	if selectLike && why != "" && !transientFallback(why) {
		// The statement's own: it stays with the source. One the moment
		// refused (a lagging copy) fails its Describe, as before.
		s.logger.Debug("pgshim: the copy cannot describe a statement; the source does", "reason", why, "code", perr.code, "err", perr.msg)
		st.fallback = why
		return nil, nil, false, nil
	}
	if strings.HasPrefix(perr.code, "42") || perr.code == "0A000" {
		// The statement's own shape or text: it cannot stand in the
		// subquery, and its Execute answers the error a simple query gets.
		return nil, nil, false, nil
	}
	// Anything else (the copy busy, behind, timed out, a worker that
	// failed) is the moment's, not the statement's: the Describe fails with
	// it, so the client does not keep "no rows" for a statement that has
	// them, and tries again.
	s.logger.Warn("pgshim: a statement could not be described", "code", perr.code, "err", err)
	return nil, nil, false, perr
}

// describeWith asks the copy for the columns of st with NULL for every
// argument, in a subquery that returns no row. untyped is the type a NULL
// stands as for an argument whose type the client did not declare: "" for
// none (the engine's own, an INTEGER in the answer). perr is a statement
// whose arguments cannot be written in, err what the copy answered.
func (s *session) describeWith(st *preparedStatement, untyped string) (cols []sqlsandbox.Column, perr *pgErr, err error) {
	nulls := make([]arg, len(st.paramOIDs))
	for i, oid := range st.paramOIDs {
		cast := typedCast[oid]
		if cast == "" {
			cast = untyped
		}
		nulls[i] = arg{null: true, cast: cast}
	}
	text, perr := st.tmpl.fill(nulls, readCopy)
	if perr != nil {
		return nil, perr, nil
	}
	body := strings.TrimRight(text, " \t\r\n;")
	// The statement itself, not the subquery it is described in: one that
	// uses a char(n) column where the copy counts its padding is not the
	// copy's (#3068), and is not handed to it to be described either.
	if veto := s.paddedVeto(RewriteForCopy(body)); veto != "" {
		if why := s.catalogBusy; why != "" && s.canFallBack() {
			// Unread because the copy was busy (#3109): the moment's, which
			// must not keep the statement on the source (describeFree).
			return nil, nil, busyError(why)
		}
		return nil, nil, s.paddedError(veto)
	}
	// Held to the statement as the screen read it, as its portals are
	// (copyText): a typed NULL inside a round() makes it one the port leaves
	// as written, whose type is the engine's and not PostgreSQL's. The source
	// describes such a statement, and answers it.
	s.screened = st.query
	// On lines of their own (describeHead, describeTail): a statement that
	// ends in a -- comment must not comment out the closing parenthesis.
	cols, err = s.columnsOf(describeHead + body + describeTail)
	s.screened = ""
	return cols, nil, err
}

// untypedArgumentsAsText announces as text each column whose type comes from
// an argument the client gave no type. Such an argument is described as a
// bare NULL, which the engine answers as an INTEGER, and runs as the string
// literal the client sent, which it answers as text: SELECT $1 would be
// announced as an integer and answer "hello". PostgreSQL reads an argument
// of unknown type there as text, and so does this port: the statement is
// described a second time with each such argument a NULL of text, and a
// column whose type changes with it is text. Only asked when it can matter:
// an argument without a type, and a column the first answer typed INTEGER or
// a list of INTEGER (SELECT [$1]). When the second description is refused
// for the statement's own shape or text (the text NULL meets a comparison
// with a number) the first answer stands, and an execution whose cells do
// not read as it is refused then (conformToDescribed). Any other failure is
// the moment's, as in describeFree: the Describe fails with it, rather than
// keep an INTEGER that an execution with text would be refused against for
// a reason that is not its own.
func (s *session) untypedArgumentsAsText(st *preparedStatement, types []colType) *pgErr {
	untyped := false
	for _, oid := range st.paramOIDs {
		if typedCast[oid] == "" {
			untyped = true
		}
	}
	integer := false
	for _, t := range types {
		if t.oid == oidInt4 || t.oid == arrayOIDs[oidInt4] {
			integer = true
		}
	}
	if !untyped || !integer {
		return nil
	}
	again, perr, err := s.describeWith(st, "VARCHAR")
	if perr != nil {
		return nil
	}
	if err != nil {
		perr = freeError(err, s.logger)
		if strings.HasPrefix(perr.code, "42") || perr.code == "0A000" {
			return nil
		}
		if why := s.copyFallback(err, perr); isBusyReason(why) && isSelectLike(st.query) {
			// As describeFree: the copy is busy (#3109).
			s.busyRefused = why
			return busyRefusal(why)
		}
		s.logger.Warn("pgshim: a statement could not be described a second time", "code", perr.code, "err", err)
		return perr
	}
	if len(again) != len(types) {
		return nil
	}
	for i, c := range again {
		if columnType(c.Type) != types[i] {
			types[i] = textColumn
		}
	}
	return nil
}

// columnsOf runs text on the copy, counted and recorded as every statement
// the port runs is (runFree), and returns its columns.
//
// It runs as a statement does: in the session's schema and time zone, and
// stopped by a cancel request or statement_timeout, which it then answers
// with (a *pgErr in the error).
func (s *session) columnsOf(text string) ([]sqlsandbox.Column, error) {
	started := time.Now()
	ctx, done := s.statementContext()
	defer done()
	var res sqlsandbox.Result
	runText, err := s.copyText(text)
	if err == nil {
		// Without the join check (RunOptions.JoinNDV unset): a Describe runs
		// the statement with NULL for every argument under LIMIT 0, whose
		// plan is not the one its executions get, and must neither fail nor
		// keep the statement on the source for it. Each Execute is checked
		// with its own values (runFree).
		res, err = s.bound.Run(ctx, s.asPostgresTypes(runText), s.runOptions())
	}
	if s.bound.Answered != nil && ctx.Err() == nil {
		s.bound.Answered(time.Since(started), err != nil)
	}
	if res.Spool != nil {
		_ = res.Spool.Close()
	}
	if perr := stoppedError(ctx); perr != nil && err != nil {
		return nil, &stoppedErr{perr}
	}
	if err != nil {
		return nil, err
	}
	s.recordFree(text, res)
	return res.Columns, nil
}

func sandboxTypes(cols []sqlsandbox.Column) []string {
	types := make([]string, len(cols))
	for i, c := range cols {
		types[i] = c.Type
	}
	return types
}

func columnNames(cols []sqlsandbox.Column) []string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names
}

// runPortal runs a portal's statement once, the way a simple query runs it,
// and keeps its answer for the Executes that hand it over.
func (s *session) runPortal(p *portal) (perr *pgErr) {
	if p.ran {
		return nil
	}
	p.ran = true
	if s.emptyQuery(p.text) {
		p.empty = true
		return nil
	}
	if busyOnCopy(p.route) {
		// For the copy, which was too busy to list its columns when the
		// portal was bound (#3109, route.go): refused, not sent to the
		// source. The statement keeps nothing of it: its next Bind is
		// decided again.
		p.route = routeDecision{RouteRefused, p.route.reason}
		return busyRefusal(p.route.reason)
	}
	s.copyOnly = p.route.reason == ReasonDeletedRows
	s.fallback, s.busyRefused = "", ""
	// The statement as the screen read it, for copyText: the portal's text
	// must be written for the copy the same way (rewrittenNames).
	s.screened = p.stmt.query
	s.argsBound = len(p.stmt.paramOIDs) > 0
	s.argsPadded = paddedArgument(p.stmt.paramOIDs)
	s.fastLane = fastLaneFor(p.stmt, p.route)
	s.portalHeavy, s.copyReason = s.expensive(p.route), p.route.reason
	// An expensive statement is the copy's even where it may answer
	// otherwise (heavy.go), a loose literal included; so is its argument.
	if p.route.side == RouteCopy && len(p.args) > 0 && !s.portalHeavy {
		s.argsLoose = s.looseArgumentsOf(p.stmt.query, p.args)
	}
	defer func() {
		// Refused after the copy ran it: its notice of tables not compared
		// with the source's (shape_3251.go) goes with it. Kept, it is sent
		// by the message that hands the answer over, once the answer passed
		// every check (handleExecute, handleDescribe).
		if perr != nil {
			s.dropShapeNote()
		}
	}()
	s.copyFailure = nil
	cols, types, rows, tag, perr := s.run(p.text)
	p.copyFailure = s.takeCopyFailure()
	s.screened = ""
	s.argsBound, s.argsPadded, s.argsLoose = false, false, ""
	s.fastLane, s.portalHeavy, s.copyReason = false, false, ""
	if why := s.takeBusyRefused(); why != "" && perr != nil && p.route.side == RouteCopy {
		// The copy was busy (#3109, route.go): refused, and counted so.
		p.route = routeDecision{RouteRefused, why}
	}
	// What the statement counted in the port's budget is the portal's from
	// here: the connection's next statement must not give it back while the
	// portal still keeps these rows (an Execute with a row limit).
	held := s.heldResult
	s.heldResult = 0
	giveBack := func() {
		if held != 0 && s.budget != nil {
			s.budget.held.Add(-held)
		}
	}
	if perr != nil {
		giveBack()
		return perr
	}
	if p.stmt.rd == readTimeTravel && cols != nil && p.stmt.described >= 0 {
		cols, rows = s.intoDescribed(p.stmt.describedNames, cols, rows)
	}
	if d := p.stmt.described; cols != nil && d != -1 {
		if d == noRows || len(cols) != d {
			// The client decodes the rows by what Describe told it; rows of
			// another shape would be read into the wrong columns. The words
			// are PostgreSQL's, which drivers recognize and prepare again on.
			giveBack()
			return &pgErr{"0A000", "cached plan must not change result type"}
		}
	}
	if cols != nil && p.stmt.describedTypes != nil {
		if types, perr = conformToDescribed(p.stmt.describedTypes, types, rows); perr != nil {
			giveBack()
			return perr
		}
	}
	// In the formats the Bind asked for before anything is counted below: a
	// cell's binary form can take more bytes than its text (a numeric 1 is
	// one byte of text and ten of binary), and what the portal keeps is what
	// it will send.
	if perr := s.encodeResult(cols, types, p.resultFormats, rows); perr != nil {
		giveBack()
		return perr
	}
	// The statement was counted in the port's budget by its text; what the
	// binary form adds is counted now, so the budget holds what is really
	// kept. By the budget's own rule: the port holds at most its budget plus
	// one result, and the binary form is part of this one, so it is refused
	// only when the OTHER results already hold the budget (what this one
	// counted is taken out of the comparison), as holdResult refuses one.
	if b := s.budget; b != nil && held != 0 {
		if grown := resultBytes(rows) - held; grown > 0 {
			for {
				cur := b.held.Load()
				if cur-held >= b.max {
					giveBack()
					return b.refuse(s.logger)
				}
				if b.held.CompareAndSwap(cur, cur+grown) {
					break
				}
			}
			b.charged.Add(grown)
			held += grown
		}
	}
	bytes := 0
	for _, r := range rows {
		for _, c := range r {
			bytes += len(c) + 24
		}
	}
	if s.ext.portalBytes(p)+bytes > maxPortalBytes {
		giveBack()
		return &pgErr{"54000", fmt.Sprintf("this connection's open portals would hold more than %d MB of answers, the most it keeps; fetch or close the open ones", maxPortalBytes>>20)}
	}
	p.cols, p.types, p.rows, p.tag, p.bytes, p.held = cols, types, rows, tag, bytes, held
	return nil
}

// conformToDescribed holds an execution's columns to the types its
// statement's Describe announced, which is how the client decodes them (pgx
// decodes by the statement's description and never asks for the portal's).
// The copy can answer an execution with another type than its description:
// an argument the description stood in for with a NULL can change an
// expression's type (SELECT $1 + 1 with $1 a bigint). A cell of another type
// is kept when its text reads as the announced type, the way PostgreSQL
// reads a value as the type of its column; when one does not, the execution
// is refused with PostgreSQL's words, and no cell is sent that the client
// would read as another value.
func conformToDescribed(described, types []colType, rows [][][]byte) ([]colType, *pgErr) {
	out := make([]colType, len(described))
	for i, want := range described {
		out[i] = want
		if typeAt(types, i) == want || want.oid == oidText {
			continue
		}
		for _, r := range rows {
			if i >= len(r) || r[i] == nil {
				continue
			}
			if _, err := binaryCell(want, r[i]); err != nil {
				return nil, &pgErr{"0A000", "cached plan must not change result type"}
			}
		}
	}
	return out, nil
}

// encodeResult puts rows in the result formats a Bind asked for: a column
// asked for in binary gets each cell's binary form (binaryCell). A cell that
// has none is refused, before any row is sent, rather than sent in a format
// the client did not ask for: a client decodes by the format it asked, not
// by the one it is told. Formats that do not fit the columns are left for
// checkResultFormats to refuse.
func (s *session) encodeResult(cols []string, types []colType, formats []int16, rows [][][]byte) *pgErr {
	n := len(cols)
	if cols == nil || (len(formats) > 1 && len(formats) != n) {
		return nil
	}
	binaryAt := make([]bool, n)
	some := false
	for i := range n {
		if formatAt(formats, n, i) == pgproto3.BinaryFormat && typeAt(types, i).oid != oidText {
			binaryAt[i], some = true, true
		}
	}
	if !some {
		return nil
	}
	for _, r := range rows {
		for i, c := range r {
			if i >= n || !binaryAt[i] || c == nil {
				continue
			}
			b, err := binaryCell(typeAt(types, i), c)
			if err != nil {
				// A cell that does not read as its own column's type: the
				// copy's text and the type announced for it disagree. Logged
				// without the value, which is the client's data.
				s.logger.Warn("pgshim: a cell has no binary form for its column's type", "column", cols[i], "oid", typeAt(types, i).oid)
				return &pgErr{"0A000", fmt.Sprintf(
					"column %q cannot be sent in binary format: %v; ask for it in text format", cols[i], err)}
			}
			r[i] = b
		}
	}
	return nil
}

// intoDescribed puts a time-travel row into the columns its statement's
// Describe named, by name, which is how the client reads it. A row as it was
// can carry other columns than the table has now (renamed, dropped, added
// since): one the Describe named and the row lacks is NULL, as on the simple
// protocol, and one the row has that the Describe did not name cannot be
// sent, which a notice says.
func (s *session) intoDescribed(names, cols []string, rows [][][]byte) ([]string, [][][]byte) {
	at := make(map[string]int, len(cols))
	for i, c := range cols {
		at[c] = i
	}
	var left []string
	for _, c := range cols {
		if !slices.Contains(names, c) {
			left = append(left, c)
		}
	}
	if len(left) > 0 {
		s.notice(fmt.Sprintf("the row as it was has column(s) %s, which the table no longer has and this prepared statement was described without; run it with the simple query protocol to see them",
			strings.Join(left, ", ")))
	}
	out := make([][][]byte, len(rows))
	for r, row := range rows {
		cells := make([][]byte, len(names))
		for i, n := range names {
			if j, ok := at[n]; ok {
				cells[i] = row[j]
			}
		}
		out[r] = cells
	}
	return names, out
}

// checkResultFormats refuses a Bind whose result formats cannot apply to the
// statement's columns: none, one for all, or one per column.
func checkResultFormats(p *portal) *pgErr {
	if n := len(p.resultFormats); n > 1 && n != len(p.cols) {
		return &pgErr{"08P01", fmt.Sprintf("bind message has %d result formats but query has %d columns", n, len(p.cols))}
	}
	return nil
}

// handleExecute answers Execute: the portal's rows, at most maxRows of them
// when maxRows is not 0, then PortalSuspended if some are left, or the
// CommandComplete that ends it.
func (s *session) handleExecute(m *pgproto3.Execute) {
	p, ok := s.ext.portals[m.Portal]
	if !ok {
		if s.txStatus() == 'E' {
			// The failed block's portals were let go at its Sync; to the
			// client they are refused as on PostgreSQL, for the block.
			s.extFail(s.abortedRefusal(""))
			return
		}
		s.extFail(&pgErr{"34000", fmt.Sprintf("portal %q does not exist", m.Portal)})
		return
	}
	// Asked here too, not only when the statement runs: a portal that ran
	// before its block failed hands over nothing more.
	if perr := s.abortedRefusal(p.stmt.query); perr != nil {
		s.extFail(perr)
		return
	}
	if !p.noted {
		// One note per portal, at its first Execute: one with a row limit
		// is executed more than once.
		p.noted = true
		started := time.Now()
		defer func() { s.routeNote(p.stmt.query, p.route, time.Since(started), s.ext.skip) }()
	}
	if p.onSource {
		s.executeOnSource(p, m.MaxRows)
		return
	}
	if perr := s.runPortal(p); perr != nil {
		if s.fallBackPortal(p) {
			if p.onSource {
				s.executeOnSource(p, m.MaxRows)
			}
			return
		}
		s.extFail(perr)
		return
	}
	switch {
	case p.empty:
		s.be.Send(&pgproto3.EmptyQueryResponse{})
		return
	case p.cols == nil:
		s.commitShapeNote()
		s.commandComplete(p.tag)
		return
	}
	if perr := checkResultFormats(p); perr != nil {
		s.dropShapeNote()
		s.extFail(perr)
		return
	}
	// The copy's answer is the client's from here on (shape_3251.go).
	s.commitShapeNote()
	left := len(p.rows) - p.sent
	n := left
	if m.MaxRows > 0 && uint64(m.MaxRows) < uint64(left) {
		n = int(m.MaxRows)
	}
	sentBytes := 0
	for _, r := range p.rows[p.sent : p.sent+n] {
		s.dataRow(r)
		for _, c := range r {
			sentBytes += len(c)
		}
	}
	p.sent += n
	if sentBytes > flushAfterBytes {
		// A write failure here is seen by the next read, which ends the
		// connection.
		defer func() { _ = s.be.Flush() }()
	}
	if m.MaxRows > 0 && uint64(n) == uint64(m.MaxRows) {
		// PostgreSQL stops at the limit without looking past it: a portal
		// whose last row the limit reached exactly is suspended too, and
		// the next Execute ends it with no row.
		s.be.Send(&pgproto3.PortalSuspended{})
		return
	}
	// Every row is sent: what they counted in the budget is given back once
	// they are written (at the flush that follows), as on the simple path.
	defer s.releasePortal(p)
	// The count is this Execute's rows, as PostgreSQL counts them. It is
	// the tag's last word: SELECT 5, INSERT 0 5. A tag with no count (SHOW)
	// is sent as it is, as PostgreSQL sends it.
	tag := p.tag
	if i := strings.LastIndexByte(tag, ' '); i >= 0 {
		tag = tag[:i+1] + strconv.Itoa(n)
	}
	s.commandComplete(tag)
}

// handleClose answers Close of a statement ('S') or a portal ('P'). Closing
// one that does not exist is not an error. Closing a statement closes the
// portals made from it.
func (s *session) handleClose(m *pgproto3.Close) {
	s.leaveBarredSource()
	switch m.ObjectType {
	case 'S':
		if st, ok := s.ext.stmts[m.Name]; ok {
			// On the source a statement's portals close with it.
			for pname, p := range s.ext.portals {
				if p.stmt == st && p.onSource && s.up != nil {
					delete(s.up.portals, pname)
				}
			}
			s.closeOnSource('S', m.Name, st)
		}
		s.closeStatement(m.Name)
	case 'P':
		if p, ok := s.ext.portals[m.Name]; ok && p.onSource {
			s.closeOnSource('P', m.Name, nil)
		}
		s.dropPortal(m.Name)
	default:
		s.extFail(&pgErr{"08P01", fmt.Sprintf("invalid CLOSE message subtype %d", m.ObjectType)})
		return
	}
	s.be.Send(&pgproto3.CloseComplete{})
}

// closeStatement ends a statement and the portals made from it.
func (s *session) closeStatement(name string) {
	st, ok := s.ext.stmts[name]
	if !ok {
		return
	}
	delete(s.ext.stmts, name)
	for pname, p := range s.ext.portals {
		if p.stmt == st {
			s.dropPortal(pname)
		}
	}
}

// handleSync answers Sync: the end of the client's batch. Outside a
// transaction block it ends the implicit transaction, and with it every
// portal; then ReadyForQuery says the status.
func (s *session) handleSync() error {
	s.leaveBarredSource()
	// The source's part of the batch ends first: its status is the block's.
	s.syncOnSource()
	s.ext.skip = false
	// Outside a block the Sync ends the implicit transaction, and every
	// portal with it. In a failed block no portal can run again (25P02):
	// what they keep is given back now, not at the ROLLBACK.
	if s.txStatus() != 'T' {
		s.dropPortals()
	}
	return s.readyFlush()
}
