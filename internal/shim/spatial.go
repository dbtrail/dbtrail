package shim

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The port's side of the spatial calls the copy answers as MySQL 8 does
// (#3711; which ones, readrouter's spatialcopy.go, and over which values,
// sqlsandbox's spatialmacros.go).

// spatialCopyText is stmt as the copy would be sent it under opts, whether it
// calls the spatial macros, and why it must stay on the source. A statement
// that calls a spatial function and is not written with the macros is one: the
// veto list holds it before this, and here nothing rests on the two reading it
// alike. why is what refused it.
func spatialCopyText(stmt string, opts readrouter.CopyOptions) (text string, spatial bool, why string) {
	text, refused := readrouter.ForCopyOpts(stmt, opts)
	if refused == "" && readrouter.CallsSpatialMacro(text) {
		return text, true, ""
	}
	if readrouter.CallsSpatial(stmt) {
		if refused == "" {
			refused = readrouter.VetoSpatialForm
		}
		return "", false, refused
	}
	return text, false, ""
}

// spatialSource says whether the source is a MySQL whose spatial functions
// the copy's macros answer as (readrouter.Forwarder.SpatialSource), by how it
// greeted: a router that cannot tell is taken for another source.
func (h *Handler) spatialSource() (mysql8, known bool) {
	r, ok := h.router.(interface{ SpatialSource() (mysql8, known bool) })
	if !ok {
		return false, true
	}
	return r.SpatialSource()
}

// spatialVersionSQL asks the server that runs the statements for its version.
// Two columns: a proxy may answer SELECT @@version alone by itself, with the
// version it greets with.
const spatialVersionSQL = "SELECT @@version, @@version_comment"

// spatialSourceUnread is the warning for a source that does not answer it.
const spatialSourceUnread = "Engine Routing: the source did not say its version, so mysql answered an expensive spatial statement the copy could have answered; the next one asks again"

// spatialAsked is what the source said to one of the port's own questions, kept
// for the connection to the source it was asked on (router). Used by the
// goroutine that runs the connection's statements alone, as heavy is.
type spatialAsked struct {
	router Router
	why    string
}

// spatialSourceAsked says why the server behind h.router is not a MySQL 8 or
// later, or "" when it is. The greeting is not enough: a proxy greets with a
// version of its own, whatever is behind it. Asked once per connection to the
// source; an answer that does not come is not kept, and is warned of, since
// the copy then answers no spatial statement.
func (h *Handler) spatialSourceAsked(ctx context.Context) string {
	if h.spatialAsked.router != nil && h.spatialAsked.router == h.router {
		return h.spatialAsked.why
	}
	var buf readrouter.BufferSink
	if _, err := h.router.Forward(ctx, spatialVersionSQL, &buf); err != nil {
		h.routeWarn("spatial-source", spatialSourceUnread, err)
		return "its version could not be read (" + shortErr(err) + ")"
	}
	if len(buf.Rows) != 1 || len(buf.Rows[0]) != 2 {
		why := fmt.Sprintf("it answered %d rows of %d columns for its version, where one row of two was asked for", len(buf.Rows), len(buf.Fields))
		h.routeWarn("spatial-source", spatialSourceUnread, errors.New(why))
		return why
	}
	version, _ := cellText(buf.Rows[0][0])
	comment, _ := cellText(buf.Rows[0][1])
	why := ""
	if !readrouter.SpatialVersion(version) || strings.Contains(strings.ToLower(comment), "mariadb") {
		why = fmt.Sprintf("it says it is %q, %q", version, comment)
	}
	h.spatialAsked = spatialAsked{router: h.router, why: why}
	return why
}

// spatialMathUnread is the warning for a source that does not answer the
// distances it is asked for.
const spatialMathUnread = "Engine Routing: the source did not answer the distances its math library is compared by, so mysql answered an expensive statement with ST_Distance_Sphere the copy could have answered; the next one asks again"

// spatialMathOther is the warning for a source whose math library rounds
// otherwise, and spatialMathCopy the one for a copy that runs on such a
// machine: either keeps every ST_Distance_Sphere of the connection on MySQL.
const (
	spatialMathOther = "Engine Routing: the source's math library rounds ST_Distance_Sphere otherwise than the copy's in the last digit, so mysql answers every statement with it on this connection"
	spatialMathCopy  = "Engine Routing: the math library of the machine the copy runs on rounds ST_Distance_Sphere otherwise than MySQL's in the last digit, so mysql answers every statement with it on this connection"
)

// The same three for ST_Distance in SRID 4326. Over SRID 0 the copy goes on
// answering it.
const (
	ellipsoidMathUnread = "Engine Routing: the source did not answer the distances its ST_Distance in SRID 4326 is compared by, so mysql answers a statement that calls it over that SRID; the next one asks again, up to three in a row. Until then, one over a column is tried on the copy first, which answers it when the column is in SRID 0"
	ellipsoidMathSilent = "Engine Routing: the source did not answer the distances its ST_Distance in SRID 4326 is compared by three times in a row, so it is not asked again and mysql answers every statement that calls it over that SRID on this connection" + ellipsoidMathTried
	ellipsoidMathOther  = "Engine Routing: the source computes ST_Distance in SRID 4326 otherwise than the copy in the last digits (MySQL 8.0 on x86-64 does, for example), so mysql answers every statement that calls it over that SRID on this connection" + ellipsoidMathTried
	ellipsoidMathCopy   = "Engine Routing: the machine the copy runs on does not give MySQL's distances for ST_Distance in SRID 4326, so mysql answers every statement that calls it over that SRID on this connection" + ellipsoidMathTried
	// A column's SRID is in its values and not in the statement.
	ellipsoidMathTried = ". One over a column is tried on the copy first, which answers it when the column is in SRID 0; when it is not, statements of the same shape go straight to mysql from then on"
)

// ellipsoidAsks is how many times in a row a source is asked for those
// distances and does not answer, before it is not asked again: until then each
// statement asks, and one over a column in SRID 4326 runs on the copy first.
const ellipsoidAsks = 3

// ellipsoidSilent counts them, for one connection to the source.
type ellipsoidSilent struct {
	router Router
	times  int
}

// spatialMathDiffers says why the copy does not answer ST_Distance_Sphere for
// the server behind h.router, or "" when that server's math library rounds as
// the copy's does (sqlsandbox's spheremath.go, #3713). Asked once per
// connection to the source, as its version is; an answer that does not come is
// not kept, and is warned of. What the copy said of its own machine is asked
// of nobody again: the machine is the same whatever the source.
func (h *Handler) spatialMathDiffers(ctx context.Context) string {
	if h.spatialCopyMath {
		return "the copy's machine rounds otherwise, as it said earlier on this connection"
	}
	why, _ := h.mathDiffers(ctx, &h.spatialMath, mathQuestion{key: "spatial-math", unread: spatialMathUnread, other: spatialMathOther,
		sql: sqlsandbox.SphereProbeSQL, answers: sqlsandbox.SphereProbeAnswers, differ: sqlsandbox.SphereProbeDiffer})
	return why
}

// ellipsoidMathDiffers is spatialMathDiffers for ST_Distance in SRID 4326
// (sqlsandbox's ellipsoidmath.go, #3713), with distances of its own: the ones
// of ST_Distance_Sphere are the same on every source that differs in this.
// answered is false when the source is to be asked again: a source that does
// not answer ellipsoidAsks times in a row is taken for another.
func (h *Handler) ellipsoidMathDiffers(ctx context.Context) (why string, answered bool) {
	if h.ellipsoidCopyMath {
		return "the copy's machine rounds otherwise, as it said earlier on this connection", true
	}
	why, answered = h.mathDiffers(ctx, &h.ellipsoidMath, mathQuestion{key: "spatial-ellipsoid", unread: ellipsoidMathUnread, other: ellipsoidMathOther,
		sql: sqlsandbox.EllipsoidProbeSQL, answers: sqlsandbox.EllipsoidProbeAnswers, differ: sqlsandbox.EllipsoidProbeDiffer})
	if answered || ctx.Err() != nil {
		return why, answered
	}
	if h.ellipsoidSilent.router != h.router {
		h.ellipsoidSilent = ellipsoidSilent{router: h.router}
	}
	if h.ellipsoidSilent.times++; h.ellipsoidSilent.times < ellipsoidAsks {
		return why, false
	}
	h.routeWarn("spatial-ellipsoid-silent", ellipsoidMathSilent, nil, "why", why)
	h.ellipsoidMath = spatialAsked{router: h.router, why: why}
	return why, true
}

// mathQuestion is the distances a source's math is compared by, and what is
// warned of when it does not answer them and when it answers others.
type mathQuestion struct {
	key, unread, other string
	sql                func() string
	answers            func() []float64
	differ             func(row []string) (int, error)
}

// mathDiffers asks q of the source and keeps what it said in asked.
func (h *Handler) mathDiffers(ctx context.Context, asked *spatialAsked, q mathQuestion) (why string, answered bool) {
	if asked.router != nil && asked.router == h.router {
		return asked.why, true
	}
	var buf readrouter.BufferSink
	_, err := h.router.Forward(ctx, q.sql(), &buf)
	if err == nil && len(buf.Rows) != 1 {
		err = fmt.Errorf("it answered %d rows, where one was asked for", len(buf.Rows))
	}
	differ := 0
	if err == nil {
		row := make([]string, len(buf.Rows[0]))
		for i, c := range buf.Rows[0] {
			row[i], _ = cellText(c) // a NULL is "", which is no distance
		}
		differ, err = q.differ(row)
	}
	if err != nil {
		// A client that left, or its time over, says nothing of the source.
		if ctx.Err() == nil {
			h.routeWarn(q.key, q.unread, err)
		}
		return "it did not answer the distances it was asked for (" + shortErr(err) + ")", false
	}
	if differ > 0 {
		why = fmt.Sprintf("%d of the distances it was asked for have another last digit", differ)
		h.routeWarn(q.key+"-source", q.other, nil, "distances_that_differ", differ, "distances_asked", len(q.answers()))
	}
	*asked = spatialAsked{router: h.router, why: why}
	return why, true
}

// spatialUnready is why the copy cannot use DuckDB's spatial extension, "" when
// it can: a predicate needs it (readrouter.NeedsSpatialExtension).
func (h *Handler) spatialUnready() string {
	r, ok := h.freeSQL.(interface{ SpatialUnready() string })
	if !ok {
		return "this server does not look for it"
	}
	return r.SpatialUnready()
}

// rememberSpatial records that the copy refused a value of a statement of this
// fingerprint, so the next one on the connection does not run twice, on the
// copy and then on MySQL. The value may be in the table, where every statement
// of the shape meets it, or in the statement's own text, and the fingerprint
// has no literals: one polygon the copy refuses leaves the statements that
// differ from it only in their polygon on MySQL too, until the client connects
// again. That is where all of them went before the copy answered any.
func (h *Handler) rememberSpatial(fp string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.spatialRefused.add(fp)
}

func (h *Handler) spatialRemembered(fp string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.spatialRefused.seen[fp]
}
