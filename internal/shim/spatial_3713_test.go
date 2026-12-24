package shim

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// mathRouter answers the distances the port compares the source's math
// library by.
type mathRouter struct {
	*spatialRouter
	// answer: "" as the copy, "digit" one of them otherwise, "rows" two rows,
	// "none" no row, "null" a NULL among them, "-" an error.
	answer string
	probed int
	// The same of the distances of ST_Distance in SRID 4326.
	answer4326 string
	probed4326 int
}

func (r *mathRouter) Forward(ctx context.Context, stmt string, sink readrouter.RowSink) (*mysql.Result, error) {
	var row []any
	var answer string
	switch stmt {
	case sqlsandbox.SphereProbeSQL():
		r.probed++
		row, answer = answersRow(sqlsandbox.SphereProbeAnswers()), r.answer
	case sqlsandbox.EllipsoidProbeSQL():
		r.probed4326++
		row, answer = answersRow(sqlsandbox.EllipsoidProbeAnswers()), r.answer4326
	default:
		return r.spatialRouter.Forward(ctx, stmt, sink)
	}
	switch answer {
	case "-":
		return nil, errors.New("no answer")
	case "digit":
		v, _ := strconv.ParseFloat(string(row[200].([]byte)), 64)
		row[200] = []byte(strconv.FormatFloat(math.Nextafter(v, math.Inf(1)), 'g', -1, 64))
	case "null":
		row[200] = nil
	case "none":
		return sourceRows(sink, make([]string, len(row)), nil)
	case "rows":
		return sourceRows(sink, make([]string, len(row)), [][]any{row, row})
	}
	return sourceRows(sink, make([]string, len(row)), [][]any{row})
}

// answersRow is the row of a source whose answers are these.
func answersRow(answers []float64) []any {
	var row []any
	for _, d := range answers {
		row = append(row, []byte(strconv.FormatFloat(d, 'g', -1, 64)))
	}
	return row
}

// Who answers ST_Distance_Sphere (#3713), by what the source's math library
// gives, and that it is asked once per connection to the source, after its
// version, for this function alone.
func TestRouter_distanceSphere(t *testing.T) {
	const (
		sphere = "SELECT id, ST_Distance_Sphere(g, h) FROM t"
		plain  = "SELECT id, ST_X(g), ST_Distance(g, h) FROM t"
		unread = "level=WARN msg=\"Engine Routing: the source did not answer the distances"
		other  = "level=WARN msg=\"Engine Routing: the source's math library rounds ST_Distance_Sphere otherwise"
		own    = "level=WARN msg=\"Engine Routing: the math library of the machine the copy runs on"
	)
	refused := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusalMath)
	type step struct {
		stmt, answer, version string
		copyErr               error
		observed, log         string
		probed                int
	}
	for name, steps := range map[string][]step{
		"the same library": {
			{stmt: plain, observed: "copy/expensive_plan", probed: 0},
			{stmt: sphere, observed: "copy/expensive_plan", probed: 1},
			{stmt: sphere + " WHERE k = 1", observed: "copy/expensive_plan", probed: 1},
		},
		"another": {
			{stmt: sphere, answer: "digit", observed: "mysql/veto", log: other, probed: 1},
			// Kept, and nothing to do with the other functions.
			{stmt: sphere, observed: "mysql/veto", log: readrouter.VetoSpatialMath, probed: 1},
			{stmt: plain, observed: "copy/expensive_plan", probed: 1},
		},
		"no answer, then one": {
			{stmt: sphere, answer: "-", observed: "mysql/veto", log: unread, probed: 1},
			{stmt: sphere, answer: "rows", observed: "mysql/veto", log: "it answered 2 rows", probed: 2},
			{stmt: sphere, answer: "none", observed: "mysql/veto", log: "it answered 0 rows", probed: 3},
			{stmt: sphere, answer: "null", observed: "mysql/veto", log: "distance 201 of its answer is", probed: 4},
			{stmt: sphere, observed: "copy/expensive_plan", probed: 5},
		},
		"not MySQL 8": {
			{stmt: sphere, version: "11.4.14-MariaDB", observed: "mysql/veto", log: "11.4.14-MariaDB", probed: 0},
		},
		"the copy's own library is another": {
			{stmt: sphere, copyErr: refused, observed: "mysql/veto", log: own, probed: 1},
			// Not tried again, in another shape either.
			{stmt: sphere, observed: "mysql/veto", log: "as it said earlier on this connection", probed: 1},
			{stmt: sphere + " WHERE k = 1", observed: "mysql/veto", probed: 1},
			{stmt: plain, observed: "copy/expensive_plan", probed: 1},
		},
	} {
		var logs bytes.Buffer
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		// The extension is not here, and this function does not need it.
		f := &spatialCopy{copyAnswer(), false}
		h.BindFreeSQL(f)
		r := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}}
		var observed []string
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute,
			Observe: func(side RouteSide, reason RouteReason) { observed = append(observed, string(side)+"/"+string(reason)) }})
		warned := map[string]int{}
		for i, s := range steps {
			observed, r.answer, r.version, f.err = nil, s.answer, s.version, s.copyErr
			logs.Reset()
			if _, err := h.HandleQuery(s.stmt); err != nil || strings.Join(observed, ",") != s.observed || r.probed != s.probed {
				t.Errorf("%s, %d: err %v, observed %v, asked %d times; want %s and %d", name, i, err, observed, r.probed, s.observed, s.probed)
			}
			if !strings.Contains(logs.String(), s.log) {
				t.Errorf("%s, %d: the log does not give %q:\n%s", name, i, s.log, logs.String())
			}
			for _, w := range []string{unread, other, own} {
				warned[w] += strings.Count(logs.String(), w)
			}
			if s.answer == "digit" && !strings.Contains(logs.String(), "distances_that_differ=1 distances_asked=256") {
				t.Errorf("%s, %d: the warning does not give how many differ:\n%s", name, i, logs.String())
			}
			if strings.Contains(logs.String(), "met a value it does not answer") {
				t.Errorf("%s, %d: the machine is told as a value:\n%s", name, i, logs.String())
			}
		}
		// Each said once, and only where it is so.
		for w, in := range map[string]string{unread: "no answer, then one", other: "another", own: "the copy's own library is another"} {
			if want := map[bool]int{true: 1}[name == in]; warned[w] != want {
				t.Errorf("%s: %d warnings %q, want %d", name, warned[w], w, want)
			}
		}
		// Another connection to the source is asked again.
		if name == "the same library" {
			again := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, answer: "digit"}
			observed = nil
			h.BindRouter(again, RouterConfig{MaxCopyAge: time.Minute,
				Observe: func(side RouteSide, reason RouteReason) { observed = append(observed, string(side)+"/"+string(reason)) }})
			if _, err := h.HandleQuery(sphere); err != nil || again.probed != 1 || strings.Join(observed, ",") != "mysql/veto" {
				t.Errorf("another source: err %v, asked %d times, observed %v", err, again.probed, observed)
			}
		}
	}
}

// A question cut by the client, or by the statement's time, is not told as a
// source that does not answer, and leaves that warning for one that does not.
func TestSpatialMathDiffers_cancelled(t *testing.T) {
	var logs bytes.Buffer
	h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, nil)))
	r := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, answer: "-"}
	h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute})
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if why := h.spatialMathDiffers(cancelled); why == "" || strings.Contains(logs.String(), "level=WARN") {
		t.Errorf("cancelled: %q, want a reason and no warning:\n%s", why, logs.String())
	}
	if why := h.spatialMathDiffers(context.Background()); why == "" || r.probed != 2 || strings.Count(logs.String(), "the source did not answer the distances") != 1 {
		t.Errorf("then no answer: %q, asked %d times, want 2 and one warning:\n%s", why, r.probed, logs.String())
	}
}
