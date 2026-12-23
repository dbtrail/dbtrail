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
	// "-" an error.
	answer string
	probed int
}

func (r *mathRouter) Forward(ctx context.Context, stmt string, sink readrouter.RowSink) (*mysql.Result, error) {
	if stmt != sqlsandbox.SphereProbeSQL() {
		return r.spatialRouter.Forward(ctx, stmt, sink)
	}
	r.probed++
	row := sphereAnswers()
	switch r.answer {
	case "-":
		return nil, errors.New("no answer")
	case "digit":
		v, _ := strconv.ParseFloat(string(row[200].([]byte)), 64)
		row[200] = []byte(strconv.FormatFloat(math.Nextafter(v, 0), 'g', -1, 64))
	case "rows":
		return sourceRows(sink, make([]string, len(row)), [][]any{row, row})
	}
	return sourceRows(sink, make([]string, len(row)), [][]any{row})
}

// sphereAnswers are the answers of the source the copy is checked against:
// the only row in which none differs.
func sphereAnswers() []any {
	var row []any
	for _, d := range sqlsandbox.SphereProbeAnswers() {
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
	)
	refused := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusal + ": the math library of this machine")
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
			{stmt: sphere, answer: "digit", observed: "mysql/veto", log: "1 of the distances it was asked for", probed: 1},
			// Kept, and nothing to do with the other functions.
			{stmt: sphere, observed: "mysql/veto", log: readrouter.VetoSpatialMath, probed: 1},
			{stmt: plain, observed: "copy/expensive_plan", probed: 1},
		},
		"no answer, then one": {
			{stmt: sphere, answer: "-", observed: "mysql/veto", log: unread, probed: 1},
			{stmt: sphere, answer: "rows", observed: "mysql/veto", log: "it answered 2 rows", probed: 2},
			{stmt: sphere, observed: "copy/expensive_plan", probed: 3},
		},
		"not MySQL 8": {
			{stmt: sphere, version: "11.4.14-MariaDB", observed: "mysql/veto", log: "11.4.14-MariaDB", probed: 0},
		},
		"the copy's own library is another": {
			{stmt: sphere, copyErr: refused, observed: "mysql/copy_spatial_value", log: "the math library of this machine", probed: 1},
			{stmt: sphere, observed: "mysql/copy_spatial_value", probed: 1},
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
		warned := 0
		for i, s := range steps {
			observed, r.answer, r.version, f.err = nil, s.answer, s.version, s.copyErr
			logs.Reset()
			if _, err := h.HandleQuery(s.stmt); err != nil || strings.Join(observed, ",") != s.observed || r.probed != s.probed {
				t.Errorf("%s, %d: err %v, observed %v, asked %d times; want %s and %d", name, i, err, observed, r.probed, s.observed, s.probed)
			}
			if !strings.Contains(logs.String(), s.log) {
				t.Errorf("%s, %d: the log does not give %q:\n%s", name, i, s.log, logs.String())
			}
			warned += strings.Count(logs.String(), unread)
		}
		if want := map[bool]int{true: 1}[steps[0].answer == "-"]; warned != want {
			t.Errorf("%s: %d warnings for an answer that did not come, want %d", name, warned, want)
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
