package shim

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Who answers ST_Distance (#3713), and with which macro, by how the source
// computes it in SRID 4326: asked once per connection to the source, for this
// function alone, and apart from what ST_Distance_Sphere is asked. SRID 0 is
// the copy's whatever the source says.
func TestRouter_distance4326(t *testing.T) {
	const (
		cols    = "SELECT id, ST_Distance(g, h) FROM t"
		lit     = "SELECT id, ST_Distance(g, ST_GeomFromText('POINT(4.6 -74.08)', 4326)) FROM t"
		lit0    = "SELECT id, ST_Distance(g, ST_GeomFromText('POINT(1 2)')) FROM t"
		sphere  = "SELECT id, ST_Distance_Sphere(g, h) FROM t"
		on, off = "_bintrail_st_distance_4326(", "_bintrail_st_distance("
		copied  = "copy/expensive_plan"
	)
	warnings := map[string]string{
		"unread": "level=WARN msg=\"" + ellipsoidMathUnread, "other": "level=WARN msg=\"" + ellipsoidMathOther, "own": "level=WARN msg=\"" + ellipsoidMathCopy, "silent": "level=WARN msg=\"" + ellipsoidMathSilent, "sphere": "level=WARN msg=\"" + spatialMathOther,
		"value": "level=WARN msg=\"Engine Routing: the copy started an expensive spatial statement and met a value",
	}
	own := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusalEllipsoid)
	value := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusal + ": a geometry in another SRID")
	type step struct {
		stmt, answer string
		copyErr      error
		observed     string
		macro        string // in the text the copy was sent, "" when it was not tried
		log          string
		probed       int
	}
	for name, c := range map[string]struct {
		steps  []step
		warns  string // the warnings due, once each
		sphere string // what the source answers of ST_Distance_Sphere
	}{
		"as the copy": {steps: []step{
			{stmt: "SELECT id, ST_X(g) FROM t", observed: copied, macro: "_bintrail_st_x(", probed: 0},
			{stmt: sphere, observed: copied, macro: "_bintrail_st_distance_sphere(", probed: 0},
			{stmt: lit0, observed: copied, macro: off, probed: 0},
			{stmt: cols, observed: copied, macro: on, probed: 1},
			{stmt: lit, observed: copied, macro: on, probed: 1},
		}},
		"otherwise": {warns: "other", steps: []step{
			{stmt: cols, answer: "digit", observed: copied, macro: off, log: "distances_that_differ=1 distances_asked=256", probed: 1},
			{stmt: lit, observed: "mysql/veto", log: readrouter.VetoSpatialEllipsoid, probed: 1},
			{stmt: sphere, observed: copied, macro: "_bintrail_st_distance_sphere(", probed: 1},
			{stmt: cols, observed: copied, macro: off, probed: 1},
		}},
		"otherwise, over SRID 4326": {warns: "other value", steps: []step{
			{stmt: cols, answer: "digit", copyErr: value, observed: "mysql/copy_spatial_value", macro: off, probed: 1},
			{stmt: cols, observed: "mysql/copy_spatial_value", probed: 1}, // not tried
			{stmt: cols + " WHERE k = 1", observed: copied, macro: off, probed: 1},
		}},
		"no answer twice, then one": {warns: "unread", steps: []step{
			// The value may be one the copy answers once the source has: the
			// shape is not kept.
			{stmt: cols, answer: "-", copyErr: value, observed: "mysql/copy_spatial_value", macro: off, probed: 1},
			{stmt: lit, answer: "null", observed: "mysql/veto", log: "distance 201 of its answer is", probed: 2},
			{stmt: cols, observed: copied, macro: on, probed: 3},
			{stmt: lit, observed: copied, macro: on, probed: 3},
		}},
		"no answer at all": {warns: "unread silent value", steps: []step{
			{stmt: cols, answer: "rows", copyErr: value, observed: "mysql/copy_spatial_value", macro: off, log: "it answered 2 rows", probed: 1},
			{stmt: cols, answer: "none", copyErr: value, observed: "mysql/copy_spatial_value", macro: off, probed: 2},
			{stmt: cols, answer: "-", copyErr: value, observed: "mysql/copy_spatial_value", macro: off, probed: 3},
			// No more questions, and no more tries of that shape. One that
			// would be answered now is not asked for either.
			{stmt: cols, observed: "mysql/copy_spatial_value", probed: 3},
			{stmt: cols + " WHERE k = 1", copyErr: value, observed: "mysql/copy_spatial_value", macro: off, probed: 3},
			{stmt: cols + " WHERE k = 2", observed: "mysql/copy_spatial_value", probed: 3},
			{stmt: lit, observed: "mysql/veto", log: "it did not answer the distances", probed: 3},
			{stmt: lit0, observed: copied, macro: off, probed: 3},
			{stmt: sphere, observed: copied, macro: "_bintrail_st_distance_sphere(", probed: 3},
		}},
		"no answer, over SRID 0 alone": {warns: "unread silent", steps: []step{
			{stmt: cols, answer: "-", observed: copied, macro: off, probed: 1},
			{stmt: cols, answer: "-", observed: copied, macro: off, probed: 2},
			{stmt: cols, answer: "-", observed: copied, macro: off, probed: 3},
			{stmt: cols, answer: "-", observed: copied, macro: off, probed: 3},
			{stmt: cols, answer: "-", observed: copied, macro: off, probed: 3},
		}},
		"both otherwise": {warns: "other sphere", sphere: "digit", steps: []step{
			{stmt: sphere, answer: "digit", observed: "mysql/veto", log: readrouter.VetoSpatialMath, probed: 0},
			{stmt: cols, answer: "digit", observed: copied, macro: off, probed: 1},
			{stmt: "SELECT id, ST_Distance(g, h), ST_Distance_Sphere(g, h) FROM t", answer: "digit", observed: "mysql/veto", log: readrouter.VetoSpatialMath, probed: 1},
			{stmt: sphere, answer: "digit", observed: "mysql/veto", log: readrouter.VetoSpatialMath, probed: 1},
			{stmt: lit, answer: "digit", observed: "mysql/veto", log: readrouter.VetoSpatialEllipsoid, probed: 1},
		}},
		"the copy's own machine is another": {warns: "own", steps: []step{
			{stmt: cols, copyErr: own, observed: "mysql/veto", macro: on, log: readrouter.VetoSpatialEllipsoid, probed: 1},
			{stmt: cols, observed: copied, macro: off, probed: 1},
			{stmt: lit, observed: "mysql/veto", log: "as it said earlier on this connection", probed: 1},
			{stmt: sphere, observed: copied, macro: "_bintrail_st_distance_sphere(", probed: 1},
		}},
	} {
		var logs bytes.Buffer
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		f := &spatialCopy{copyAnswer(), false}
		h.BindFreeSQL(f)
		r := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, answer: c.sphere}
		var observed []string
		config := RouterConfig{MaxCopyAge: time.Minute,
			Observe: func(side RouteSide, reason RouteReason) { observed = append(observed, string(side)+"/"+string(reason)) }}
		h.BindRouter(r, config)
		warned := map[string]int{}
		for i, s := range c.steps {
			observed, r.answer4326, f.err, f.gotStmt = nil, s.answer, s.copyErr, ""
			logs.Reset()
			if _, err := h.HandleQuery(s.stmt); err != nil || strings.Join(observed, ",") != s.observed || r.probed4326 != s.probed {
				t.Errorf("%s, %d: err %v, observed %v, asked %d times; want %s and %d", name, i, err, observed, r.probed4326, s.observed, s.probed)
			}
			if (f.gotStmt == "") != (s.macro == "") || !strings.Contains(f.gotStmt, s.macro) {
				t.Errorf("%s, %d: the copy was sent %q, want %q in it", name, i, f.gotStmt, s.macro)
			}
			if !strings.Contains(logs.String(), s.log) {
				t.Errorf("%s, %d: the log does not give %q:\n%s", name, i, s.log, logs.String())
			}
			for k, w := range warnings {
				warned[k] += strings.Count(logs.String(), w)
			}
		}
		for k := range warnings {
			if want := strings.Count(c.warns, k); warned[k] != want {
				t.Errorf("%s: %d warnings %q, want %d", name, warned[k], k, want)
			}
		}
		// Another connection to the source is asked again, as many times.
		if name == "no answer at all" {
			again := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, answer4326: "-"}
			h.BindRouter(again, config)
			for range 5 {
				if _, err := h.HandleQuery(lit); err != nil {
					t.Error(err)
				}
			}
			if again.probed4326 != ellipsoidAsks {
				t.Errorf("another source that does not answer: asked %d times, want %d", again.probed4326, ellipsoidAsks)
			}
		}
		if name == "as the copy" {
			again := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, answer4326: "digit"}
			observed = nil
			h.BindRouter(again, config)
			if _, err := h.HandleQuery(lit); err != nil || again.probed4326 != 1 || strings.Join(observed, ",") != "mysql/veto" {
				t.Errorf("another source: err %v, asked %d times, observed %v", err, again.probed4326, observed)
			}
		}
	}
}

// Neither a source that is not MySQL 8 nor a prepared statement gets as far as
// the question.
func TestRouter_distance4326NotAsked(t *testing.T) {
	const stmt = "SELECT id, ST_Distance(g, h) FROM t"
	for name, version := range map[string]string{"MariaDB": "11.4.14-MariaDB", "MySQL 5.7": "5.7.44-log", "prepared": ""} {
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
		f := &spatialCopy{copyAnswer(), true}
		h.BindFreeSQL(f)
		r := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true, version: version}}
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute})
		var err error
		if name == "prepared" {
			var c any
			if _, _, c, err = h.HandleStmtPrepare(stmt); err == nil {
				_, err = h.HandleStmtExecute(c, "", nil)
			}
		} else {
			_, err = h.HandleQuery(stmt)
		}
		if err != nil || f.calls != 0 || r.probed4326 != 0 {
			t.Errorf("%s: err %v, the copy ran %d, asked %d times; want the source's answer alone", name, err, f.calls, r.probed4326)
		}
	}
}

// As TestSpatialMathDiffers_cancelled.
func TestEllipsoidMathDiffers_cancelled(t *testing.T) {
	var logs bytes.Buffer
	h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, nil)))
	r := &mathRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, answer4326: "-"}
	h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute})
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for range ellipsoidAsks { // not counted as a source that does not answer
		if why, answered := h.ellipsoidMathDiffers(cancelled); why == "" || answered || strings.Contains(logs.String(), "level=WARN") {
			t.Errorf("cancelled: %q, answered %v, want a reason and no warning:\n%s", why, answered, logs.String())
		}
	}
	if why, answered := h.ellipsoidMathDiffers(context.Background()); why == "" || answered || r.probed4326 != ellipsoidAsks+1 || strings.Count(logs.String(), ellipsoidMathUnread) != 1 {
		t.Errorf("then no answer: %q, asked %d times, want 4 and one warning:\n%s", why, r.probed4326, logs.String())
	}
}
