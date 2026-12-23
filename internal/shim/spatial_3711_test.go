package shim

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// spatialRouter is a router that says what the source is, once it has
// explained a statement on it or, with early, before.
type spatialRouter struct {
	*fakeRouter
	mysql8, early bool
}

func (r *spatialRouter) SpatialSource() (mysql8, known bool) {
	if !r.early && len(r.explained) == 0 {
		return false, false
	}
	return r.mysql8, true
}

// spatialCopy is a copy that has the spatial extension, or not.
type spatialCopy struct {
	*fakeFreeSQL
	ready bool
}

func (c *spatialCopy) SpatialReady() bool { return c.ready }

// Who answers a statement with spatial calls the copy can answer (#3711), by
// what the source is, whether the extension is here, how the statement was
// sent and what the copy said.
func TestRouter_spatialOnTheCopy(t *testing.T) {
	const (
		value     = "SELECT id, ST_AsText(g), ST_X(g) FROM t"
		predicate = "SELECT id FROM t WHERE ST_Contains(z, g)"
	)
	refused := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusal + ": a point on a side")
	for _, c := range []struct {
		name, stmt           string
		mysql8, early, ready bool
		prepared             bool
		copyErr              error
		observed, reason     string
		copyRan              int
		noPlan               bool
	}{
		{name: "a value, extension or not", stmt: value, mysql8: true, observed: "copy/expensive_plan", copyRan: 1},
		{name: "a value, the source known before", stmt: value, mysql8: true, early: true, observed: "copy/expensive_plan", copyRan: 1},
		{name: "a predicate with the extension", stmt: predicate, mysql8: true, ready: true, observed: "copy/expensive_plan", copyRan: 1},
		{name: "a predicate without it", stmt: predicate, mysql8: true, observed: "mysql/veto", reason: readrouter.VetoSpatialExtension},
		{name: "MariaDB, not known yet", stmt: value, ready: true, observed: "mysql/veto", reason: readrouter.VetoSpatialSource},
		{name: "MariaDB, known", stmt: value, early: true, ready: true, observed: "mysql/veto", noPlan: true},
		{name: "prepared, no parameter", stmt: value, prepared: true, mysql8: true, early: true, ready: true, observed: "mysql/veto", noPlan: true},
		{name: "a value the copy refuses", stmt: predicate, mysql8: true, ready: true, copyErr: refused, observed: "mysql/veto", reason: readrouter.VetoSpatialValue, copyRan: 1},
		{name: "a function not on the list", stmt: "SELECT ST_AsText(g), ST_Area(g) FROM t", mysql8: true, early: true, ready: true, observed: "mysql/veto", noPlan: true},
		{name: "a relaxed veto beside it", stmt: "SELECT ST_X(g), WEEK(d) FROM t", mysql8: true, early: true, ready: true, observed: "mysql/veto", noPlan: true},
	} {
		var logs bytes.Buffer
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		f := &spatialCopy{copyAnswer(), c.ready}
		f.err = c.copyErr
		h.BindFreeSQL(f)
		r := &spatialRouter{fakeRouter: heavyPlan(), mysql8: c.mysql8, early: c.early}
		var observed []string
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute,
			Observe: func(side RouteSide, reason RouteReason) { observed = append(observed, string(side)+"/"+string(reason)) }})
		var err error
		if c.prepared {
			var ctx any
			if _, _, ctx, err = h.HandleStmtPrepare(c.stmt); err == nil {
				_, err = h.HandleStmtExecute(ctx, "", nil)
			}
		} else {
			_, err = h.HandleQuery(c.stmt)
		}
		if err != nil || f.calls != c.copyRan || strings.Join(observed, ",") != c.observed {
			t.Errorf("%s: err %v, copy ran %d, observed %v; want %d and %s", c.name, err, f.calls, observed, c.copyRan, c.observed)
		}
		if c.noPlan && len(r.explained) != 0 {
			t.Errorf("%s: the source was asked for a plan", c.name)
		}
		if c.reason != "" && !strings.Contains(logs.String(), c.reason) {
			t.Errorf("%s: the log does not give %q:\n%s", c.name, c.reason, logs.String())
		}
		if strings.Contains(logs.String(), "because DuckDB's spatial extension is not on this server") != (c.reason == readrouter.VetoSpatialExtension) || strings.Contains(logs.String(), "copy refused") {
			t.Errorf("%s: a warning is due for the missing extension alone:\n%s", c.name, logs.String())
		}
		if c.copyRan == 1 {
			if !f.gotSess.MySQLSpatial || f.gotSess.HeavyOnCopy || strings.Contains(strings.ToLower(f.gotStmt), " st_") || !strings.Contains(f.gotStmt, "_bintrail_st_") {
				t.Errorf("%s: the copy was sent %q under %+v", c.name, f.gotStmt, f.gotSess)
			}
		}
	}
	// The next statement on the connection is not a spatial one.
	h := NewHandler(nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	f := &spatialCopy{copyAnswer(), true}
	h.BindFreeSQL(f)
	h.BindRouter(&spatialRouter{fakeRouter: heavyPlan(), mysql8: true}, RouterConfig{MaxCopyAge: time.Minute})
	for i, stmt := range []string{value, "SELECT id FROM t"} {
		if _, err := h.HandleQuery(stmt); err != nil || f.gotSess.MySQLSpatial != (i == 0) || f.gotSess.HeavyOnCopy != (i == 1) {
			t.Errorf("%s: err %v, session %+v", stmt, err, f.gotSess)
		}
	}
}
