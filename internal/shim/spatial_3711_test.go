package shim

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// spatialRouter is a router that says what the source is, once it has
// explained a statement on it or, with early, before.
type spatialRouter struct {
	*fakeRouter
	mysql8, early bool
	// version answers spatialVersionSQL: "" is a MySQL 8.4, "-" no answer.
	version string
	asked   int
}

func (r *spatialRouter) Forward(ctx context.Context, stmt string, sink readrouter.RowSink) (*mysql.Result, error) {
	if stmt != spatialVersionSQL {
		return r.fakeRouter.Forward(ctx, stmt, sink)
	}
	r.asked++
	version, comment := r.version, "MySQL Community Server - GPL"
	switch version {
	case "-":
		return nil, errors.New("no answer")
	case "":
		version = "8.4.13"
	case "no rows":
		return sourceRows(sink, []string{"@@version", "@@version_comment"}, nil)
	case "one column":
		return sourceRows(sink, []string{"@@version"}, [][]any{{[]byte("8.4.13")}})
	case "comment":
		version, comment = "8.4.13", "mariadb.org binary distribution"
	}
	return sourceRows(sink, []string{"@@version", "@@version_comment"}, [][]any{{[]byte(version), []byte(comment)}})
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

func (c *spatialCopy) SpatialUnready() string {
	if c.ready {
		return ""
	}
	return "/x/spatial.duckdb_extension cannot be loaded: built for v1.4.0"
}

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
		version              string
	}{
		{name: "a value, extension or not", stmt: value, mysql8: true, observed: "copy/expensive_plan", copyRan: 1},
		{name: "a value, the source known before", stmt: value, mysql8: true, early: true, observed: "copy/expensive_plan", copyRan: 1},
		{name: "a predicate with the extension", stmt: predicate, mysql8: true, ready: true, observed: "copy/expensive_plan", copyRan: 1},
		{name: "a predicate without it", stmt: predicate, mysql8: true, observed: "mysql/veto", reason: readrouter.VetoSpatialExtension},
		{name: "MariaDB, not known yet", stmt: value, ready: true, observed: "mysql/veto", reason: readrouter.VetoSpatialSource},
		{name: "MariaDB, known", stmt: value, early: true, ready: true, observed: "mysql/veto", noPlan: true},
		{name: "prepared, no parameter", stmt: value, prepared: true, mysql8: true, early: true, ready: true, observed: "mysql/veto", noPlan: true},
		{name: "a value the copy refuses", stmt: predicate, mysql8: true, ready: true, copyErr: refused, observed: "mysql/copy_spatial_value", reason: "a point on a side", copyRan: 1},
		{name: "a proxy that greets as MySQL 8, MariaDB behind", stmt: value, mysql8: true, early: true, ready: true, version: "11.4.14-MariaDB", observed: "mysql/veto", reason: "11.4.14-MariaDB"},
		{name: "the same, told by the comment alone", stmt: value, mysql8: true, early: true, ready: true, version: "comment", observed: "mysql/veto", reason: "mariadb.org"},
		{name: "a proxy, MySQL 5.7 behind", stmt: predicate, mysql8: true, early: true, ready: true, version: "5.7.44-log", observed: "mysql/veto", reason: "5.7.44"},
		{name: "a source that does not say", stmt: value, mysql8: true, early: true, ready: true, version: "-", observed: "mysql/veto", reason: "its version could not be read"},
		{name: "a source that answers no rows", stmt: value, mysql8: true, early: true, ready: true, version: "no rows", observed: "mysql/veto", reason: "it answered 0 rows of 2 columns"},
		{name: "a source that answers one column", stmt: value, mysql8: true, early: true, ready: true, version: "one column", observed: "mysql/veto", reason: "it answered 1 rows of 1 columns"},
		{name: "a function not on the list", stmt: "SELECT ST_AsText(g), ST_Area(g) FROM t", mysql8: true, early: true, ready: true, observed: "mysql/veto", noPlan: true},
		{name: "a relaxed veto beside it", stmt: "SELECT ST_X(g), WEEK(d) FROM t", mysql8: true, early: true, ready: true, observed: "mysql/veto", noPlan: true},
	} {
		var logs bytes.Buffer
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		f := &spatialCopy{copyAnswer(), c.ready}
		f.err = c.copyErr
		h.BindFreeSQL(f)
		r := &spatialRouter{fakeRouter: heavyPlan(), mysql8: c.mysql8, early: c.early, version: c.version}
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
		if strings.Contains(logs.String(), "cannot use DuckDB's spatial extension: /x/spatial.duckdb_extension cannot be loaded: built for v1.4.0") != (c.reason == readrouter.VetoSpatialExtension) || strings.Contains(logs.String(), "copy refused") {
			t.Errorf("%s: a warning is due for the extension that cannot be used alone, with why:\n%s", c.name, logs.String())
		}
		if strings.Contains(logs.String(), "level=WARN msg=\"Engine Routing: the copy started an expensive spatial statement") != (c.copyErr != nil) {
			t.Errorf("%s: a warning is due for the refused value alone:\n%s", c.name, logs.String())
		}
		unread := c.version == "-" || c.version == "no rows" || c.version == "one column"
		if n := strings.Count(logs.String(), "level=WARN msg=\"Engine Routing: the source did not say its version"); (n == 1) != unread || n > 1 {
			t.Errorf("%s: %d warnings for a version that was not said:\n%s", c.name, n, logs.String())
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

// A statement the copy refused for a value is not tried there again on the
// connection, nor is one that differs only in what is written in it. Another
// statement is, another connection starts over, and the source is asked its
// version once.
func TestRouter_spatialRefusalIsRemembered(t *testing.T) {
	const area = "SELECT id FROM t WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,8 0,8 8,0 0))'), g)"
	var logs bytes.Buffer
	var observed []string
	f := &spatialCopy{copyAnswer(), true}
	r := &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}
	connect := func() *Handler {
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, nil)))
		h.BindFreeSQL(f)
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute,
			Observe: func(side RouteSide, reason RouteReason) { observed = append(observed, string(side)+"/"+string(reason)) }})
		return h
	}
	h := connect()
	run := func(stmt string, copyErr error, want string, copyRuns int) {
		t.Helper()
		f.err, f.calls, observed = copyErr, 0, nil
		if _, err := h.HandleQuery(stmt); err != nil || f.calls != copyRuns || strings.Join(observed, ",") != want {
			t.Errorf("%s: err %v, copy ran %d, observed %v; want %d and %s", stmt, err, f.calls, observed, copyRuns, want)
		}
	}
	refused := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusal + ": a point on a side")
	const byValue, byCopy = "mysql/copy_spatial_value", "copy/expensive_plan"
	run(area, refused, byValue, 1)
	run(area, nil, byValue, 0)
	run(strings.Replace(area, "8 8", "9 9", 1), nil, byValue, 0)
	run("SELECT id, ST_X(g) FROM t", nil, byCopy, 1)
	run("SELECT id, ST_Y(g) FROM t", refused, byValue, 1)
	if n := strings.Count(logs.String(), "the copy started an expensive spatial statement"); n != 1 {
		t.Errorf("%d warnings on one connection, want 1:\n%s", n, logs.String())
	}
	if r.asked != 1 {
		t.Errorf("the source was asked its version %d times on one connection, want 1", r.asked)
	}
	// With the statement's shape, and nothing the client wrote in it.
	if !strings.Contains(logs.String(), `statement="select id from t where st_contains(st_geomfromtext(?), g)"`) || strings.Contains(logs.String(), "POLYGON") {
		t.Errorf("the warning does not give the statement's shape alone:\n%s", logs.String())
	}
	h = connect()
	run(area, nil, byCopy, 1)

	// The same words from a statement that is not a spatial one are a fault
	// like any other, and are not remembered.
	run("SELECT id FROM t", refused, "mysql/copy_refused", 1)
	run("SELECT id FROM t", nil, byCopy, 1)
}

// A source that did not say its version is asked again by the next statement,
// and so is the one behind another connection.
func TestRouter_spatialVersionIsAskedAgain(t *testing.T) {
	h := NewHandler(nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	f := &spatialCopy{copyAnswer(), true}
	h.BindFreeSQL(f)
	r := &spatialRouter{fakeRouter: heavyPlan(), mysql8: true, version: "-"}
	h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute})
	run := func(asked, copyRuns int) {
		t.Helper()
		if _, err := h.HandleQuery("SELECT id, ST_X(g) FROM t"); err != nil || r.asked != asked || f.calls != copyRuns {
			t.Errorf("err %v, asked %d, copy ran %d; want %d and %d", err, r.asked, f.calls, asked, copyRuns)
		}
	}
	run(1, 0)
	run(2, 0)
	r.version = ""
	run(3, 1)
	run(3, 2)
	r = &spatialRouter{fakeRouter: heavyPlan(), mysql8: true, version: "11.4.14-MariaDB"}
	h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute})
	run(1, 2)
	// It said it is not MySQL 8: kept, as a yes is.
	run(1, 2)
}

// limitRouter keeps how long each statement forwarded to the source had left.
type limitRouter struct {
	*spatialRouter
	left []time.Duration
	err  []error
}

func (r *limitRouter) Forward(ctx context.Context, stmt string, sink readrouter.RowSink) (*mysql.Result, error) {
	if strings.HasPrefix(stmt, "SELECT id, ST_X") {
		end, _ := ctx.Deadline()
		r.left, r.err = append(r.left, time.Until(end)), append(r.err, ctx.Err())
	}
	return r.spatialRouter.Forward(ctx, stmt, sink)
}

// A statement the copy ran and refused for a value has the whole time limit on
// the source, however much the copy spent of its own, all of it included. One
// whose client left meanwhile is not sent.
func TestRouter_spatialRefusalLeavesTheWholeLimit(t *testing.T) {
	const stmt = "SELECT id, ST_X(g) FROM t"
	refused := errors.New("Invalid Input Error: " + sqlsandbox.SpatialRefusal + ": a point on a side")
	for _, c := range []struct {
		name  string
		limit time.Duration
		// spend is what the copy takes before it refuses.
		spend  time.Duration
		leaves bool
		want   string
	}{
		{name: "part of it", limit: time.Minute, spend: 1500 * time.Millisecond, want: "mysql/copy_spatial_value"},
		{name: "all of it", limit: 2 * time.Second, spend: 2500 * time.Millisecond, want: "mysql/copy_spatial_value"},
		{name: "the client left", limit: time.Minute, leaves: true, want: "refused/cancelled"},
	} {
		h := NewHandlerWithConfig(nil, Config{QueryTimeout: c.limit}, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
		conn, leave := context.WithCancel(context.Background())
		defer leave()
		h.BindConnContext(conn)
		f := &spatialCopy{copyAnswer(), true}
		f.err = refused
		f.onRun = func() {
			time.Sleep(c.spend)
			if c.leaves {
				leave()
			}
		}
		h.BindFreeSQL(f)
		r := &limitRouter{spatialRouter: &spatialRouter{fakeRouter: heavyPlan(), mysql8: true}}
		var observed []string
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute,
			Observe: func(side RouteSide, reason RouteReason) { observed = append(observed, string(side)+"/"+string(reason)) }})
		_, err := h.HandleQuery(stmt)
		if strings.Join(observed, ",") != c.want || (err != nil) != c.leaves || f.calls != 1 {
			t.Errorf("%s: %v, err %v, copy ran %d; want %s", c.name, observed, err, f.calls, c.want)
		}
		if c.leaves {
			if len(r.left) != 0 {
				t.Errorf("%s: sent to the source", c.name)
			}
			continue
		}
		if len(r.left) != 1 || r.err[0] != nil || r.left[0] < c.limit-time.Second {
			t.Errorf("%s: the source was given %v (%v) of a limit of %v", c.name, r.left, r.err, c.limit)
		}
	}
}

// A spatial statement that is not written with the macros stays on the
// source, whatever let it this far.
func TestSpatialCopyText(t *testing.T) {
	opts := readrouter.CopyOptions{MySQLSpatial: true}
	for stmt, want := range map[string][2]bool{
		"SELECT ST_X(g) FROM t":                  {true, false},
		"SELECT id FROM t":                       {false, false},
		"SELECT 'ST_Area(g)' AS a FROM t":        {false, false},
		"SELECT ST_Area(g) FROM t":               {false, true},
		"SELECT ST_X(g), ST_Area(g) FROM t":      {false, true},
		"SELECT id FROM t WHERE MBRWithin(a, b)": {false, true},
	} {
		text, spatial, why := spatialCopyText(stmt, opts)
		if spatial != want[0] || (why != "") != want[1] || spatial && !strings.Contains(text, "_bintrail_st_x(") {
			t.Errorf("%s: %q, spatial %v, why %q; want %v", stmt, text, spatial, why, want)
		}
	}
	// Why, as it is: never what the source is, which this does not read.
	for stmt, c := range map[string]struct {
		opts readrouter.CopyOptions
		why  string
	}{
		"SELECT ST_X(g) FROM t":                  {readrouter.CopyOptions{}, readrouter.VetoSpatialForm},
		"SELECT ST_Area(g) FROM t":               {opts, readrouter.VetoOpts("SELECT ST_Area(g) FROM t", opts)},
		"SELECT /*+ NO_ICP(t) */ ST_X(g) FROM t": {opts, readrouter.VetoOpts("SELECT /*+ NO_ICP(t) */ 1 FROM t", opts)},
		`SELECT ST_X(g) FROM t WHERE a = 'x\\y'`: {readrouter.CopyOptions{}, readrouter.VetoOpts(`SELECT 1 FROM t WHERE a = 'x\\y'`, opts)},
	} {
		if _, spatial, why := spatialCopyText(stmt, c.opts); spatial || why == "" || why != c.why || why == readrouter.VetoSpatialSource {
			t.Errorf("%s: spatial %v, why %q; want the source, for %q", stmt, spatial, why, c.why)
		}
	}
}
