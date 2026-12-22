package sqlsandbox

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// callsSpatial goes by the names of the functions a statement calls, read
// from the engine's own parse: a column, an alias, a table or a text that
// starts with ST_ is not a call.
func TestCallsSpatial(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, c := range []struct {
		sql  string
		want bool
	}{
		{"SELECT ST_Point(1, 2)", true},
		{"SELECT st_point(1, 2)", true},
		{"SELECT St_AsText(ST_Centroid(g)) FROM t", true},
		{"SELECT main.ST_Area(g) FROM t", true},
		{"SELECT id FROM t WHERE ST_Contains(a, b)", true},
		{"SELECT id FROM t ORDER BY ST_Distance(a, b)", true},
		{"SELECT id FROM t JOIN u ON ST_Intersects(t.g, u.g)", true},
		{"SELECT ST_Union_Agg(g) FROM t", true},
		{"SELECT ST_Extent_Agg(g) OVER (PARTITION BY k) FROM t", true},
		{"WITH w AS (SELECT ST_X(g) AS x FROM t) SELECT x FROM w", true},
		{"SELECT (SELECT max(ST_Y(g)) FROM t)", true},
		{"SELECT i FROM range(CAST(ST_X(ST_Point(3, 0)) AS BIGINT)) r(i)", true},
		{"SELECT 1 UNION ALL SELECT ST_NPoints(g) FROM t", true},

		{"SELECT 1", false},
		// The engine's own, which need no extension.
		{"SELECT St_AsText(g) FROM t", false},
		{"SELECT st_astext('POINT(1 2)'), ST_AsWKB(g), ST_AsBinary(g), ST_AsWKT(g) FROM t", false},
		{"SELECT ST_CRS(ST_SetCRS(ST_GeomFromWKB(b), 'my-grid')) FROM t WHERE ST_Intersects_Extent(g, h)", false},
		{"SELECT st_x FROM t", false},
		{"SELECT t.st_x, \"ST_Y\" FROM t", false},
		{"SELECT id AS st_id FROM t", false},
		{"SELECT 'ST_Point(1, 2)'", false},
		{"SELECT id FROM st_places", false},
		{"SELECT id FROM t AS st_t", false},
		{"SELECT strftime(d, '%Y'), starts_with(s, 'ST_') FROM t", false},
		{"SELECT a && b FROM t", false},
		{"SELECT stats(g), st(g) FROM t", false},
	} {
		stmt, reason := parseStatement(context.Background(), conn, c.sql, false)
		if reason != "" {
			t.Errorf("%s: refused: %s", c.sql, reason)
			continue
		}
		if got := callsSpatial(stmt); got != c.want {
			t.Errorf("callsSpatial(%s) = %v, want %v", c.sql, got, c.want)
		}
	}
}

// captureLog sends the default logger to a buffer for the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	// What was logged once in an earlier run of the test is logged again.
	spatialSaid.Clear()
	return &buf
}

// A statement that calls an ST_ function on a server with no extension file
// fails as it did before there was one to load, with a sentence that says
// why at the end; the reason is logged once however many statements meet
// it; and a statement that calls none is not touched.
func TestRun_spatialUnavailable(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	logs := captureLog(t)
	const why = "not installed: looked for /nowhere-3710/v1.5.6/linux_arm64/spatial.duckdb_extension; folder from HOME"
	with := func(sqlText string) Job {
		job := f.job(sqlText)
		job.Spatial = SpatialExtension{Unavailable: why}
		return job
	}

	// ST_Point is the extension's, not the engine's.
	for range 2 {
		_, err := r.Run(context.Background(), with(`SELECT ST_Point(1, 2) AS g`))
		var qe *QueryError
		if !errors.As(err, &qe) {
			t.Fatalf("ST_Point with no extension: err = %v, want a QueryError", err)
		}
		if !strings.Contains(qe.Message, "st_point") && !strings.Contains(qe.Message, "ST_Point") {
			t.Errorf("the engine's own error is gone: %q", qe.Message)
		}
		if !strings.HasSuffix(qe.Message, spatialHint) {
			t.Errorf("the error does not end with the hint: %q", qe.Message)
		}
		if strings.Contains(qe.Message, "/nowhere-3710") {
			t.Errorf("the error names the host's folder: %q", qe.Message)
		}
	}
	if n := strings.Count(logs.String(), why); n != 1 {
		t.Errorf("the reason was logged %d times, want once:\n%s", n, logs)
	}
	// And again once the hour has gone by: a log is rotated, and this line
	// is the only place that says why.
	spatialSaid.Store(why, time.Now().Add(-2*spatialSayEvery))
	for range 2 {
		_, _ = r.Run(context.Background(), with(`SELECT ST_Point(1, 2) AS g`))
	}
	if n := strings.Count(logs.String(), why); n != 2 {
		t.Errorf("after the hour the reason was logged %d times in all, want 2:\n%s", n, logs)
	}

	// One of the engine's own ST_ functions still answers.
	res, err := r.Run(context.Background(), with(`SELECT st_astext('POINT(1 2)'::GEOMETRY) AS t`))
	if err != nil {
		t.Fatalf("the engine's own st_astext: %v", err)
	}
	if res.Rows[0][0] != "POINT (1 2)" {
		t.Errorf("st_astext = %#v", res.Rows[0][0])
	}

	// No ST_ call: nothing about the extension, in the answer or the log.
	logs.Reset()
	if _, err := r.Run(context.Background(), with(`SELECT count(*) FROM shop.orders`)); err != nil {
		t.Fatalf("a statement with no ST_ call: %v", err)
	}
	_, err = r.Run(context.Background(), with(`SELECT no_such_function(1)`))
	var qe *QueryError
	if !errors.As(err, &qe) || strings.Contains(qe.Message, spatialHint) {
		t.Errorf("a failure with no ST_ call: %v", err)
	}
	if strings.Contains(logs.String(), "spatial") {
		t.Errorf("a statement with no ST_ call logged about the extension:\n%s", logs)
	}

	// A caller that gives nothing (the MySQL port): the engine's error alone.
	_, err = r.Run(context.Background(), f.job(`SELECT ST_Point(1, 2) AS g`))
	if !errors.As(err, &qe) || strings.Contains(qe.Message, spatialHint) {
		t.Errorf("no Spatial in the job: err = %v, want the engine's error with no hint", err)
	}
}

// A file that is there and is not an extension, and a path with a quote in
// it: the load fails, the worker says why with the file's name, and the
// statement goes on with the engine's own functions.
func TestRun_spatialFileThatDoesNotLoad(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	logs := captureLog(t)
	dir := filepath.Join(t.TempDir(), "it's here")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	notOne := filepath.Join(dir, "spatial.duckdb_extension")
	if err := os.WriteFile(notOne, []byte("not an extension"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{notOne, filepath.Join(dir, "missing.duckdb_extension")} {
		// The engine's own function: nothing is loaded for it, so nothing
		// is said.
		job := f.job(`SELECT st_astext('POINT(1 2)') AS t`)
		job.Spatial = SpatialExtension{File: file}
		res, err := r.Run(context.Background(), job)
		if err != nil || res.Rows[0][0] != "POINT (1 2)" {
			t.Fatalf("%s: the engine's own st_astext: %v, %v", file, res.Rows, err)
		}
		if strings.Contains(logs.String(), file+" cannot be loaded") {
			t.Errorf("%s: a statement with the engine's own function tried the extension:\n%s", file, logs)
		}

		job = f.job(`SELECT ST_Point(1, 2) AS g`)
		job.Spatial = SpatialExtension{File: file}
		_, err = r.Run(context.Background(), job)
		var qe *QueryError
		if !errors.As(err, &qe) || !strings.HasSuffix(qe.Message, spatialHint) || strings.Contains(qe.Message, dir) {
			t.Errorf("%s: ST_Point: err = %v, want the engine's error and the hint, with no folder", file, err)
		}
		if !strings.Contains(logs.String(), file+" cannot be loaded: ") {
			t.Errorf("%s: the log does not say the file could not be loaded:\n%s", file, logs)
		}
		if strings.Contains(logs.String(), "syntax error") || strings.Contains(logs.String(), "Parser Error") {
			t.Errorf("%s: the quote in the path broke the LOAD statement:\n%s", file, logs)
		}
	}
}

// What a statement may give ST_Transform and ST_SetCRS as a coordinate
// system: a code written in the statement, and nothing PROJ would open a
// file or a URL for.
func TestRefusedCRS(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, c := range []struct {
		sql     string
		refused bool
	}{
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:3857') FROM t", false},
		{"SELECT st_transform(g, 'epsg:4326', 'ESRI:102100', true) FROM t", false},
		{"SELECT ST_Transform(g, 'OGC:CRS84', 'EPSG:3857', always_xy := false) FROM t", true},
		{"SELECT ST_Transform(g::GEOMETRY('EPSG:4326'), 'EPSG:4326', 'EPSG:3857') FROM t", false},
		{"SELECT ST_Area(CAST(g AS GEOMETRY('OGC:CRS84'))) FROM t", false},

		// One code: the other would come from the geometry's type.
		{"SELECT ST_Transform(g, 'EPSG:3857') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:3857', true) FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:3857', NULL) FROM t", true},
		{"SELECT ST_Transform(g::GEOMETRY('EPSG:4326'), 'EPSG:3857') FROM t", true},
		// A type with something else than a code.
		{"SELECT ST_Transform(g::GEOMETRY('+init=/x:k'), 'EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT ST_Area(TRY_CAST(g AS GEOMETRY('PROJCRS[\"x\"]'))) FROM t", true},
		{"SELECT ST_Area(g), [g::GEOMETRY('{\"type\":\"GeographicCRS\"}')] FROM t", true},
		{"SELECT ST_Transform(ST_SetCRS(g, 'EPSG:4326'), 'EPSG:4326', 'EPSG:3857') FROM t", false},
		{"SELECT ST_Transform(ST_SetCRS(g, 'EPSG:4326'), 'EPSG:3857') FROM t", true},
		{"SELECT ST_Distance(ST_Point(1, 2), g), '+init=/etc/x:k' FROM t", false},

		{"SELECT ST_Transform(g, 'EPSG:4326', '+init=/etc/x:k') FROM t", true},
		{"SELECT ST_Transform(g, '+proj=longlat +datum=WGS84', 'EPSG:3857') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', '+proj=longlat +nadgrids=/etc/shadow') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', '/tmp/file') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'https://example.com/x') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'urn:ogc:def:crs:EPSG::3857') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', ' EPSG:3857') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:3857 +init=/x:k') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', '') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', crs) FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:' || code) FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', (SELECT crs FROM u)) FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', CAST('+init=/x:k' AS VARCHAR)) FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:3857', CAST('+init=/x:k' AS VARCHAR)) FROM t", true},
		{"SELECT ST_Transform(g, target_crs := '+init=/x:k', source_crs := 'EPSG:4326') FROM t", true},
		{"SELECT main.ST_TRANSFORM(g, 'EPSG:4326', '+init=/x:k') FROM t", true},
		// The geometry written before the name: the engine makes it the first
		// argument later, so the coordinate systems are one place further.
		{"SELECT g.ST_Transform('EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT g.ST_Transform('+init=/x:k', 'EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT g.ST_Transform('+init=/x:k', 'EPSG:4326', true) FROM t", true},
		{"SELECT c.s.ST_Transform('EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT t.main.ST_Transform('+init=/x:k', 'EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT main.ST_Transform(g, 'EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT t.main.ST_SetCRS('+init=/x:k'), ST_Area(g) FROM t", true},
		{"SELECT g.ST_SetCRS('+init=/x:k'), ST_Area(g) FROM t", true},
		{"SELECT ST_Transform(*COLUMNS(*), 'EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT ST_Transform(*COLUMNS(*), 'EPSG:4326', true) FROM t", true},
		{"SELECT ST_Transform(COLUMNS('g.*'), 'EPSG:4326', 'EPSG:3857') FROM t", true},
		{"SELECT list_transform(l, x -> ST_Transform(x, 'EPSG:4326', '+init=/x:k')) FROM t", true},
		{"SELECT list_transform(l, x -> ST_Transform(x, 'EPSG:4326', 'EPSG:3857')) FROM t", false},
		// A name on an argument: the engine may put it in another place than
		// the one it is written in.
		{"SELECT ST_Transform(source_crs := '+init=/x:k', target_crs := 'EPSG:3857', geom := 'EPSG:4326') FROM t", true},
		{"SELECT ST_Transform(geom := NULL, a := 'EPSG:4326', b := 'EPSG:3857') FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:3857', always_xy := true) FROM t", true},
		// A word before the colon that is not an authority.
		{"SELECT ST_Transform(g, 'EPSG:4326', 'defs:k') FROM t", true},
		{"SELECT ST_Transform(g, 'init:4326', 'EPSG:3857') FROM t", true},
		{"SELECT ST_Transform(g, 'IAU_2015:49900', 'EPSG:3857') FROM t", false},
		// Other ways to write the type.
		{"SELECT ST_Area(g::\"geometry\"('+init=/x:k')) FROM t", true},
		{"SELECT ST_Area(g), x::VARCHAR(10), y::DECIMAL(10, 2), 'a'::ENUM('a', 'b') FROM t", false},
		// With both codes there, what else is given must still be written out.
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:3857', flag) FROM t", true},
		{"SELECT ST_Transform(g, 'EPSG:4326', 'EPSG:3857', (SELECT x FROM u)) FROM t", true},
		{"SELECT ST_Area(ST_SetCRS(g, c)) FROM t", true},
		{"SELECT ST_Area(ST_SetCRS(g, 'EPSG:' || code)) FROM t", true},
		{"SELECT ST_Area(ST_SetCRS(g, '+init=/x:k')) FROM t", true},
		{"SELECT ST_Area(ST_SetCRS(g, 'EPSG:4326')) FROM t", false},
		{"SELECT ST_Transform(ST_SetCRS(g, '+init=/etc/x:k'), 'EPSG:4326') FROM t", true},
		{"WITH w AS (SELECT ST_SetCRS(g, c) AS g FROM t) SELECT ST_Transform(g, 'EPSG:4326') FROM w", true},
		{"SELECT id FROM t WHERE ST_X(ST_Transform(g, 'EPSG:4326', '+init=/x:k')) > 0", true},
	} {
		stmt, reason := parseStatement(context.Background(), conn, c.sql, false)
		if reason != "" {
			t.Errorf("%s: refused at the parse: %s", c.sql, reason)
			continue
		}
		if got := refusedCRS(stmt); (got != "") != c.refused {
			t.Errorf("refusedCRS(%s) = %q, want refused = %v", c.sql, got, c.refused)
		}
	}
}

// engineSpatial is exactly the ST_ functions an engine has with no extension
// loaded. One it has and the list does not would load the extension for a
// statement that ran without it; one the list has and the engine does not
// would leave a statement that needs the extension without it.
func TestEngineSpatialFunctions(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var got string
	if err := db.QueryRow(`SELECT string_agg(DISTINCT lower(function_name), ' ' ORDER BY lower(function_name)) FROM duckdb_functions() WHERE function_name ILIKE 'st\_%' ESCAPE '\'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(engineSpatial))
	for n := range engineSpatial {
		names = append(names, n)
	}
	slices.Sort(names)
	if want := strings.Join(names, " "); got != want {
		t.Errorf("the engine's ST_ functions:\n got %s\nwant %s", got, want)
	}
}

// The worker refuses a coordinate system that is not a code, and before it
// loads anything: the file here is not there, so a load tried first would
// fail and the statement would go on to the engine's error.
func TestRun_spatialCoordinateSystemRefusedBeforeTheLoad(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	logs := captureLog(t)
	for _, sqlText := range []string{
		`SELECT ST_Transform(ST_Point(1, 2), 'EPSG:4326', '+init=/x:k')`,
		`SELECT g.ST_Transform('+init=/x:k', 'EPSG:4326', true) FROM (SELECT ST_Point(1, 2) AS g)`,
	} {
		job := f.job(sqlText)
		job.Spatial = SpatialExtension{File: filepath.Join(t.TempDir(), "missing.duckdb_extension")}
		_, err := r.Run(context.Background(), job)
		var re *RefusedError
		if !errors.As(err, &re) || !strings.Contains(strings.ToLower(err.Error()), "st_transform") {
			t.Errorf("%s: err = %v, want a refusal that names ST_Transform", sqlText, err)
		}
	}
	if strings.Contains(logs.String(), "cannot be loaded") {
		t.Errorf("the extension was tried before the refusal:\n%s", logs)
	}
}
