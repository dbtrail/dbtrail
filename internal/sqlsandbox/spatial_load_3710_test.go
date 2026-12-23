//go:build spatial_load

package sqlsandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
)

// installSpatial downloads DuckDB's spatial extension for the linked engine
// into a new folder (from extensions.duckdb.org, about 28 MB), and returns
// what duckdbext.Probe says about it, the answer doctor prints and the
// console hands the worker.
func installSpatial(t *testing.T) duckdbext.Result {
	t.Helper()
	base := t.TempDir()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("SET extension_directory = '" + base + "'; INSTALL spatial"); err != nil {
		t.Fatalf("INSTALL spatial into %s: %v", base, err)
	}
	t.Setenv(duckdbext.DirEnv, base)
	r := duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify()})
	if r.State != duckdbext.StateFound {
		t.Fatalf("the probe does not find the file DuckDB just installed: %s", r.Summary())
	}
	return r
}

// The worker loads the real extension file, the one the probe found, for a
// statement that calls an ST_ function, and only for that one; and with the
// extension loaded the statement still reads nothing outside the copy. Run
// on linux/amd64 and linux/arm64 by CI (-tags spatial_load).
func TestRun_loadsTheRealSpatialExtension(t *testing.T) {
	probe := installSpatial(t)
	t.Logf("%s/%s: %s", runtime.GOOS, runtime.GOARCH, probe.Summary())
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	with := func(sqlText string) Job {
		job := f.job(sqlText)
		job.Spatial = SpatialExtension{File: probe.Path}
		return job
	}

	// The extension's functions, and a type only it has.
	res, err := r.Run(context.Background(), with(`SELECT
		ST_Contains(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(1, 1)) AS inside,
		ST_Distance(ST_Point(0, 0), ST_Point(3, 4)) AS d,
		ST_AsText(ST_Point(1, 2)) AS t,
		typeof(NULL::POINT_2D) AS ty,
		ST_Point(0, 0) AS g`))
	if err != nil {
		t.Fatalf("a statement with the extension's functions: %v", err)
	}
	row := res.Rows[0]
	if row[0] != true || row[2] != "POINT (1 2)" || row[3] != "POINT_2D" {
		t.Errorf("row = %#v", row)
	}
	if d, _ := row[1].(interface{ String() string }); d == nil || !strings.HasPrefix(d.String(), "5") {
		t.Errorf("ST_Distance = %#v, want 5", row[1])
	}
	// A geometry the extension made is a GEOMETRY cell, as the engine's own.
	if res.Columns[4].Type != "GEOMETRY" || row[4] != "0x010100000000000000000000000000000000000000" {
		t.Errorf("g = %s %#v", res.Columns[4].Type, row[4])
	}

	// A spatial column as the copy holds it for MySQL, 4 bytes of SRID and
	// then WKB: POINT(-74 4) in SRID 4326, read the way docs/console.md says.
	res, err = r.Run(context.Background(), with(`SELECT ST_AsText(ST_GeomFromWKB(from_hex(substr(hex(g), 9)))) AS t, ST_X(ST_GeomFromWKB(from_hex(substr(hex(g), 9)))) AS x,
		ST_Contains(ST_GeomFromText('POLYGON((-75 3, -73 3, -73 5, -75 5, -75 3))'), ST_GeomFromWKB(from_hex(substr(hex(g), 9)))) AS inside
		FROM (SELECT from_hex('E6100000010100000000000000008052C00000000000001040') AS g)`))
	if err != nil || res.Rows[0][0] != "POINT (-74 4)" || res.Rows[0][2] != true {
		t.Errorf("MySQL's bytes read as the docs say: %v, %v", res.Rows, err)
	}

	// No ST_ call: the extension is not loaded, so its type is not there.
	_, err = r.Run(context.Background(), with(`SELECT typeof(NULL::POINT_2D) AS ty`))
	var qe *QueryError
	if !errors.As(err, &qe) || !strings.Contains(qe.Message, "POINT_2D") || strings.Contains(qe.Message, spatialHint) {
		t.Errorf("a statement with no ST_ call: err = %v, want the engine's error about the type, with no hint", err)
	}

	// With the extension loaded, the copy is still all a statement reads.
	// The files are written by an engine of the test's own, which has the
	// extension and no restrictions.
	outside := t.TempDir()
	inside := filepath.Join(f.baselineRoot, "maps")
	if err := os.MkdirAll(inside, 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("LOAD '" + probe.Path + "'"); err != nil {
		t.Fatalf("load the extension in the test's own engine: %v", err)
	}
	for _, dir := range []string{outside, inside} {
		if _, err := db.Exec("COPY (SELECT 7 AS n, ST_Point(1, 2) AS g) TO '" + filepath.Join(dir, "x.gpkg") + "' WITH (FORMAT GDAL, DRIVER 'GPKG')"); err != nil {
			t.Fatalf("write %s/x.gpkg: %v", dir, err)
		}
	}
	if _, err := db.Exec("COPY (SELECT 7 AS n) TO '" + filepath.Join(outside, "x.parquet") + "' (FORMAT PARQUET)"); err != nil {
		t.Fatalf("write x.parquet: %v", err)
	}
	if _, err := db.Exec("COPY (SELECT 7 AS n, ST_Point(1, 2) AS g) TO '" + filepath.Join(outside, "x.geojson") + "' WITH (FORMAT GDAL, DRIVER 'GeoJSON')"); err != nil {
		t.Fatalf("write x.geojson: %v", err)
	}
	const loaded = " WHERE ST_Point(1, 2) IS NOT NULL"
	// Inside the copy's folders a file is read, as a Parquet file there is.
	res, err = r.Run(context.Background(), with(`SELECT n FROM '`+filepath.Join(inside, "x.gpkg")+`'`+loaded))
	if err != nil || len(res.Rows) != 1 {
		t.Errorf("a map file inside the copy: %v, %v", res.Rows, err)
	}
	// Outside them nothing is, and each is refused for being outside, not for
	// a file that is not there: the engine's own reader, the extension's
	// reader (GDAL) and its /vsi paths. A .geojson is not a file the
	// extension reads from a FROM, so the engine takes it for a table.
	for _, c := range []struct{ sql, want string }{
		{`SELECT n FROM '` + filepath.Join(outside, "x.gpkg") + `'` + loaded, "Could not open GDAL dataset"},
		{`SELECT count(*) FROM read_parquet('` + filepath.Join(outside, "x.parquet") + `')` + loaded, "file system operations are disabled by configuration"},
		{`SELECT n FROM '` + filepath.Join(outside, "x.geojson") + `'` + loaded, "does not exist"},
		{`SELECT n FROM '/vsizip/` + filepath.Join(outside, "x.zip") + `/x.gpkg'` + loaded, "External access is disabled"},
		{`SELECT n FROM '/vsicurl/http://127.0.0.1:9/x.gpkg'` + loaded, "External access is disabled"},
	} {
		res, err := r.Run(context.Background(), with(c.sql))
		if !errors.As(err, &qe) || !strings.Contains(qe.Message, c.want) {
			t.Errorf("%s: read a file outside the copy: rows %v, err %v, want %q", c.sql, res.Rows, err, c.want)
		}
	}
	// The extension's table functions are refused by name, wherever they
	// would read: a reader of its own (GDAL), its drivers, its /vsi paths.
	for _, sqlText := range []string{
		`SELECT count(*) FROM ST_Read('` + filepath.Join(inside, "x.gpkg") + `')` + loaded,
		`SELECT count(*) FROM ST_Read('/vsicurl/http://127.0.0.1/x')` + loaded,
		`SELECT count(*) FROM ST_ReadSHP('` + filepath.Join(inside, "x.shp") + `')` + loaded,
		`SELECT count(*) FROM ST_ReadOSM('` + filepath.Join(inside, "x.osm.pbf") + `')` + loaded,
		`SELECT count(*) FROM ST_Read_Meta('` + filepath.Join(inside, "x.gpkg") + `')` + loaded,
		`SELECT count(*) FROM shapefile_meta('` + filepath.Join(inside, "x.shp") + `')` + loaded,
		`SELECT count(*) FROM ST_Drivers()` + loaded,
		`SELECT count(*) FROM ST_GeneratePoints({min_x: 0, min_y: 0, max_x: 1, max_y: 1}::BOX_2D, 3)` + loaded,
		`SELECT count(*) FROM rtree_index_dump('i')` + loaded,
	} {
		_, err := r.Run(context.Background(), with(sqlText))
		var refused *RefusedError
		if !errors.As(err, &refused) || !strings.Contains(refused.Reason, "is not allowed here") {
			t.Errorf("%s: err = %v, want the table function refused", sqlText, err)
		}
	}
}

// PROJ opens files on its own: a coordinate system that names one is refused
// before the extension is loaded, and a code is answered. The file here is
// one PROJ reads (its init format), outside the copy.
func TestRun_spatialCoordinateSystemCannotNameAFile(t *testing.T) {
	probe := installSpatial(t)
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	initFile := filepath.Join(t.TempDir(), "defs")
	if err := os.WriteFile(initFile, []byte("<k> +proj=utm +zone=18 +datum=WGS84 <>\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(sqlText string) (Result, error) {
		job := f.job(sqlText)
		job.Spatial = SpatialExtension{File: probe.Path}
		return r.Run(context.Background(), job)
	}
	res, err := run(`SELECT ST_AsText(ST_Transform(ST_Point(-74, 4), 'EPSG:4326', 'EPSG:3857', true)) AS t`)
	if err != nil || !strings.HasPrefix(res.Rows[0][0].(string), "POINT (-8237642.3") {
		t.Errorf("a transform between two codes: %v, %v", res.Rows, err)
	}
	for _, sqlText := range []string{
		`SELECT ST_AsText(ST_Transform(ST_Point(-74, 4), 'EPSG:4326', '+init=` + initFile + `:k'))`,
		`SELECT ST_AsText(ST_Transform(ST_Point(-74, 4), 'EPSG:4326', '+init=` + initFile + `:missing'))`,
		`SELECT ST_AsText(ST_Transform(ST_SetCRS(ST_Point(-74, 4), '+init=` + initFile + `:k'), 'EPSG:4326'))`,
		`SELECT ST_AsText(ST_Transform(ST_Point(-74, 4), 'EPSG:4326', '+proj=longlat +ellps=WGS84 +nadgrids=` + initFile + `'))`,
		// The coordinate system on the geometry's type, which the form with
		// one code would read.
		`SELECT ST_AsText(ST_Transform(ST_Point(-74, 4)::GEOMETRY('+init=` + initFile + `:k'), 'EPSG:4326', 'EPSG:3857'))`,
		`SELECT ST_AsText(ST_Transform(ST_Point(-74, 4)::GEOMETRY('EPSG:4326'), 'EPSG:3857'))`,
	} {
		res, err := run(sqlText)
		var refused *RefusedError
		if !errors.As(err, &refused) || !strings.Contains(refused.Reason, "coordinate system") {
			t.Errorf("%s: rows %v, err %v, want the statement refused", sqlText, res.Rows, err)
		}
	}
}

// The extension's functions that take text are the ones looked at: the two
// that take a coordinate system (crsFunctions) and seven that take a format
// or a geometry as text and open nothing. A version that adds one fails
// here until it is looked at.
func TestSpatialTextParametersAreKnown(t *testing.T) {
	probe := installSpatial(t)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("LOAD '" + probe.Path + "'"); err != nil {
		t.Fatal(err)
	}
	list := func(where string) string {
		var out sql.NullString
		if err := db.QueryRow("SELECT string_agg(DISTINCT lower(function_name), ' ' ORDER BY lower(function_name)) FROM duckdb_functions() WHERE function_type NOT LIKE 'table%' AND function_type <> 'pragma' AND " + where).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out.String
	}
	if got := list("lower(parameters::VARCHAR) SIMILAR TO '.*(crs|srs|srid|proj).*'"); got != "st_setcrs st_transform" {
		t.Errorf("functions with a coordinate system parameter: %q; crsFunctions has %v", got, crsFunctions)
	}
	const known = "st_asmvt st_buffer st_geomfromgeojson st_geomfromhexewkb st_geomfromhexwkb st_geomfromtext st_makevalid st_setcrs st_transform"
	if got := list("function_name ILIKE 'st\\_%' ESCAPE '\\' AND list_contains(parameter_types, 'VARCHAR')"); got != known {
		t.Errorf("ST_ functions with a text parameter:\n got %s\nwant %s", got, known)
	}
	// And none of the extension's functions outside the ST_ names, which
	// callsSpatial would not load it for, takes text.
	if got := list("lower(function_name) LIKE '%proj%' AND list_contains(parameter_types, 'VARCHAR')"); got != "" {
		t.Errorf("PROJ functions with a text parameter: %q", got)
	}
	// What the extension adds outside the ST_ names is known by name: a
	// statement that calls an ST_ function may call these too.
	plain, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	engine := map[string]bool{}
	rows, err := plain.Query("SELECT DISTINCT lower(function_name) FROM duckdb_functions()")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		engine[n] = true
	}
	var added []string
	for _, n := range strings.Fields(list("function_name NOT ILIKE 'st\\_%' ESCAPE '\\'")) {
		if !engine[n] {
			added = append(added, n)
		}
	}
	if got := strings.Join(added, " "); got != "duckdb_proj_compiled_version duckdb_proj_version" {
		t.Errorf("functions the extension adds outside the ST_ names: %q", got)
	}
}

// Every table function the extension adds is one a statement may not call:
// a version of the extension that adds one is refused by name until it is
// looked at, as a table function a new engine adds is
// (TestTableFunctionsAreAllClassified).
func TestSpatialTableFunctionsAreRefused(t *testing.T) {
	probe := installSpatial(t)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	names := func() map[string]bool {
		rows, err := db.Query("SELECT DISTINCT lower(function_name) FROM duckdb_functions() WHERE function_type LIKE 'table%' OR function_type = 'pragma'")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]bool{}
		for rows.Next() {
			var n string
			if err := rows.Scan(&n); err != nil {
				t.Fatal(err)
			}
			out[n] = true
		}
		return out
	}
	before := names()
	if _, err := db.Exec("LOAD '" + probe.Path + "'"); err != nil {
		t.Fatal(err)
	}
	added := 0
	for n := range names() {
		if before[n] {
			continue
		}
		added++
		if tableFunctionAllowed(n) {
			t.Errorf("the spatial extension's table function %s is on the allowed list", n)
		}
	}
	if added == 0 {
		t.Error("the extension added no table function: the comparison is not looking at the right thing (it added 10 on DuckDB 1.5.6)")
	}
}

// The predicates the routing port writes as macros (#3711), with the real
// extension: MySQL 8's 0, 1 and NULL (the integration test in consoleapp asks
// a real one), and a refusal where the two may differ.
func TestRun_spatialPredicateMacros(t *testing.T) {
	probe := installSpatial(t)
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	const (
		square = "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))"
		holed  = "POLYGON((0 0, 9 0, 9 9, 0 9, 0 0), (3 3, 3 6, 6 6, 6 3, 3 3))"
		multi  = "MULTIPOLYGON(((0 0, 1 0, 1 1, 0 1, 0 0)), ((5 5, 6 5, 6 6, 5 6, 5 5)))"
		half   = "POLYGON((0.5 0.5, 4 0, 4 4, 0 4, 0.5 0.5))"
		bowtie = "POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))"
		no     = "refused"
	)
	for _, c := range []struct {
		area, point          string
		contains, intersects string
	}{
		{square, "POINT(1 1)", "true", "true"},
		{square, "POINT(1.5 1.25)", "true", "true"},
		{square, "POINT(5 1)", "false", "false"},
		{square, "POINT(4 2)", "false", "true"}, // on a side
		{square, "POINT(0 0)", "false", "true"}, // on a corner
		{square, "POINT(4 2.5)", no, no},        // on a side, not whole numbers
		{square, "POINT(4.00000001 2)", no, no}, // beside one
		{square, "POINT(3.999999 2)", "true", "true"},
		{holed, "POINT(1 1)", "true", "true"},
		{holed, "POINT(4 4)", "false", "false"},
		{holed, "POINT(3 4)", "false", "true"},
		{holed, "POINT(3 4.5)", no, no},
		{multi, "POINT(5.5 5.5)", "true", "true"},
		{multi, "POINT(3 3)", "false", "false"},
		{multi, "POINT(5 5)", "false", "true"},
		{half, "POINT(2 2)", "true", "true"},
		{half, "POINT(4 2)", no, no}, // the point is whole, the polygon is not
		{bowtie, "POINT(1 2)", no, no},
		{"POLYGON((0 0, 0.00000001 0, 4 0, 4 4, 0 0))", "POINT(3 1)", no, no}, // a side too short
		{"POLYGON((0 0, 200000000 0, 200000000 4, 0 0))", "POINT(3 1)", no, no},
		{square, "POINT(200000000 1)", no, no},
		{"POLYGON((0 0, 24000000 0, 24000000 24000000, 0 0))", "POINT(20000000.5 1.5)", "true", "true"},
		{"POLYGON((0 0, 26000000 0, 26000000 4, 0 0))", "POINT(3 1)", no, no},
		{square, "POINT(24000000 1)", "false", "false"},
		{square, "POINT(1 -26000000)", no, no},
		// Whole numbers of seven digits, which the port does not send on.
		{"POLYGON((0 0, 4000000 0, 4000000 4, 0 4, 0 0))", "POINT(4000000 2)", no, no},
		{"POLYGON((0 0, 400000 0, 400000 4, 0 4, 0 0))", "POINT(400000 2)", "false", "true"},
		// A side of 0.01, long enough by itself and not for a polygon this wide.
		{"POLYGON((0 0, 1000000 0, 1000000 1000000, 0.01 1000000, 0 1000000, 0 0))", "POINT(500000 1.5)", no, no},
		{"POLYGON((0 0, 1000000 0, 1000000 1000000, 1 1000000, 0 1000000, 0 0))", "POINT(500000 1.5)", "true", "true"},
		{square, square, no, no},
		{"POINT(1 1)", "POINT(1 1)", no, no},
		{"LINESTRING(0 0, 4 4)", "POINT(1 1)", no, no},
		{square, "LINESTRING(1 1, 2 2)", no, no},
		{"GEOMETRYCOLLECTION EMPTY", "POINT(1 1)", no, no},
		{"GEOMETRYCOLLECTION(POLYGON((0 0, 4 0, 4 4, 0 4, 0 0)))", "POINT(1 1)", no, no},
		{"", "POINT(1 1)", "<nil>", "<nil>"},
		{square, "", "<nil>", "<nil>"},
	} {
		geom := func(wkt string) string {
			if wkt == "" {
				return "NULL::BLOB"
			}
			return srid0(wkt)
		}
		// Read from rows, as a table's are, and not from constants, whose
		// distance the engine works out from their extents.
		from := " FROM (VALUES (1, " + geom(c.area) + ", " + geom(c.point) + "), (2, NULL, NULL)) v(i, a, p) ORDER BY i"
		for _, call := range []struct{ expr, want string }{
			{"_bintrail_st_contains(a, p)", c.contains},
			{"_bintrail_st_within(p, a)", c.contains},
			{"_bintrail_st_intersects(a, p)", c.intersects},
			{"_bintrail_st_intersects(p, a)", c.intersects},
		} {
			got := ""
			res, err := r.Run(context.Background(), spatialMacroJob(f, "SELECT "+call.expr+" AS v"+from, probe.Path))
			switch {
			case err == nil:
				got = spatialCell(res.Rows[0][0])
			case strings.Contains(err.Error(), SpatialRefusal):
				got = no
			default:
				got = err.Error()
			}
			if got != call.want {
				t.Errorf("%.24s of %s and %s = %s, want %s", call.expr, c.area, c.point, got, call.want)
			}
		}
	}
	// Another SRID on either side, and rows: a NULL is not a refusal of the
	// others, and a condition keeps the rows MySQL keeps.
	_, err := r.Run(context.Background(), spatialMacroJob(f, "SELECT _bintrail_st_contains("+mysqlGeom("E6100000", square)+", "+srid0("POINT(9 9)")+")", probe.Path))
	if err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
		t.Errorf("a polygon in SRID 4326: %v, want the refusal", err)
	}
	res, err := r.Run(context.Background(), spatialMacroJob(f, "SELECT i FROM (VALUES (1, "+srid0("POINT(1 1)")+"), (2, NULL::BLOB), (3, "+srid0("POINT(4 1)")+"), (4, "+srid0("POINT(9.5 1)")+")) v(i, g) WHERE _bintrail_st_contains("+srid0(square)+", g)", probe.Path))
	if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != int64(1) && fmt.Sprint(res.Rows[0][0]) != "1" {
		t.Errorf("rows with a NULL: %v, %v; want the first alone", res.Rows, err)
	}
	// Each predicate is two conditions and the engine may run either first.
	// The second one alone refuses what the first does: with values it would
	// otherwise say FALSE for, a point on a side in another SRID and a polygon
	// that crosses itself.
	for _, c := range [][2]string{
		{srid0(square), mysqlGeom("E6100000", "POINT(0 2)")},
		{mysqlGeom("E6100000", square), srid0("POINT(0 2)")},
		{srid0(bowtie), srid0("POINT(4 4)")},
		{srid0(square), srid0("POINT(200000000 2)")},
	} {
		for _, call := range []string{"_bintrail_st_inside(a, p)", "_bintrail_st_meet(a, p)", "_bintrail_st_meet(p, a)", "_bintrail_st_contains(a, p)", "_bintrail_st_within(p, a)", "_bintrail_st_intersects(a, p)"} {
			// The macros are made for a statement that calls a predicate.
			sqlText := "SELECT i FROM (SELECT i, " + c[0] + " AS a, " + c[1] + " AS p FROM range(3) r(i)) WHERE " + call + " UNION ALL SELECT 9 WHERE _bintrail_st_contains(NULL::BLOB, NULL::BLOB)"
			if _, err := r.Run(context.Background(), spatialMacroJob(f, sqlText, probe.Path)); err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
				t.Errorf("WHERE %s over %.60s and %.60s: %v, want the refusal", call, c[0], c[1], err)
			}
		}
	}
	// In a join each side is still checked, an empty geometry too, which is
	// near nothing.
	for _, bad := range []string{srid0("GEOMETRYCOLLECTION EMPTY"), srid0(bowtie), mysqlGeom("E6100000", square)} {
		_, err := r.Run(context.Background(), spatialMacroJob(f, "SELECT z.i, count(*) FROM (VALUES (1, "+srid0(square)+"), (2, "+bad+")) z(i, g) JOIN (SELECT i, "+srid0("POINT(1 1)")+" AS g FROM range(5000) r(i)) p ON _bintrail_st_contains(z.g, p.g) GROUP BY z.i", probe.Path))
		if err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
			t.Errorf("a join over %s: %v, want the refusal", bad, err)
		}
	}
	// A function of the extension a client of the port names itself is not
	// there, with the file at hand and in a statement that loads it for
	// nothing else.
	for _, sqlText := range []string{"SELECT ST_Area('" + square + "'::GEOMETRY)", "SELECT _bintrail_st_x(" + srid0("POINT(1 1)") + "), ST_Area('" + square + "'::GEOMETRY)"} {
		var qe *QueryError
		if _, err := r.Run(context.Background(), spatialMacroJob(f, sqlText, probe.Path)); !errors.As(err, &qe) || !strings.Contains(qe.Message, `"st_area" is not in the catalog`) {
			t.Errorf("%s on the port: %v, want no such function", sqlText, err)
		}
	}
}

// The routing port's worker answers statement after statement in one process:
// one that loads the extension leaves nothing of it to the next.
func TestRun_spatialPredicatesInOneWorker(t *testing.T) {
	probe := installSpatial(t)
	f := newCopyFixture(t)
	r := newReuseRunner(t, Config{MaxInFlight: 1})
	const square = "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))"
	_, first := mustRun(t, r, f.job("SELECT 1"))
	for point, want := range map[string]string{"POINT(1 1)": "true", "POINT(5 1)": "false"} {
		res, pid := mustRun(t, r, spatialMacroJob(f, "SELECT _bintrail_st_contains("+srid0(square)+", "+srid0(point)+")", probe.Path))
		if got := spatialCell(res.Rows[0][0]); got != want || pid != first {
			t.Errorf("%s: %s in worker %d, want %s in %d", point, got, pid, want, first)
		}
	}
	for _, sqlText := range []string{"SELECT ST_Area('" + square + "'::GEOMETRY)", "SELECT _bintrail_st_contains(NULL::BLOB, NULL::BLOB)"} {
		job := spatialMacroJob(f, sqlText, probe.Path)
		job.Session.MySQLSpatial = false
		var qe *QueryError
		if _, err := r.Run(context.Background(), job); !errors.As(err, &qe) || !strings.Contains(strings.ToLower(qe.Message), "exist") && !strings.Contains(qe.Message, "not in the catalog") {
			t.Errorf("%s from a client, after them: %v, want no such function", sqlText, err)
		}
	}
	if _, pid := mustRun(t, r, f.job("SELECT 1")); pid != first {
		t.Errorf("worker %d at the end, want %d: they did not share a process", pid, first)
	}
}
