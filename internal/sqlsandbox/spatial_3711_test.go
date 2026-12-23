package sqlsandbox

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
)

// mysqlGeom is a geometry as MySQL stores it, in SQL: the SRID, then WKB.
func mysqlGeom(srid, wkt string) string {
	return "from_hex('" + srid + "' || hex(ST_AsWKB('" + wkt + "'::GEOMETRY)))"
}

func srid0(wkt string) string { return mysqlGeom("00000000", wkt) }

// spatialMacroJob is a statement as the routing port sends it.
func spatialMacroJob(f copyFixture, sqlText, file string) Job {
	job := f.job(sqlText)
	job.Session = Session{MySQLClock: true, MySQLText: true, StrictStar: true, MySQLSpatial: true}
	job.Spatial = SpatialExtension{File: file}
	return job
}

func spatialCell(v any) string {
	if n, ok := v.(interface{ Float64() (float64, error) }); ok {
		d, err := n.Float64()
		if err != nil {
			return err.Error()
		}
		return fmt.Sprintf("%016x", math.Float64bits(d))
	}
	return fmt.Sprint(v)
}

// The macros that need no extension (#3711): the text, the coordinates and
// the distance of two points, as MySQL 8 answers them (the integration test in
// consoleapp asks a real one), and a refusal for every other value.
func TestSpatialMacros_withoutTheExtension(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	run := func(expr string) (string, error) {
		res, err := r.Run(context.Background(), spatialMacroJob(f, "SELECT "+expr+" AS v", ""))
		if err != nil {
			return "", err
		}
		return spatialCell(res.Rows[0][0]), nil
	}
	point := func(x, y string) string { return "000000000101000000" + x + y }
	bits := func(d float64) string { return fmt.Sprintf("%016x", math.Float64bits(d)) }
	for expr, want := range map[string]string{
		"_bintrail_st_astext(" + srid0("POINT(1 2)") + ")":                                                                            "POINT(1 2)",
		"_bintrail_st_astext(" + srid0("POINT(-0.1 123456789012345)") + ")":                                                           "POINT(-0.1 123456789012345)",
		"_bintrail_st_astext(" + srid0("POINT(0.0001 0.30000000000000004)") + ")":                                                     "POINT(0.0001 0.30000000000000004)",
		"_bintrail_st_astext(" + srid0("LINESTRING(0 0, 1 1)") + ")":                                                                  "LINESTRING(0 0,1 1)",
		"_bintrail_st_astext(" + srid0("POLYGON((0 0, 4 0, 4 4, 0 0), (1 1, 2 1, 2 2, 1 1))") + ")":                                   "POLYGON((0 0,4 0,4 4,0 0),(1 1,2 1,2 2,1 1))",
		"_bintrail_st_astext(" + srid0("GEOMETRYCOLLECTION EMPTY") + ")":                                                              "GEOMETRYCOLLECTION EMPTY",
		"_bintrail_st_astext(" + srid0("GEOMETRYCOLLECTION(POINT(1 2), GEOMETRYCOLLECTION(POINT(3 4)))") + ")":                        "GEOMETRYCOLLECTION(POINT(1 2),GEOMETRYCOLLECTION(POINT(3 4)))",
		"_bintrail_st_astext(" + srid0("GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY, MULTILINESTRING((0 0, 1 1), (2 2, 3 3)))") + ")": "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY,MULTILINESTRING((0 0,1 1),(2 2,3 3)))",
		// The square of the difference is 0 to a DOUBLE, on MySQL too.
		"_bintrail_st_distance(" + srid0("POINT(0 0)") + ", " + srid0("POINT(1e-170 0)") + ")": bits(0),
		"_bintrail_st_astext(NULL::BLOB)":                                                 "<nil>",
		"_bintrail_st_x(" + srid0("POINT(0.1 1e300)") + ")":                               bits(0.1),
		"_bintrail_st_y(" + srid0("POINT(0.1 1e300)") + ")":                               bits(1e300),
		"_bintrail_st_x(" + srid0("POINT(-0 5e-324)") + ")":                               bits(math.Copysign(0, -1)),
		"_bintrail_st_y(" + srid0("POINT(-0 5e-324)") + ")":                               bits(5e-324),
		"_bintrail_st_x(NULL::BLOB)":                                                      "<nil>",
		"_bintrail_st_distance(" + srid0("POINT(0 0)") + ", " + srid0("POINT(3 4)") + ")": bits(5),
		"_bintrail_st_distance(" + srid0("POINT(1 1)") + ", " + srid0("POINT(1 1)") + ")": bits(0),
		"_bintrail_st_distance(" + srid0("POINT(1 1)") + ", NULL::BLOB)":                  "<nil>",
	} {
		if got, err := run(expr); err != nil || got != want {
			t.Errorf("%s = %s, %v; want %s", expr, got, err, want)
		}
	}
	for _, expr := range []string{
		// Another SRID, declared or not, whatever the function and the side.
		"_bintrail_st_astext(" + mysqlGeom("E6100000", "POINT(1 2)") + ")",
		"_bintrail_st_x(" + mysqlGeom("E6100000", "POINT(1 2)") + ")",
		"_bintrail_st_y(" + mysqlGeom("01000000", "POINT(1 2)") + ")",
		"_bintrail_st_distance(" + srid0("POINT(1 2)") + ", " + mysqlGeom("E6100000", "POINT(1 2)") + ")",
		// Numbers MySQL prints otherwise, and MULTIPOINT.
		"_bintrail_st_astext(" + srid0("POINT(0.00001 1)") + ")",
		"_bintrail_st_astext(" + srid0("POINT(1e300 1)") + ")",
		"_bintrail_st_astext(" + srid0("POINT(1 -1000000000000000)") + ")",
		"_bintrail_st_astext(" + srid0("MULTIPOINT(1 1, 2 2)") + ")",
		"_bintrail_st_astext(" + srid0("GEOMETRYCOLLECTION(MULTIPOINT(1 1, 2 2))") + ")",
		// Bytes MySQL stores (NaN, infinity: its ST_AsText is NULL and its
		// ST_X and ST_Y fail, on either coordinate) and bytes it does not.
		"_bintrail_st_astext(from_hex('" + point("000000000000F87F", "000000000000F87F") + "'))",
		"_bintrail_st_x(from_hex('" + point("000000000000F87F", "000000000000F87F") + "'))",
		"_bintrail_st_x(from_hex('" + point("000000000000F03F", "000000000000F87F") + "'))",
		"_bintrail_st_y(from_hex('" + point("000000000000F07F", "000000000000F03F") + "'))",
		"_bintrail_st_y(from_hex('" + point("000000000000F03F", "000000000000F0FF") + "'))",
		"_bintrail_st_distance(" + srid0("POINT(3 4)") + ", from_hex('" + point("000000000000F87F", "000000000000F03F") + "'))",
		"_bintrail_st_astext(from_hex('00000000010700000001000000" + point("000000000000F87F", "000000000000F87F")[8:] + "'))",
		"_bintrail_st_astext(" + srid0("LINESTRING EMPTY") + ")",
		"_bintrail_st_astext(" + srid0("POLYGON EMPTY") + ")",
		"_bintrail_st_astext(" + srid0("GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY, LINESTRING EMPTY)") + ")",
		"_bintrail_st_astext(" + srid0("POINT Z(1 2 3)") + ")",
		"_bintrail_st_astext(" + srid0("LINESTRING M(1 2 3, 4 5 6)") + ")",
		"_bintrail_st_astext(" + srid0("GEOMETRYCOLLECTION ZM(POINT ZM(1 2 3 4))") + ")",
		// Not a point: an error on MySQL.
		"_bintrail_st_x(" + srid0("LINESTRING(0 0, 1 1)") + ")",
		"_bintrail_st_y(" + srid0("GEOMETRYCOLLECTION EMPTY") + ")",
		// A distance to a line, and one too large.
		"_bintrail_st_distance(" + srid0("LINESTRING(0 0, 1 1)") + ", " + srid0("POINT(3 4)") + ")",
		"_bintrail_st_distance(" + srid0("POINT(1e200 0)") + ", " + srid0("POINT(-1e200 0)") + ")",
		// Not a geometry.
		"_bintrail_st_astext(''::BLOB)",
		"_bintrail_st_astext(from_hex('0000'))",
		"_bintrail_st_x(from_hex('0000'))",
		"_bintrail_st_astext(from_hex('00000000'))",
		"_bintrail_st_distance(from_hex('000000'), " + srid0("POINT(3 4)") + ")",
	} {
		if got, err := run(expr); err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
			t.Errorf("%s = %s, %v; want the spatial refusal", expr, got, err)
		}
	}
	// A row in another SRID refuses the whole statement.
	_, err := r.Run(context.Background(), spatialMacroJob(f, "SELECT _bintrail_st_astext(g) FROM (VALUES ("+srid0("POINT(1 2)")+"), ("+mysqlGeom("E6100000", "POINT(1 2)")+")) v(g)", ""))
	if err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
		t.Errorf("rows in two SRIDs: %v, want the refusal", err)
	}
	// Without the extension a predicate fails: the port asks first
	// (SpatialUnready), and this is what is left when the file does not load.
	bad := t.TempDir() + "/spatial.duckdb_extension"
	_, err = r.Run(context.Background(), spatialMacroJob(f, "SELECT _bintrail_st_contains("+srid0("POLYGON((0 0, 4 0, 4 4, 0 0))")+", "+srid0("POINT(1 2)")+")", bad))
	var qe *QueryError
	if !errors.As(err, &qe) || strings.Contains(qe.Message, SpatialRefusal) {
		t.Errorf("a predicate with a file that does not load: %v, want the engine's error", err)
	}
	// Not under Session.MySQLSpatial, the macros are not there.
	job := spatialMacroJob(f, "SELECT _bintrail_st_x("+srid0("POINT(1 2)")+")", "")
	job.Session.MySQLSpatial = false
	if _, err := r.Run(context.Background(), job); !errors.As(err, &qe) {
		t.Errorf("the macros without MySQLSpatial: %v", err)
	}
}

// Which statement the extension is loaded for.
func TestWantsSpatial(t *testing.T) {
	st := map[string]any{"function_name": "ST_Area"}
	for _, c := range []struct {
		name string
		job  wireJob
		stmt any
		want bool
	}{
		{"the copy's dialect, an extension function", wireJob{SQL: "SELECT ST_Area(g)"}, st, true},
		{"the copy's dialect, none", wireJob{SQL: "SELECT 1"}, nil, false},
		{"the port, an extension function", wireJob{MySQLClock: true, SQL: "SELECT ST_Area(g)"}, st, false},
		{"the port, a macro nobody vouched for", wireJob{MySQLClock: true, SQL: "SELECT _bintrail_st_contains(a, b)"}, nil, false},
		{"the port, a predicate", wireJob{MySQLClock: true, MySQLSpatial: true, SQL: "SELECT _bintrail_st_contains(a, b)"}, nil, true},
		{"the port, values alone", wireJob{MySQLClock: true, MySQLSpatial: true, SQL: "SELECT _bintrail_st_x(a), _bintrail_st_distance(a, b)"}, nil, false},
	} {
		if got := wantsSpatial(c.job, c.stmt); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}
