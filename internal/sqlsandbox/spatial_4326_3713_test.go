package sqlsandbox

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// ST_Distance of two points in SRID 4326 on the copy (#3713): MySQL's own
// answers, read from 8.4.13 and 9.7.4, which agree; over SRID 0 what it gave
// before; and a refusal for everything else.
func TestSpatialMacros_distance4326(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	run := func(sqlText string) (string, error) {
		res, err := r.Run(context.Background(), spatialMacroJob(f, sqlText, ""))
		if err != nil {
			return "", err
		}
		return spatialCell(res.Rows[0][0]), nil
	}
	call := func(a, b string) string { return "SELECT _bintrail_st_distance_4326(" + a + ", " + b + ") AS v" }
	if _, err := run(call(srid4326("POINT(1 2)"), srid4326("POINT(1 2)"))); err != nil && strings.Contains(err.Error(), SpatialRefusalEllipsoid) && runtime.GOOS != "linux" {
		t.Skip(err) // the copy does not answer it here, as it should not
	}
	bits := func(d float64) string { return fmt.Sprintf("%016x", math.Float64bits(d)) }
	for _, c := range []struct{ a, b, want string }{
		// The bytes hold the longitude first.
		{srid4326("POINT(-74.08 4.6)"), srid4326("POINT(-75.56 6.25)"), bits(245341.2974098059)},
		{srid4326("POINT(20 10)"), srid4326("POINT(21 11)"), bits(155618.71651335616)},
		{srid4326("POINT(20 10)"), srid4326("POINT(20 10)"), bits(0)},
		{srid4326("POINT(-180 10)"), srid4326("POINT(180 10)"), bits(0)},
		{srid4326("POINT(-180 10)"), srid4326("POINT(180 20)"), bits(1106504.8787380527)},
		{srid4326("POINT(180 10)"), srid4326("POINT(-180 20)"), bits(1106504.8787380527)},
		{srid4326("POINT(0 10)"), srid4326("POINT(0 20)"), bits(1106504.878738054)},
		{srid4326("POINT(-180 10)"), srid4326("POINT(1 20)"), bits(16683951.637622835)},
		{srid4326("POINT(180 10)"), srid4326("POINT(1 20)"), bits(16683951.637622833)},
		{srid4326("POINT(-180 90)"), srid4326("POINT(180 -90)"), bits(20003917.35695591)},
		// A centimeter or a few meters apart. MySQL's formula gives 0 when the
		// cosine of the angle between the two rounds to 1.
		{srid4326("POINT(10 0)"), srid4326("POINT(10.0000001 0)"), bits(0)},
		{srid4326("POINT(180 45)"), srid4326("POINT(-179.9999999 45.0000001)"), bits(0)},
		{srid4326("POINT(-74.08 4.6)"), srid4326("POINT(-74.08 4.6000001)"), bits(0.011058022733777761)},
		{srid4326("POINT(-74.08 4.6)"), srid4326("POINT(-74.0799 4.6001)"), bits(15.665642739623825)},
		{srid4326("POINT(1 -90)"), srid4326("POINT(1 90)"), bits(20003917.356955886)},
		{srid4326("POINT(1 90)"), srid4326("POINT(1 -90)"), bits(20003917.356955886)},
		{"NULL::BLOB", srid4326("POINT(21 11)"), "<nil>"},
		{srid4326("POINT(21 11)"), "NULL::BLOB", "<nil>"},
		{"NULL::BLOB", srid4326("POINT(200 11)"), "<nil>"},
		{"from_hex('" + ellipsoidPoint(math.NaN(), 2)[2:] + "')", "NULL::BLOB", "<nil>"},
		{"NULL::BLOB", "NULL::BLOB", "<nil>"},
		// SRID 0, on a plane.
		{srid0("POINT(0 0)"), srid0("POINT(3 4)"), bits(5)},
		{srid0("POINT(200 0)"), srid0("POINT(203 4)"), bits(5)},
		{"NULL::BLOB", srid0("POINT(3 4)"), "<nil>"},
	} {
		if got, err := run(call(c.a, c.b)); err != nil || got != c.want {
			t.Errorf("%s, %s = %s, %v; want %s", c.a, c.b, got, err, c.want)
		}
	}
	p0, p4326 := srid0("POINT(21 11)"), srid4326("POINT(21 11)")
	number := func(long, lat float64) string {
		return "from_hex('" + ellipsoidPoint(long, lat)[2:] + "')"
	}
	for _, c := range [][3]string{
		{p4326, p0, spatialRefusalValue},
		{p0, p4326, spatialRefusalValue},
		{mysqlGeom("A2100000", "POINT(20 10)"), mysqlGeom("A2100000", "POINT(21 11)"), spatialRefusalValue}, // 4258
		{p4326, srid4326("LINESTRING(1 1, 2 2)"), spatialRefusalValue},
		{srid4326("LINESTRING(1 1, 2 2)"), p4326, spatialRefusalValue},
		{srid4326("MULTIPOINT(1 1, 2 2)"), p4326, spatialRefusalValue},
		{"NULL::BLOB", srid4326("LINESTRING(1 1, 2 2)"), spatialRefusalValue},
		{p4326, "''::BLOB", spatialRefusalValue},
		{p4326, srid4326("POINT(180.5 1)"), spatialRefusalRange},
		{srid4326("POINT(-180.5 1)"), p4326, spatialRefusalRange},
		{p4326, srid4326("POINT(1 90.5)"), spatialRefusalRange},
		{srid4326("POINT(1 -90.5)"), p4326, spatialRefusalRange},
		{p4326, number(math.NaN(), 1), spatialRefusalRange},
		{number(1, math.NaN()), p4326, spatialRefusalRange},
		{p4326, number(1, math.Inf(-1)), spatialRefusalRange},
		{number(math.Inf(1), 1), p4326, spatialRefusalRange},
	} {
		if got, err := run(call(c[0], c[1])); err == nil || !strings.Contains(err.Error(), c[2]) {
			t.Errorf("%s, %s = %s, %v; want %q", c[0], c[1], got, err, c[2])
		}
	}
	// A column's name is not taken for one of the macro's own.
	for _, name := range []string{"a", "b", "c", "d", "g", "o", "s1", "x1", "y"} {
		for _, args := range []string{name + ", " + p4326, p4326 + ", " + name} {
			if got, err := run("SELECT _bintrail_st_distance_4326(" + args + ") AS v FROM (VALUES (" + srid4326("POINT(20 10)") + ")) t(" + name + ")"); err != nil || got != bits(155618.71651335616) {
				t.Errorf("a column named %s in (%s): %s, %v", name, args, got, err)
			}
		}
	}
	// Each row by its own SRID, and one with two refuses the statement.
	rows := func(last string) string {
		return "SELECT sum(_bintrail_st_distance_4326(g, h)) FROM (VALUES (" + srid0("POINT(0 0)") + ", " + srid0("POINT(3 4)") + "), (" + p4326 + ", " + p4326 + ")" + last + ") v(g, h)"
	}
	if got, err := run(rows("")); err != nil || got != bits(5) {
		t.Errorf("a row in each SRID: %s, %v, want 5", got, err)
	}
	if _, err := run(rows(", (" + p4326 + ", " + p0 + ")")); err == nil || !strings.Contains(err.Error(), spatialRefusalValue) {
		t.Errorf("a row with two SRIDs: %v, want the refusal", err)
	}
	// The other distances in the same statement.
	if got, err := run("SELECT _bintrail_st_distance_4326(" + srid4326("POINT(20 10)") + ", " + p4326 + ") + _bintrail_st_distance_sphere(" + p4326 + ", " + p4326 + ") + _bintrail_st_distance(" + p0 + ", " + p0 + ")"); err != nil || got != bits(155618.71651335616) {
		t.Errorf("the three distances in one statement: %s, %v", got, err)
	}
}

// ellipsoidConn is an engine with the macros that need no extension.
func ellipsoidConn(t *testing.T) *sql.Conn {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if _, err := conn.ExecContext(context.Background(), spatialMacros); err != nil {
		t.Fatal(err)
	}
	return conn
}

// On a machine that gives one pair another last digit, or fails on one, the
// macro answers nothing in SRID 4326, and SRID 0 as before.
func TestSpatialMacros_anotherMathLibrary4326(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the distances are the ones of MySQL's Linux images")
	}
	ctx, conn, pairs := context.Background(), ellipsoidConn(t), ellipsoidPairs()
	last := append([]mathPair(nil), pairs...)
	last[len(last)-1].d = math.Nextafter(last[len(last)-1].d, 0)
	failing := append([]mathPair{{x1: math.NaN()}}, pairs...) // an error of the engine's
	for name, c := range map[string]struct {
		pairs []mathPair
		same  bool
		why   string
	}{"this one": {pairs, true, ""}, "one digit in the last pair": {last, false, ""}, "an error": {failing, false, "(Binder Error"}, "no pairs": {nil, false, "("}} {
		if err := defineEllipsoid(ctx, conn, c.pairs); err != nil {
			t.Fatal(err)
		}
		var d sql.NullFloat64
		err := conn.QueryRowContext(ctx, "SELECT _bintrail_st_distance_4326("+srid4326("POINT(20 10)")+", "+srid4326("POINT(21 11)")+")").Scan(&d)
		if c.same && (err != nil || d.Float64 != 155618.71651335616) || !c.same && (err == nil || !strings.Contains(err.Error(), SpatialRefusalEllipsoid) || !strings.Contains(err.Error(), c.why)) {
			t.Errorf("%s: %v, %v", name, d, err)
		}
		if err := conn.QueryRowContext(ctx, "SELECT _bintrail_st_distance_4326("+srid0("POINT(0 0)")+", "+srid0("POINT(3 4)")+")").Scan(&d); err != nil || d.Float64 != 5 {
			t.Errorf("%s: in SRID 0, %v, %v; want 5", name, d, err)
		}
		if err := conn.QueryRowContext(ctx, "SELECT _bintrail_st_distance_4326(NULL::BLOB, "+srid4326("POINT(21 11)")+")").Scan(&d); err != nil || d.Valid {
			t.Errorf("%s: of NULL, %v, %v", name, d, err)
		}
	}
}

// The formula reaches each of its cases over pairs MySQL answered, and the
// refusals of the two distances are not taken for each other.
func TestSpatialMacros_ellipsoidCases(t *testing.T) {
	ctx, conn := context.Background(), ellipsoidConn(t)
	if err := defineEllipsoid(ctx, conn, ellipsoidPairs()); err != nil {
		t.Fatal(err)
	}
	var values []string
	for _, p := range ellipsoidPairs() {
		values = append(values, "("+exact(p.x1)+","+exact(p.y1)+","+exact(p.x2)+","+exact(p.y2)+")")
	}
	const turn = "(x2 * 0.017453292519943278e0 - x1 * 0.017453292519943278e0)"
	var meridian, north, south, wide, antipodal, all int
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FILTER (_bintrail_st_near("+turn+", 0e0)), count(*) FILTER (_bintrail_st_near(abs("+turn+"), 3.141592653589793e0) AND y1 + y2 > 0), "+
		"count(*) FILTER (_bintrail_st_near(abs("+turn+"), 3.141592653589793e0) AND y1 + y2 < 0), count(*) FILTER (abs(x2 - x1) > 181), count(*) FILTER (_bintrail_st_ellipsoid(x1, y1, x2, y2) > 2.0001e7), count(*) FROM (VALUES "+
		strings.Join(values, ",")+") v(x1, y1, x2, y2)").Scan(&meridian, &north, &south, &wide, &antipodal, &all); err != nil {
		t.Fatal(err)
	}
	t.Logf("of %d pairs: %d on one meridian, %d and %d on opposite ones by the north and the south, %d past the 180th, %d almost antipodal", all, meridian, north, south, wide, antipodal)
	if all != 256 || meridian < 3 || north < 3 || south < 3 || wide < 10 || antipodal < 20 {
		t.Error("the pairs do not reach every case of the formula")
	}
	if strings.Contains(SpatialRefusalEllipsoid, SpatialRefusalMath) || strings.Contains(SpatialRefusalMath, SpatialRefusalEllipsoid) {
		t.Error("the refusal of one distance is taken for the other's")
	}
}

// The question the source is asked for ST_Distance and how its answer is read.
func TestSpatialEllipsoidProbe(t *testing.T) {
	pairs := ellipsoidPairs()
	q := EllipsoidProbeSQL()
	p := pairs[0]
	if len(pairs) != 256 || len(EllipsoidProbeAnswers()) != 256 || len(q) > 32<<10 ||
		len(regexp.MustCompile(`ST_Distance\(0xE61000000101000000[0-9A-F]{32},0xE61000000101000000[0-9A-F]{32}\)(, |$)`).FindAllString(q, -1)) != 256 ||
		!strings.HasPrefix(q, "SELECT ST_Distance("+ellipsoidPoint(p.x1, p.y1)+","+ellipsoidPoint(p.x2, p.y2)+"), ") {
		t.Fatalf("%d pairs, %d bytes: %.200s", len(pairs), len(q), q)
	}
	if got, want := ellipsoidPoint(-74.08, 4.6), "0xE61000000101000000"+"85EB51B81E8552C0"+"6666666666661240"; got != want {
		t.Errorf("the bytes of a point: %s, want %s", got, want)
	}
	row := func() []string {
		var out []string
		for _, d := range EllipsoidProbeAnswers() {
			out = append(out, fmt.Sprint(d))
		}
		return out
	}
	if n, err := EllipsoidProbeDiffer(row()); n != 0 || err != nil {
		t.Errorf("MySQL's own answers differ in %d, %v", n, err)
	}
	digit := row()
	digit[7] = fmt.Sprint(math.Nextafter(pairs[7].d, 0))
	if n, err := EllipsoidProbeDiffer(digit); n != 1 || err != nil {
		t.Errorf("one last digit: %d differ, %v", n, err)
	}
	null := row()
	null[0] = ""
	for name, r := range map[string][]string{"a NULL": null, "a column less": row()[1:], "none": nil} {
		if n, err := EllipsoidProbeDiffer(r); n != 0 || err == nil {
			t.Errorf("%s: %d differ, %v; want an error", name, n, err)
		}
	}
}
