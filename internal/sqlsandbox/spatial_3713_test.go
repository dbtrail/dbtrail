package sqlsandbox

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
)

func srid4326(wkt string) string { return mysqlGeom("E6100000", wkt) }

// ST_Distance_Sphere on the copy (#3713): MySQL's own answers, read from
// 8.0.46, 8.4.13 and 9.7.4, which agree; and a refusal for everything else.
func TestSpatialMacros_distanceSphere(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	run := func(sqlText string) (string, error) {
		res, err := r.Run(context.Background(), spatialMacroJob(f, sqlText, ""))
		if err != nil {
			return "", err
		}
		return spatialCell(res.Rows[0][0]), nil
	}
	if _, err := run("SELECT _bintrail_st_distance_sphere(" + srid0("POINT(1 2)") + ", " + srid0("POINT(1 2)") + ")"); err != nil && strings.Contains(err.Error(), SpatialRefusalMath) && runtime.GOOS != "linux" {
		t.Skip(err) // the copy does not answer it here, as it should not
	}
	call := func(a, b string) string { return "SELECT _bintrail_st_distance_sphere(" + a + ", " + b + ") AS v" }
	bits := func(d float64) string { return fmt.Sprintf("%016x", math.Float64bits(d)) }
	for _, c := range []struct{ a, b, want string }{
		// The bytes hold the longitude first in both SRIDs, and each has its
		// radius and its degree.
		{srid4326("POINT(20 10)"), srid4326("POINT(21 11)"), bits(155941.42949668533)},
		{srid0("POINT(20 10)"), srid0("POINT(21 11)"), bits(155940.87212702192)},
		{srid0("POINT(180 20)"), srid0("POINT(11 21)"), bits(15301674.903129682)},
		{srid0("POINT(0 0)"), srid0("POINT(180 0)"), bits(20015042.813723423)},
		{srid0("POINT(0 0)"), srid0("POINT(1e-9 0)"), bits(0.00011119468229846345)},
		{srid0("POINT(0 0)"), srid0("POINT(1e-25 0)"), bits(1.1119468229846347e-20)},
		{srid0("POINT(0 0)"), srid0("POINT(1e-170 0)"), bits(0)},
		{srid4326("POINT(-74.08 4.6)"), srid4326("POINT(-74.08 4.6)"), bits(0)},
		{"NULL::BLOB", srid4326("POINT(21 11)"), "<nil>"},
		{srid4326("POINT(21 11)"), "NULL::BLOB", "<nil>"},
		// NULL whatever the other is, as on MySQL.
		{srid0("LINESTRING(1 1, 2 2)"), "NULL::BLOB", "<nil>"},
	} {
		if got, err := run(call(c.a, c.b)); err != nil || got != c.want {
			t.Errorf("%s, %s = %s, %v; want %s", c.a, c.b, got, err, c.want)
		}
	}
	p0, p4326 := srid0("POINT(21 11)"), srid4326("POINT(21 11)")
	nan := "from_hex('E61000000101000000000000000000F87F000000000000F03F')"
	for _, c := range [][3]string{
		{p4326, p0, spatialRefusalPair},
		{p0, p4326, spatialRefusalPair},
		{mysqlGeom("A2100000", "POINT(20 10)"), mysqlGeom("A2100000", "POINT(21 11)"), spatialRefusalPair}, // 4258
		{p4326, srid4326("LINESTRING(1 1, 2 2)"), spatialRefusalPair},
		{srid4326("MULTIPOINT(1 1, 2 2)"), p4326, spatialRefusalPair},
		{p0, srid0("GEOMETRYCOLLECTION EMPTY"), spatialRefusalPair},
		{p0, srid0("POINT Z(1 2 3)"), spatialRefusalPair},
		{p0, "''::BLOB", spatialRefusalPair},
		{p4326, srid4326("POINT(180.5 1)"), spatialRefusalRange},
		{srid4326("POINT(180.5 1)"), p4326, spatialRefusalRange},
		{p4326, srid4326("POINT(1 90.5)"), spatialRefusalRange},
		{p4326, srid4326("POINT(1 -90.5)"), spatialRefusalRange},
		{p0, srid0("POINT(181 1)"), spatialRefusalRange},
		{p0, srid0("POINT(-180 1)"), spatialRefusalRange},
		{srid0("POINT(-180 1)"), p0, spatialRefusalRange},
		{srid0("POINT(1 90.5)"), p0, spatialRefusalRange},
		{p4326, nan, spatialRefusalRange},
		{"from_hex('0000000001010000000000000000000000000000000000F0FF')", p0, spatialRefusalRange},
	} {
		if got, err := run(call(c[0], c[1])); err == nil || !strings.Contains(err.Error(), c[2]) {
			t.Errorf("%s, %s = %s, %v; want %q", c[0], c[1], got, err, c[2])
		}
	}
	// -180 is a longitude in SRID 4326.
	if got, err := run(call(srid4326("POINT(-180 1)"), srid4326("POINT(-180 1)"))); err != nil || got != bits(0) {
		t.Errorf("longitude -180 in SRID 4326: %s, %v", got, err)
	}
	// A column's name is not taken for one of the macro's own.
	for _, name := range []string{"a", "b", "c", "g", "o", "x1"} {
		for _, first := range []bool{true, false} {
			args := name + ", " + srid4326("POINT(21 11)")
			if !first {
				args = srid4326("POINT(21 11)") + ", " + name
			}
			if got, err := run("SELECT _bintrail_st_distance_sphere(" + args + ") AS v FROM (VALUES (" + srid4326("POINT(20 10)") + ")) t(" + name + ")"); err != nil || got != bits(155941.42949668533) {
				t.Errorf("a column named %s, first %v: %s, %v", name, first, got, err)
			}
		}
	}
	// One row in another SRID refuses the statement.
	if _, err := run("SELECT _bintrail_st_distance_sphere(g, " + p4326 + ") FROM (VALUES (" + p4326 + "), (" + p0 + ")) v(g)"); err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
		t.Errorf("rows in two SRIDs: %v, want the refusal", err)
	}
	// The other values still take SRID 0 alone.
	for _, call := range []string{"_bintrail_st_x(" + p4326 + ")", "_bintrail_st_distance(" + p4326 + ", " + p4326 + ")"} {
		if _, err := run("SELECT " + call + ", _bintrail_st_distance_sphere(" + p0 + ", " + p0 + ")"); err == nil || !strings.Contains(err.Error(), SpatialRefusal) {
			t.Errorf("%s in SRID 4326: %v, want the refusal", call, err)
		}
	}
}

// On a machine whose math library gives one pair another last digit, or with
// no pair to compare, the macro answers nothing but NULL.
func TestSpatialMacros_anotherMathLibrary(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, spatialMacros); err != nil {
		t.Fatal(err)
	}
	pairs := spherePairs()
	if runtime.GOOS != "linux" {
		t.Skip("the distances are the ones of MySQL's Linux images")
	}
	last := append([]spherePair(nil), pairs...)
	last[len(last)-1].d = math.Nextafter(last[len(last)-1].d, 0)
	// Its root is 1.4, by the digits a latitude that large loses, whatever the
	// library; two antipodal points with a root of 1.0000000000000002 are
	// refused alike.
	refused := append([]spherePair{{0, 6e19, 180, 180, 1}}, pairs...)
	var root float64
	if err := conn.QueryRowContext(ctx, sphereFormula+"SELECT _bintrail_st_haversine(0e0, _bintrail_st_radians0(6e19), _bintrail_st_radians0(180e0), _bintrail_st_radians0(180e0))").Scan(&root); err != nil || root <= 1 {
		t.Fatalf("root %v, %v; want one above 1", root, err)
	}
	for _, c := range []struct {
		name  string
		pairs []spherePair
		same  bool
	}{{"this one", pairs, true}, {"one digit in the last pair", last, false}, {"a pair the formula refuses", refused, false}, {"no pairs", nil, false}} {
		if len(c.pairs) == 0 {
			// VALUES of nothing is no statement: it is an error, not a yes.
			if err := defineSphere(ctx, conn, c.pairs); err == nil {
				t.Errorf("%s: no error", c.name)
			}
			continue
		}
		if err := defineSphere(ctx, conn, c.pairs); err != nil {
			t.Fatal(err)
		}
		var d sql.NullFloat64
		err := conn.QueryRowContext(ctx, "SELECT _bintrail_st_distance_sphere("+srid0("POINT(20 10)")+", "+srid0("POINT(21 11)")+")").Scan(&d)
		if c.same && (err != nil || d.Float64 != 155940.87212702192) || !c.same && (err == nil || !strings.Contains(err.Error(), SpatialRefusalMath)) {
			t.Errorf("%s: %v, %v", c.name, d, err)
		}
		// The formula alone refuses what asin has no value for.
		if err := conn.QueryRowContext(ctx, "SELECT _bintrail_st_sphere('nan'::DOUBLE, 0e0, 0e0, 0e0, 1e0)").Scan(&d); err == nil || !strings.Contains(err.Error(), spatialRefusalRange) {
			t.Errorf("%s: the distance from no number is %v, %v; want the refusal", c.name, d, err)
		}
		if err := conn.QueryRowContext(ctx, "SELECT _bintrail_st_distance_sphere(NULL::BLOB, NULL::BLOB)").Scan(&d); err != nil || d.Valid {
			t.Errorf("%s: of NULL, %v, %v", c.name, d, err)
		}
	}
}

// The question the source is asked and how its answer is read.
func TestSphereProbe(t *testing.T) {
	pairs := spherePairs()
	q := SphereProbeSQL()
	if len(pairs) != 256 || strings.Count(q, "ST_Distance_Sphere(POINT(") != 256 || !strings.HasPrefix(q, "SELECT ST_Distance_Sphere(POINT(9e+01,4.5e+01),POINT(9e+01,") || len(q) > 32<<10 {
		t.Fatalf("%d pairs, %d bytes: %.200s", len(pairs), len(q), q)
	}
	row := func() []string {
		var out []string
		for _, p := range pairs {
			out = append(out, fmt.Sprint(p.d))
		}
		return out
	}
	if n, err := SphereProbeDiffer(row()); n != 0 || err != nil {
		t.Errorf("MySQL's own answers differ in %d, %v", n, err)
	}
	digit := row()
	digit[7] = fmt.Sprint(math.Nextafter(pairs[7].d, 0))
	if n, err := SphereProbeDiffer(digit); n != 1 || err != nil {
		t.Errorf("one last digit: %d differ, %v", n, err)
	}
	// Not an answer, which is not another digit.
	null, text := row(), row()
	null[0], text[255] = "", "x"
	for name, r := range map[string][]string{"a NULL": null, "no number": text, "a column less": row()[1:], "none": nil} {
		if n, err := SphereProbeDiffer(r); n != 0 || err == nil {
			t.Errorf("%s: %d differ, %v; want an error", name, n, err)
		}
	}
}
