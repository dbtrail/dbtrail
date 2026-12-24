package sqlsandbox

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
)

// ST_Distance_Sphere on the copy (#3713). MySQL computes it as
//
//	2 r asin(sqrt(sin²(Δlat/2) + cos(lat1) cos(lat2) sin²(Δlong/2)))
//
// in that order, with no fused multiply and add. In SRID 4326 a degree is
// 0.017453292519943278 radians and r is the ellipsoid's mean radius,
// (2a + b) / 3 = 6371008.771415059 m; in SRID 0, where the coordinates are
// read as longitude and latitude in degrees, a degree is taken as * pi / 180
// and r is 6370986 m. Written so, the copy's answer had MySQL's bits in 3
// million pairs of points in each of the two, for 8.0.46, 8.4.13 and 9.7.4:
// at random, equal, antipodal, on the poles, across the 180th meridian,
// a thousand-millionth of a degree apart.
//
// But sin, cos and asin are the machine's math library, and libraries do not
// round alike: MySQL 8.0.30, whose image has glibc 2.28, gave another last
// digit than MySQL 8.0.46, with 2.34, in 986 of those 3 million. Nothing in a
// row tells, so both sides answer the pairs of spheremath.txt first, the copy
// in each session that calls the macro and the source once per connection
// (the port, shim's spatial.go), and the copy answers only when both give
// MySQL 8.0.46's bits in all of them.
//
// The pairs are the hard ones, where the exact result falls about halfway
// between two DOUBLEs in one of the functions and libraries part: chosen among
// the ones where glibc 2.26, glibc 2.31 or an x86 processor with no fused
// multiply and add gave another answer. 256 pairs at random find none of the
// three; of 256 chosen by one of them alone, the others miss 21 or more. Of
// these, glibc 2.26 misses 217, 2.31 110, the x86 processor 109 and musl,
// which chose none, 122. glibc 2.34 to 2.42 on arm64, and 2.36 and 2.41 on
// x86-64 with fused multiply and add, gave the same answers as each other in
// the 3 million.

//go:embed spheremath.txt
var sphereMathText string

// mathPair is two points, longitude first, and the distance MySQL gives:
// 8.0.46's, of SRID 0, in spheremath.txt.
type mathPair struct{ x1, y1, x2, y2, d float64 }

var spherePairs = sync.OnceValue(func() []mathPair { return readMathPairs("spheremath.txt", sphereMathText) })

func readMathPairs(name, text string) []mathPair {
	var out []mathPair
	for line := range strings.Lines(text) {
		var n [5]float64
		f := strings.Fields(line)
		if len(f) != len(n) {
			panic(name + ": " + line)
		}
		for i := range f {
			v, err := strconv.ParseFloat(f[i], 64)
			if err != nil {
				panic(name + ": " + err.Error())
			}
			n[i] = v
		}
		out = append(out, mathPair{n[0], n[1], n[2], n[3], n[4]})
	}
	return out
}

// exact is v as a DOUBLE literal of both engines: with an exponent, as neither
// reads one without as a DECIMAL.
func exact(v float64) string { return strconv.FormatFloat(v, 'e', -1, 64) }

// SphereProbeSQL asks MySQL for the distance of each pair, in one row.
func SphereProbeSQL() string {
	var b strings.Builder
	for i, p := range spherePairs() {
		if i == 0 {
			b.WriteString("SELECT ")
		} else {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "ST_Distance_Sphere(POINT(%s,%s),POINT(%s,%s))", exact(p.x1), exact(p.y1), exact(p.x2), exact(p.y2))
	}
	return b.String()
}

// SphereProbeAnswers are the answers to it the copy is checked against.
func SphereProbeAnswers() []float64 {
	var out []float64
	for _, p := range spherePairs() {
		out = append(out, p.d)
	}
	return out
}

// SphereProbeDiffer counts the distances that are not the ones the copy is
// checked against, in the row MySQL answered to SphereProbeSQL. A row that is
// not one of as many numbers is an error: no answer, and not another digit.
func SphereProbeDiffer(row []string) (int, error) { return probeDiffer(spherePairs(), row) }

func probeDiffer(pairs []mathPair, row []string) (int, error) {
	if len(row) != len(pairs) {
		return 0, fmt.Errorf("it answered %d distances, where %d were asked for", len(row), len(pairs))
	}
	n := 0
	for i, p := range pairs {
		v, err := strconv.ParseFloat(row[i], 64)
		if err != nil {
			return 0, fmt.Errorf("distance %d of its answer is %q, not a number", i+1, row[i])
		}
		if math.Float64bits(v) != math.Float64bits(p.d) {
			n++
		}
	}
	return n, nil
}

// defineSphere makes _bintrail_st_distance_sphere, which refuses every value
// when this machine does not give the distances of pairs. A pair the formula
// itself refuses, as a library may round the root of two antipodal points above
// 1, is one it does not give: any other error is the session's.
func defineSphere(ctx context.Context, conn *sql.Conn, pairs []mathPair) error {
	if _, err := conn.ExecContext(ctx, sphereFormula); err != nil {
		return err
	}
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%s,%s,%s,%s,%s)", exact(p.x1), exact(p.y1), exact(p.x2), exact(p.y2), exact(p.d))
	}
	var n, differ int
	if err := conn.QueryRowContext(ctx, `SELECT count(*), count(*) FILTER (d IS DISTINCT FROM _bintrail_st_sphere(
  _bintrail_st_radians0(x1), _bintrail_st_radians0(y1), _bintrail_st_radians0(x2), _bintrail_st_radians0(y2), 6370986e0))
FROM (VALUES `+b.String()+`) v(x1, y1, x2, y2, d)`).Scan(&n, &differ); err != nil && !strings.Contains(err.Error(), spatialRefusalRange) {
		return err
	}
	// After a refusal n is 0.
	same := n > 0 && n == len(pairs) && differ == 0
	_, err := conn.ExecContext(ctx, "CREATE OR REPLACE TEMP MACRO _bintrail_st_same_math() AS ("+strconv.FormatBool(same)+");\n"+sphereMacro)
	return err
}

// SpatialRefusalMath starts the error of every distance on a machine whose
// math library is another: not of the value, as the others are.
const SpatialRefusalMath = SpatialRefusal + ": the math library of this machine does not round ST_Distance_Sphere as that of MySQL"

const (
	spatialRefusalPair  = SpatialRefusal + ": ST_Distance_Sphere takes two points here, both in SRID 0 or both in SRID 4326"
	spatialRefusalRange = SpatialRefusal + ": a longitude or a latitude out of range, or not a number"
)

// sphereFormula is the distance of two points in radians. The square root of
// two points almost antipodal may come out above 1, where asin fails: not
// seen in 600,000 such pairs, and refused.
const sphereFormula = `CREATE OR REPLACE TEMP MACRO _bintrail_st_radians0(v) AS (v * 3.141592653589793e0 / 180e0);
CREATE OR REPLACE TEMP MACRO _bintrail_st_haversine(x1, y1, x2, y2) AS (
  sqrt(sin(0.5e0 * (y2 - y1)) * sin(0.5e0 * (y2 - y1)) + cos(y1) * cos(y2) * (sin(0.5e0 * (x2 - x1)) * sin(0.5e0 * (x2 - x1))))
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_sphere(x1, y1, x2, y2, r) AS (
  r * (2e0 * asin(CASE WHEN _bintrail_st_haversine(x1, y1, x2, y2) <= 1e0 THEN _bintrail_st_haversine(x1, y1, x2, y2) ELSE error('` + spatialRefusalRange + `') END))
);`

// sphereMacro reads the points and refuses what MySQL fails with or was not
// compared. MySQL takes a longitude of -180 in SRID 4326 and not in SRID 0. A
// NULL on either side is NULL, whatever the other is, on MySQL too.
//
// _bintrail_st_number is the DOUBLE in the 8 bytes from o, the lowest first: a
// BIT is read from the highest. It gives what _bintrail_st_coord reads from
// the geometry's text, for -0 and the smallest numbers too. The four numbers
// are put in a list so that each is read once and not wherever the formula
// names it: read as text in each place, a million distances took 47 seconds.
// The lambda reads a too, so its parameter has a name no column has. DuckDB
// 1.5.6 told a column named c from a parameter named c all the same.
const sphereMacro = spatialBytesMacros + `CREATE OR REPLACE TEMP MACRO _bintrail_st_distance_sphere(a, b) AS (
  CASE WHEN a IS NULL OR b IS NULL THEN NULL
  WHEN NOT _bintrail_st_same_math() THEN error('` + SpatialRefusalMath + `')
  WHEN NOT (_bintrail_st_srid0(a) AND _bintrail_st_srid0(b) OR _bintrail_st_srid4326(a) AND _bintrail_st_srid4326(b))
    OR NOT _bintrail_st_ispoint(a) OR NOT _bintrail_st_ispoint(b) THEN error('` + spatialRefusalPair + `')
  ELSE list_transform(
    [[_bintrail_st_number(a, 10), _bintrail_st_number(a, 18), _bintrail_st_number(b, 10), _bintrail_st_number(b, 18)]],
    lambda _bintrail_c: CASE
      WHEN NOT (abs(_bintrail_c[1]) <= 180e0 AND abs(_bintrail_c[2]) <= 90e0 AND abs(_bintrail_c[3]) <= 180e0 AND abs(_bintrail_c[4]) <= 90e0) THEN error('` + spatialRefusalRange + `')
      WHEN _bintrail_st_srid4326(a) THEN _bintrail_st_sphere(
        _bintrail_c[1] * 0.017453292519943278e0, _bintrail_c[2] * 0.017453292519943278e0, _bintrail_c[3] * 0.017453292519943278e0, _bintrail_c[4] * 0.017453292519943278e0, 6371008.771415059e0)
      WHEN _bintrail_c[1] = -180e0 OR _bintrail_c[3] = -180e0 THEN error('` + spatialRefusalRange + `')
      ELSE _bintrail_st_sphere(
        _bintrail_st_radians0(_bintrail_c[1]), _bintrail_st_radians0(_bintrail_c[2]), _bintrail_st_radians0(_bintrail_c[3]), _bintrail_st_radians0(_bintrail_c[4]), 6370986e0) END
  )[1] END
);`

// spatialBytesMacros read a geometry's bytes, for the two distances that take
// SRID 4326.
const spatialBytesMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_st_number(g, o) AS (
  CAST(CAST(g[o+7:o+7] || g[o+6:o+6] || g[o+5:o+5] || g[o+4:o+4] || g[o+3:o+3] || g[o+2:o+2] || g[o+1:o+1] || g[o:o] AS BIT) AS DOUBLE)
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_srid4326(g) AS (typeof(g) = 'BLOB' AND g[1:5] = '\xE6\x10\x00\x00\x01'::BLOB);
`
