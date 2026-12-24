package sqlsandbox

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
)

// ST_Distance of two points in SRID 4326 on the copy (#3713): meters over the
// ellipsoid of WGS 84. MySQL has it from Boost.Geometry: the length of the
// meridian when both points are on one, and Andoyer's formula of first order
// otherwise. Written with the same operations in the same order, it had
// MySQL's bits in 3.3 million pairs of points against 8.4.13 and 9.7.4, on
// arm64 and on x86-64, and against 8.0.46 on arm64.
//
// MySQL 8.0 on x86-64 gives others: 8.0.46 in 1,297 of the 3.3 million, most
// by less than a millimeter, and by kilometers between two points almost
// antipodal, where the formula magnifies the last digit of a cosine. That
// build takes the sine and the cosine of a latitude in one call, sincos, which
// in its library (glibc 2.34) does not round as sin and cos do. DuckDB has no
// such call. The same formula in C with sincos had 8.0.46's bits in all of
// them.
//
// So the source is asked for the distances of ellipsoidmath.txt, as it is for
// ST_Distance_Sphere's (spheremath.go), and the copy computes them in each
// session. They are others: over the pairs of spheremath.txt the seven
// versions compared on x86-64 give the same ST_Distance.
//
// The 256 pairs are the ones where builds part, and were picked from one half
// of the 3.3 million by what three gave there: 128 by 8.0.46 on x86-64, 48 of
// them almost antipodal, 56 by 8.0.30 on arm64 (glibc 2.28), 56 by an x86-64
// library held from using fused multiply and add, and 16 on one meridian or on
// two opposite ones, which all give alike. MySQL's images differ in this many of them:
//
//	x86-64: 8.0.46 159, 8.0.30 and 8.0.23 222, 8.0.18 and 8.0.11 141
//	arm64: 8.0.30 63
//	either: 8.4.13 and 9.7.4 none; arm64: 8.0.46 none
//
// The versions of x86-64 before 8.0.46 were not used to pick. The same recipe
// over the other half detects every one of them too.

//go:embed ellipsoidmath.txt
var ellipsoidMathText string

// ellipsoidPairs are in SRID 4326, with the distance of MySQL 8.4.13.
var ellipsoidPairs = sync.OnceValue(func() []mathPair { return readMathPairs("ellipsoidmath.txt", ellipsoidMathText) })

// ellipsoidPoint is a point in SRID 4326 as the bytes MySQL stores for it: by
// its text, the order of the coordinates would be the SRS's.
func ellipsoidPoint(long, lat float64) string {
	b := binary.LittleEndian.AppendUint32(nil, 4326)
	b = append(b, 1, 1, 0, 0, 0)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(long))
	return "0x" + strings.ToUpper(hex.EncodeToString(binary.LittleEndian.AppendUint64(b, math.Float64bits(lat))))
}

// EllipsoidProbeSQL asks MySQL for the distance of each pair, in one row.
func EllipsoidProbeSQL() string {
	var b strings.Builder
	for i, p := range ellipsoidPairs() {
		if i == 0 {
			b.WriteString("SELECT ")
		} else {
			b.WriteString(", ")
		}
		b.WriteString("ST_Distance(" + ellipsoidPoint(p.x1, p.y1) + "," + ellipsoidPoint(p.x2, p.y2) + ")")
	}
	return b.String()
}

// EllipsoidProbeAnswers are the answers to it the copy is checked against.
func EllipsoidProbeAnswers() []float64 {
	var out []float64
	for _, p := range ellipsoidPairs() {
		out = append(out, p.d)
	}
	return out
}

// EllipsoidProbeDiffer is SphereProbeDiffer for EllipsoidProbeSQL.
func EllipsoidProbeDiffer(row []string) (int, error) { return probeDiffer(ellipsoidPairs(), row) }

// defineEllipsoid makes _bintrail_st_distance_4326, which refuses two points in
// SRID 4326 when this machine does not give the distances of pairs. An error of
// the formula is such a machine too, and is told in the refusal: the session
// goes on, and SRID 0 with it. One whose time is over fails on the next line.
func defineEllipsoid(ctx context.Context, conn *sql.Conn, pairs []mathPair) error {
	if _, err := conn.ExecContext(ctx, ellipsoidFormula); err != nil {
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
	refusal := SpatialRefusalEllipsoid
	if err := conn.QueryRowContext(ctx, `SELECT count(*), count(*) FILTER (d IS DISTINCT FROM _bintrail_st_ellipsoid(x1, y1, x2, y2))
FROM (VALUES `+b.String()+`) v(x1, y1, x2, y2, d)`).Scan(&n, &differ); err != nil {
		n = 0
		refusal += " (" + strings.ReplaceAll(err.Error(), "'", "''") + ")"
	}
	same := n > 0 && n == len(pairs) && differ == 0
	_, err := conn.ExecContext(ctx, "CREATE OR REPLACE TEMP MACRO _bintrail_st_same_ellipsoid() AS ("+strconv.FormatBool(same)+");\n"+
		"CREATE OR REPLACE TEMP MACRO _bintrail_st_refuse_ellipsoid() AS (error('"+refusal+"'));\n"+ellipsoidMacro)
	return err
}

// SpatialRefusalEllipsoid starts the error of a distance in SRID 4326 on a
// machine whose math library is another: not of the value.
const SpatialRefusalEllipsoid = SpatialRefusal + ": the math library of this machine does not give ST_Distance in SRID 4326 as that of MySQL"

// ellipsoidFormula is the distance of two points in degrees, longitude first.
// a = 6378137 and b = a - a / 298.257223563 are the ellipsoid's axes, f =
// (a - b) / a and n = f / (2 - f); 6367444.657122589 is a / (1 + n),
// 0.0025188305795755812 is 1.5 n and 0.0008382026661868781 is f / 4, each
// rounded as MySQL's build rounds it.
//
// _bintrail_st_near is how MySQL takes two numbers for equal. A degree is taken
// as 0.017453292519943278 radians, a little under pi / 180, and two things MySQL
// does change nothing for it, so they are not here: a case for a meridian from
// pole to pole (90 of them are not near pi / 2), and bringing a difference of
// longitudes within half a turn (360 of them are not near 2 pi, so one brought
// back is never near 0, nor near pi unless it was).
//
// The numbers used more than once are put in lists, to be computed once.
const ellipsoidFormula = `CREATE OR REPLACE TEMP MACRO _bintrail_st_near(a, b) AS (abs(a - b) <= 2.220446049250313e-16 * greatest(abs(a), abs(b), 1e0));
CREATE OR REPLACE TEMP MACRO _bintrail_st_meridian(y) AS (6367444.657122589e0 * (y + -0.0025188305795755812e0 * sin(2e0 * y)));
CREATE OR REPLACE TEMP MACRO _bintrail_st_andoyer(s1, s2, c, d) AS (
  6378137e0 * (d + -0.0008382026661868781e0 * (
    (CASE WHEN _bintrail_st_near(1e0 - c, 0e0) THEN 0e0 ELSE (d + 3e0 * sin(d)) / (1e0 - c) END) * ((s1 - s2) * (s1 - s2))
    + (CASE WHEN _bintrail_st_near(1e0 + c, 0e0) THEN 0e0 ELSE (d - 3e0 * sin(d)) / (1e0 + c) END) * ((s1 + s2) * (s1 + s2))))
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_radians_apart(x1, y1, x2, y2) AS (
  list_transform(
    [[least(y1, y2), greatest(y1, y2), x2 - x1, sin(y1), sin(y2),
      greatest(-1e0, least(1e0, sin(y1) * sin(y2) + cos(y1) * cos(y2) * cos(x2 - x1)))]],
    lambda _bintrail_s: CASE
      WHEN _bintrail_st_near(_bintrail_s[3], 0e0) THEN abs(_bintrail_st_meridian(_bintrail_s[2]) - _bintrail_st_meridian(_bintrail_s[1]))
      WHEN _bintrail_st_near(abs(_bintrail_s[3]), 3.141592653589793e0)
        THEN abs((CASE WHEN _bintrail_s[1] + _bintrail_s[2] < 0e0 THEN -2e0 ELSE 2e0 END) * _bintrail_st_meridian(1.5707963267948966e0) - _bintrail_st_meridian(_bintrail_s[1]) - _bintrail_st_meridian(_bintrail_s[2]))
      ELSE _bintrail_st_andoyer(_bintrail_s[4], _bintrail_s[5], _bintrail_s[6], acos(_bintrail_s[6])) END
  )[1]
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_ellipsoid(x1, y1, x2, y2) AS (
  list_transform([[x1 * 0.017453292519943278e0, y1 * 0.017453292519943278e0, x2 * 0.017453292519943278e0, y2 * 0.017453292519943278e0]],
    lambda _bintrail_r: _bintrail_st_radians_apart(_bintrail_r[1], _bintrail_r[2], _bintrail_r[3], _bintrail_r[4]))[1]
);`

// ellipsoidMacro is ST_Distance where a point may be in SRID 4326: two such
// points by the formula, and anything else as _bintrail_st_distance takes it,
// which is SRID 0 alone. MySQL gives NULL beside a NULL, and takes a longitude
// of -180.
const ellipsoidMacro = spatialBytesMacros + `CREATE OR REPLACE TEMP MACRO _bintrail_st_point4326(g) AS (_bintrail_st_srid4326(g) AND _bintrail_st_ispoint(g));
CREATE OR REPLACE TEMP MACRO _bintrail_st_distance_4326(a, b) AS (
  CASE WHEN _bintrail_st_point4326(a) AND _bintrail_st_point4326(b) THEN
    CASE WHEN NOT _bintrail_st_same_ellipsoid() THEN _bintrail_st_refuse_ellipsoid()
    ELSE list_transform(
      [[_bintrail_st_number(a, 10), _bintrail_st_number(a, 18), _bintrail_st_number(b, 10), _bintrail_st_number(b, 18)]],
      lambda _bintrail_c: CASE
        WHEN NOT (abs(_bintrail_c[1]) <= 180e0 AND abs(_bintrail_c[2]) <= 90e0 AND abs(_bintrail_c[3]) <= 180e0 AND abs(_bintrail_c[4]) <= 90e0) THEN error('` + spatialRefusalRange + `')
        ELSE _bintrail_st_ellipsoid(_bintrail_c[1], _bintrail_c[2], _bintrail_c[3], _bintrail_c[4]) END
    )[1] END
  WHEN a IS NULL AND _bintrail_st_point4326(b) OR b IS NULL AND _bintrail_st_point4326(a) THEN NULL
  ELSE _bintrail_st_distance(a, b) END
);`
