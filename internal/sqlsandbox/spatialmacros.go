package sqlsandbox

// The spatial calls of MySQL the copy answers (#3711), which the routing port
// writes as these macros (readrouter's wrapSpatial). A client that writes
// MySQL sees MySQL's answer, to the byte, or none: each macro fails with
// SpatialRefusal on a value it is not known to answer so, and the port sends
// the statement to the source.
//
// The copy holds a geometry as MySQL stores it: 4 bytes of SRID, then the
// geometry as WKB (little endian). Every macro reads those 4 bytes of every
// value, so a row in another SRID is refused wherever it is.
//
// Compared with MySQL 8.0.46, 8.4.13 and 9.7.4 on DuckDB 1.5.6, over random
// geometries and over points put on, beside and between the sides and corners
// of polygons:
//   - ST_AsText. The engine prints a number as MySQL does but for an exponent
//     (1e-05, where MySQL writes 0.00001) and from 16 whole digits up; both are
//     refused. So is a MULTIPOINT, which MySQL writes MULTIPOINT((1 1),(2 2)).
//   - ST_X, ST_Y. Read from the engine's text, so the extension is not needed:
//     the same bits in 100,000 of 100,000 points.
//   - ST_Distance of two points. The square root of the sum of the squares gave
//     MySQL's bits in 100,000 of 100,000 pairs; the extension's own ST_Distance
//     gave others in 5,247.
//   - ST_Contains, ST_Within, ST_Intersects of a polygon or multipolygon and a
//     point. MySQL and the extension differ over a point on a side or within
//     rounding of it (up to 7e-9 away over a side 1e-8 long), and over a
//     polygon that crosses itself. So the answer is given for a valid polygon,
//     no side shorter than a ten-millionth of its width, no coordinate past
//     2.5e7 (a map of the world in meters reaches 20,037,508), and a point
//     farther than 1e-7 from every side, or whole numbers of up to
//     six digits, which both compute exactly. Made so, of 1,440,000 cases a
//     version, most of them points on or beside a side, 44% were refused and
//     no answer differed; nor in 480,000 more over polygons up to 8.75e7 wide.
//
// ST_DWithin is written bare in the predicates so that the engine joins a
// table of points to one of polygons as a spatial join: in the engine alone,
// three million by 200 took 1.5 seconds, as the extension's own ST_Contains.

// SpatialRefusal starts every refusal of the macros; the routing port reads
// it to send the statement to MySQL under the spatial veto, not as a fault
// of the copy.
const SpatialRefusal = "the copy does not answer this spatial value as MySQL does"

const (
	spatialRefusalValue = SpatialRefusal + ": it is not a geometry of the kind the function takes here, in SRID 0"
	spatialRefusalShape = SpatialRefusal + ": a polygon that is not valid, a side too short, or a coordinate too large"
	spatialRefusalEdge  = SpatialRefusal + ": a point on a side of the polygon or next to it"
	spatialRefusalText  = SpatialRefusal + ": a number MySQL prints otherwise, or a MULTIPOINT"
)

// spatialMacros need only the engine's own functions.
const spatialMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_st_plain(g) AS (ST_GeomFromWKB(g[5:]));
CREATE OR REPLACE TEMP MACRO _bintrail_st_srid0(g) AS (typeof(g) = 'BLOB' AND g[1:5] = '\x00\x00\x00\x00\x01'::BLOB);
CREATE OR REPLACE TEMP MACRO _bintrail_st_ispoint(g) AS (g[6:9] = '\x01\x00\x00\x00'::BLOB AND octet_length(g) = 25);
CREATE OR REPLACE TEMP MACRO _bintrail_st_shown(t) AS (
  CASE WHEN regexp_matches(t, '[a-z]|(^|[^.0-9])[0-9]{16}') OR contains(t, 'MULTIPOINT') THEN error('` + spatialRefusalText + `')
  ELSE replace(replace(t, ' (', '('), ', ', ',') END
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_astext(g) AS (
  CASE WHEN g IS NULL THEN NULL
  WHEN NOT _bintrail_st_srid0(g) THEN error('` + spatialRefusalValue + `')
  ELSE _bintrail_st_shown(ST_AsText(_bintrail_st_plain(g))) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_coord(g, i) AS (
  CASE WHEN g IS NULL THEN NULL
  WHEN NOT _bintrail_st_srid0(g) OR NOT _bintrail_st_ispoint(g) THEN error('` + spatialRefusalValue + `')
  ELSE CAST(split_part(rtrim(ST_AsText(_bintrail_st_plain(g)), ')')[8:], ' ', i) AS DOUBLE) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_x(g) AS (_bintrail_st_coord(g, 1));
CREATE OR REPLACE TEMP MACRO _bintrail_st_y(g) AS (_bintrail_st_coord(g, 2));
CREATE OR REPLACE TEMP MACRO _bintrail_st_finite(d) AS (
  CASE WHEN d IS NULL OR isfinite(d) THEN d ELSE error('` + spatialRefusalShape + `') END
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_distance(a, b) AS (
  _bintrail_st_finite(sqrt(
    (_bintrail_st_x(a) - _bintrail_st_x(b)) * (_bintrail_st_x(a) - _bintrail_st_x(b))
    + (_bintrail_st_y(a) - _bintrail_st_y(b)) * (_bintrail_st_y(a) - _bintrail_st_y(b))))
);`

// spatialPredicateMacros need DuckDB's spatial extension, and are made once
// it is loaded.
const spatialPredicateMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_st_whole(g) AS (
  NOT regexp_matches(ST_AsText(_bintrail_st_plain(g)), '[.a-z]|[0-9]{7}')
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_reach(x) AS (
  greatest(abs(ST_XMin(x)), abs(ST_XMax(x)), abs(ST_YMin(x)), abs(ST_YMax(x)))
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_polygonok(x) AS (
  ST_IsValid(x) AND _bintrail_st_reach(x) <= 2.5e7
  AND ST_NPoints(ST_RemoveRepeatedPoints(x, 1e-7 * greatest(1, ST_XMax(x) - ST_XMin(x), ST_YMax(x) - ST_YMin(x)))) = ST_NPoints(x)
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_checked(g) AS (
  CASE WHEN g IS NULL THEN NULL
  WHEN NOT _bintrail_st_srid0(g) THEN error('` + spatialRefusalValue + `')
  WHEN _bintrail_st_ispoint(g) THEN
    CASE WHEN _bintrail_st_reach(_bintrail_st_plain(g)) <= 2.5e7 THEN _bintrail_st_plain(g) ELSE error('` + spatialRefusalShape + `') END
  WHEN g[6:9] IN ('\x03\x00\x00\x00'::BLOB, '\x06\x00\x00\x00'::BLOB) THEN
    CASE WHEN _bintrail_st_polygonok(_bintrail_st_plain(g)) THEN _bintrail_st_plain(g) ELSE error('` + spatialRefusalShape + `') END
  ELSE error('` + spatialRefusalValue + `') END
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_edge(a, p) AS (
  ST_Distance(ST_Boundary(_bintrail_st_plain(a)), _bintrail_st_plain(p))
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_contains(a, p) AS (
  ST_DWithin(_bintrail_st_checked(a), _bintrail_st_checked(p), 1e-7)
  AND CASE WHEN a IS NULL OR p IS NULL THEN NULL
  WHEN _bintrail_st_ispoint(a) OR NOT _bintrail_st_ispoint(p) THEN error('` + spatialRefusalValue + `')
  WHEN _bintrail_st_edge(a, p) > 1e-7 THEN TRUE
  WHEN _bintrail_st_whole(a) AND _bintrail_st_whole(p) THEN ST_Contains(_bintrail_st_plain(a), _bintrail_st_plain(p))
  ELSE error('` + spatialRefusalEdge + `') END
);
CREATE OR REPLACE TEMP MACRO _bintrail_st_within(p, a) AS (_bintrail_st_contains(a, p));
CREATE OR REPLACE TEMP MACRO _bintrail_st_intersects(a, b) AS (
  ST_DWithin(_bintrail_st_checked(a), _bintrail_st_checked(b), 1e-7)
  AND CASE WHEN a IS NULL OR b IS NULL THEN NULL
  WHEN _bintrail_st_ispoint(a) = _bintrail_st_ispoint(b) THEN error('` + spatialRefusalValue + `')
  WHEN CASE WHEN _bintrail_st_ispoint(b) THEN _bintrail_st_edge(a, b) ELSE _bintrail_st_edge(b, a) END > 1e-7 THEN TRUE
  WHEN _bintrail_st_whole(a) AND _bintrail_st_whole(b) THEN ST_Intersects(_bintrail_st_plain(a), _bintrail_st_plain(b))
  ELSE error('` + spatialRefusalEdge + `') END
);`
