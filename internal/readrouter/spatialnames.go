package readrouter

import (
	"regexp"
	"strings"
)

// vetoSpatial keeps on the source every statement that calls a spatial
// function of MySQL or MariaDB, or casts a value to a spatial type (#3683).
// The copy holds a spatial column as the source stores it (on MySQL a 4-byte
// SRID followed by WKB) in a plain BLOB, while the copy's engine has a
// GEOMETRY type and functions of its own under some of the same names
// (st_astext, st_aswkb, st_asbinary, st_aswkt, st_geomfromwkb, ...).
// Measured on DuckDB 1.5.6 against MySQL 8.0.46 and 8.4.13 and MariaDB
// 10.11 and 11.4, every such statement failed on the copy (its functions take
// a GEOMETRY, not a BLOB, and the bytes are not WKB), so the copy's refusal
// handed it to the source and no client saw another answer. The veto does not
// rely on that failure: an engine or an extension whose function of the same
// name takes the bytes would answer otherwise without an error. The one
// exception is MariaDB's X and Y, left off the list (mariadbSpatialNames):
// for those two the copy's failure is the guard, and the integration tests
// count it, so a copy that gains a function x or y is caught there. It is
// not relaxed for an expensive statement (heavyRelaxes).
//
// The calls whose answer the copy gives as MySQL 8 does, over geometries in
// SRID 0, are written as macros of its own before this veto reads the
// statement (CopyOptions.MySQLSpatial, spatialcopy.go, #3711).
const vetoSpatial = "spatial function or cast to a spatial type (ST_*, Point, MBR*, CAST AS POINT, ...): answered by the source, the copy holds geometry as plain bytes"

// spatialNames are MySQL's spatial functions whose names do not start with
// ST_ or MBR: the constructors (Point, LineString, ...) and, for the MySQL
// test that reads the help tables, the MBR relations, the same names on MySQL
// 8.0.46 and 8.4.13 (the spatial categories of their help tables,
// mysql.help_topic). Every ST_ and MBR name is matched by its prefix
// (spatialCall), so a function a later version adds under either is vetoed
// with no change here. MySQL 8.0 removed the names without a prefix
// (AsText, Contains, X, ...), which MariaDB still has (mariadbSpatialNames).
// TestIntegrationSpatialStaysOnMySQL calls each name on a real server and
// compares the list with that server's help tables.
var spatialNames = []string{
	"Point", "LineString", "Polygon",
	"MultiPoint", "MultiLineString", "MultiPolygon",
	"GeomCollection", "GeometryCollection",
	"MBRContains", "MBRCoveredBy", "MBRCovers", "MBRDisjoint", "MBREquals",
	"MBRIntersects", "MBROverlaps", "MBRTouches", "MBRWithin",
}

// mariadbSpatialNames are MariaDB's spatial functions with no ST_ or MBR
// prefix that MySQL 8 does not have (MySQL's own are in spatialNames): the
// names of the "Geographic Features" help category of MariaDB 10.11.20 and
// 11.4.14, both the same, without the topics that are not functions and
// without X and Y (below). TestIntegrationSpatialStaysOnSourceMariaDB
// compares the list with that category on every MariaDB the CI runs (10.11,
// 11.4, 11.8 and 12.3).
//
// X and Y are left out: x(a, b) is also a table name with its column list
// (FROM (...) AS x(a, b), WITH x(n) AS ...), which the copy answers as the
// source does, and the copy's engine has no function x or y, so a MariaDB
// X(g) fails there and goes to the source (measured on DuckDB 1.5.6). The
// same cost is accepted on purpose for every other name: a CTE or a derived
// table named after one of them with its column list (WITH area(n) AS ...)
// is held on the source, which answers it as the copy would have. LENGTH is
// not on the list either: it is no spatial function, but the string function
// on both servers (MariaDB's spatial length is GLENGTH), held to its own
// rules (LengthVeto).
//
// They are vetoed whatever the source, since the router does not know which
// it is. On MySQL that costs nothing: none is a function there (MySQL 8.0.46
// and 8.4.13 answer 1305, or a syntax error, 1064, for CONTAINS and SRID,
// which its grammar reserves; measured by the MySQL test), so a statement
// calling one either fails on MySQL whatever the router does, or calls a
// stored function of that name, which the copy cannot run either.
var mariadbSpatialNames = []string{
	"Area", "AsBinary", "AsText", "AsWKB", "AsWKT", "Boundary", "Buffer", "Centroid",
	"Contains", "ConvexHull", "Crosses", "Dimension", "Disjoint", "EndPoint", "Envelope",
	"Equals", "ExteriorRing", "GeomCollFromText", "GeomCollFromWKB",
	"GeometryCollectionFromText", "GeometryCollectionFromWKB", "GeometryFromText",
	"GeometryFromWKB", "GeometryN", "GeometryType", "GeomFromText", "GeomFromWKB",
	"GLength", "InteriorRingN", "Intersects", "IsClosed", "IsEmpty", "IsRing", "IsSimple",
	"LineFromText", "LineFromWKB", "LineStringFromText", "LineStringFromWKB",
	"MLineFromText", "MLineFromWKB", "MPointFromText", "MPointFromWKB", "MPolyFromText",
	"MPolyFromWKB", "MultiLineStringFromText", "MultiLineStringFromWKB",
	"MultiPointFromText", "MultiPointFromWKB", "MultiPolygonFromText",
	"MultiPolygonFromWKB", "NumGeometries", "NumInteriorRings", "NumPoints", "Overlaps",
	"PointFromText", "PointFromWKB", "PointN", "PointOnSurface", "PolyFromText",
	"PolyFromWKB", "PolygonFromText", "PolygonFromWKB", "SRID", "StartPoint", "Touches",
	"Within",
}

// SpatialFunctionNames returns MySQL's spatial functions vetoSpatial lists by
// name (spatialNames), for a test that calls each one on a real server. The
// ST_ functions are matched by prefix and are not in it.
func SpatialFunctionNames() []string {
	return append([]string(nil), spatialNames...)
}

// MariaDBSpatialFunctionNames returns the spatial functions only MariaDB has
// that vetoSpatial lists by name (mariadbSpatialNames).
func MariaDBSpatialFunctionNames() []string {
	return append([]string(nil), mariadbSpatialNames...)
}

// spatialCall finds a call of a spatial function in the text the veto list
// reads (scan's blankedCopy: comments removed, string literals blanked,
// backtick-quoted names in double quotes). The name may be quoted
// (`ST_AsText` (g) is MySQL's function: MySQL 8.0.46 and 8.4.13 answer it as
// ST_AsText(g)). It may be qualified too: MySQL reads db.ST_AsText(g) as a
// stored function of schema db, not the built-in, so holding it on the
// source is caution with no cost (the copy cannot run a stored function).
// Quoted, it is the whole quoted name, so `my point`(a) is not matched;
// bare, it does not follow a character of a longer name (a letter, a digit,
// _, $ or one outside ASCII, which MySQL takes in a name) or a quote, so
// st_name, point_x, my_point( and a$point( are not matched. It is followed by
// the white space MySQL takes before a parenthesis and the parenthesis
// (callOpen), so a column named point is not either. ST_ and MBR are
// prefixes: mbrcontains2( is matched, a stored function the copy cannot run.
var spatialCall = func() *regexp.Regexp {
	names := `st_\w*|mbr\w*|` + strings.ToLower(strings.Join(append(append([]string(nil), spatialNames...), mariadbSpatialNames...), "|"))
	return regexp.MustCompile(`(?i)(?:^|[^\w"\x60$[:^ascii:]])(?:"(?:` + names + `)"|(?:` + names + `))` + callOpen)
}()

// spatialTypeName is a spatial type a CAST or a CONVERT may name: MySQL takes
// the subtypes as a target since 8.0.24, and GEOMETRY is listed too, which
// MySQL refuses as a target, so that the copy is never sent it either.
const spatialTypeName = `(?:point|linestring|polygon|multipoint|multilinestring|multipolygon|geomcollection|geometrycollection|geometry)`

var (
	// castOpen opens a CAST or a CONVERT call; callsOf drops one that ends a
	// longer name.
	castOpen = regexp.MustCompile(`(?i)\b(?:cast|convert)` + callOpen)
	// castToSpatial is the body of CAST(x AS POINT): the type the whole
	// body ends with, so a subquery's alias (CAST((SELECT a AS point) AS
	// CHAR)) is not it.
	castToSpatial = regexp.MustCompile(`(?i)(?:^|[^\w"$])as[\s\v]+` + spatialTypeName + `[\s\v]*$`)
	// spatialTypeArg is the second argument of CONVERT(x, POINT).
	spatialTypeArg = regexp.MustCompile(`(?i)^` + spatialTypeName + `$`)
)

// spatialCast reports whether blanked casts or converts a value to a spatial
// type (CAST(g AS POINT), CONVERT(g, POLYGON)), which the copy, holding the
// value as plain bytes, cannot do as MySQL does. A bare alias (SELECT g AS
// point) is not a cast. A call whose parenthesis does not close is left to
// MySQL's own error.
func spatialCast(blanked string) bool {
	for _, l := range callsOf(castOpen, blanked) {
		body, ok := quotedClosingBody(blanked, l[1])
		if !ok {
			continue
		}
		if castToSpatial.MatchString(body) {
			return true
		}
		if args, ok := quotedTopLevelArgs(body); ok && len(args) == 2 && spatialTypeArg.MatchString(strings.TrimSpace(args[1])) {
			return true
		}
	}
	return false
}

// quotedClosingBody is closingBody (the text from i to the parenthesis that
// closes the one before i) reading a double-quoted name as one word: in the
// text the veto list reads, a backtick-quoted name is written in double
// quotes, and it may hold a parenthesis or a comma (`a)b`, `a,b`) that is no
// part of the call. scan refuses a name that holds a double quote, and
// blanks every string literal to two single quotes, so a double quote always opens a name
// that the next one closes. The shared closingBody and topLevelArgs are left
// as they are: the checks that use them read other calls.
func quotedClosingBody(s string, i int) (string, bool) {
	depth := 1
	for j := i; j < len(s); j++ {
		switch s[j] {
		case '"':
			k := strings.IndexByte(s[j+1:], '"')
			if k < 0 {
				return "", false
			}
			j += k + 1
		case '(':
			depth++
		case ')':
			if depth--; depth == 0 {
				return s[i:j], true
			}
		}
	}
	return "", false
}

// quotedTopLevelArgs is topLevelArgs (a call's body split at the commas
// outside parentheses, each argument trimmed) reading a double-quoted name
// as one word, as quotedClosingBody does.
func quotedTopLevelArgs(body string) ([]string, bool) {
	if strings.TrimSpace(body) == "" {
		return nil, true
	}
	var args []string
	depth, start := 0, 0
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '"':
			k := strings.IndexByte(body[i+1:], '"')
			if k < 0 {
				return nil, false
			}
			i += k + 1
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				args = append(args, strings.TrimSpace(body[start:i]))
				start = i + 1
			}
		}
	}
	args = append(args, strings.TrimSpace(body[start:]))
	for _, a := range args {
		if a == "" {
			return nil, false
		}
	}
	return args, true
}
