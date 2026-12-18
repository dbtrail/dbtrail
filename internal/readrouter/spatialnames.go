package readrouter

import (
	"regexp"
	"strings"
)

// vetoSpatial keeps on MySQL every statement that calls one of MySQL's
// spatial functions (#3683). The copy holds a spatial column as MySQL stores
// it, a 4-byte SRID followed by WKB, in a plain BLOB, while the copy's
// engine (DuckDB 1.5.6) has functions of its own under some of MySQL's names
// (st_astext, st_aswkb, st_asbinary, st_aswkt, st_geomfromwkb, ...) and a
// GEOMETRY type of its own. Such a call can fail on the copy, or answer with
// other bytes or another text than MySQL without an error, which the copy's
// refusal cannot catch. It is not relaxed for an expensive statement
// (heavyRelaxes): the copy has no spatial function that answers as MySQL's.
const vetoSpatial = "spatial function (ST_*, Point, MBR*, ...): answered by MySQL, the copy holds geometry as plain bytes"

// spatialNames are MySQL's spatial functions whose names do not start with
// ST_: the constructors (Point, LineString, ...) and the MBR relations, the
// same names on MySQL 8.0.46 and 8.4.13 (the spatial categories of their help
// tables, mysql.help_topic). Every ST_ name is matched by its prefix
// (spatialCall), so a function a later MySQL adds under ST_ is vetoed with no
// change here. The pre-8.0 names without the prefix (AsText, Contains,
// GeomFromText, X, ...) were removed in MySQL 8.0 and are not listed: MySQL
// answers them with error 1305, as for any function it does not have.
// TestIntegrationSpatialStaysOnMySQL calls each name on a real server and
// compares the list with that server's help tables.
var spatialNames = []string{
	"Point", "LineString", "Polygon",
	"MultiPoint", "MultiLineString", "MultiPolygon",
	"GeomCollection", "GeometryCollection",
	"MBRContains", "MBRCoveredBy", "MBRCovers", "MBRDisjoint", "MBREquals",
	"MBRIntersects", "MBROverlaps", "MBRTouches", "MBRWithin",
}

// SpatialFunctionNames returns the spatial functions vetoSpatial lists by
// name (spatialNames), for a test that calls each one on a real server. The
// ST_ functions are matched by prefix and are not in it.
func SpatialFunctionNames() []string {
	return append([]string(nil), spatialNames...)
}

// spatialCall finds a call of a spatial function in the text the veto list
// reads (scan's blankedCopy: comments removed, string literals blanked,
// backtick-quoted names in double quotes). The name may be quoted
// (`ST_AsText` (g) is MySQL's function: MySQL 8.0.46 and 8.4.13 answer it as
// ST_AsText(g)) and qualified (db.ST_AsText(g)). Quoted, it is the whole
// quoted name, so `my point`(a) is not matched; bare, it does not follow a
// character of a longer name (a letter, a digit, _, $ or one outside ASCII,
// which MySQL takes in a name) or a quote, so st_name, point_x, my_point(,
// a$point( and mbrcontains2( are not matched. It is followed by the white
// space MySQL takes before a parenthesis and the parenthesis (callOpen), so
// a column named point is not either.
var spatialCall = func() *regexp.Regexp {
	names := `st_\w*|` + strings.ToLower(strings.Join(spatialNames, "|"))
	return regexp.MustCompile(`(?i)(?:^|[^\w"\x60$[:^ascii:]])(?:"(?:` + names + `)"|(?:` + names + `))` + callOpen)
}()
