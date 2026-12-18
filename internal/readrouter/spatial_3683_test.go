package readrouter

import (
	"strings"
	"testing"
)

// The spatial functions MySQL 8.0 and 8.4 have under a name that does not
// start with ST_, written out here rather than read from spatialNames, so a
// name dropped from the list fails this test.
var mysqlSpatialNonST = []string{
	"Point", "LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon",
	"GeomCollection", "GeometryCollection",
	"MBRContains", "MBRCoveredBy", "MBRCovers", "MBRDisjoint", "MBREquals",
	"MBRIntersects", "MBROverlaps", "MBRTouches", "MBRWithin",
}

// MariaDB's names without a prefix, written out here too (all of
// mariadbSpatialNames; the MariaDB integration test compares that list with
// the server's help tables). MBREqual is MariaDB's spelling, matched by the
// MBR prefix.
var mariadbSpatialNonST = []string{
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
	"Within", "MBREqual",
}

// spatialHeld checks that every way the router reads stmt holds it under the
// spatial veto: under any options and whatever its plan.
func spatialHeld(t *testing.T, stmt string) {
	t.Helper()
	if got := Veto(stmt); got != vetoSpatial {
		t.Errorf("Veto(%q) = %q, want %q", stmt, got, vetoSpatial)
	}
	if got := VetoOpts(stmt, portOpts); got != vetoSpatial {
		t.Errorf("VetoOpts(%q, port) = %q, want %q", stmt, got, vetoSpatial)
	}
	if got := VetoOpts(stmt, CopyOptions{LikeIgnoresCase: true}); got != vetoSpatial {
		t.Errorf("VetoOpts(%q, LikeIgnoresCase) = %q, want %q", stmt, got, vetoSpatial)
	}
	if got := HardVetoOpts(stmt, portOpts); got != vetoSpatial {
		t.Errorf("HardVetoOpts(%q) = %q, want %q: an expensive statement must not be let past it", stmt, got, vetoSpatial)
	}
}

// A statement that calls a spatial function is held on the source (#3683),
// under any options and whatever its plan: the veto is not one an expensive
// statement is let past.
func TestVetoSpatial_calls(t *testing.T) {
	cases := []string{
		// Case.
		"SELECT ST_AsText(g) FROM t",
		"SELECT st_astext(g) FROM t",
		"SELECT ST_ASTEXT(g) FROM t",
		"SELECT St_AsText(g) FROM t",
		"SELECT ST_SRID(g), ST_X(g), ST_Y(g) FROM t",
		"SELECT ST_AsWKB(g) FROM t",
		"SELECT ST_GeomFromWKB(g) FROM t",
		"SELECT ST_Distance_Sphere(a, b) FROM t",
		"SELECT ST_Collect(g) FROM t GROUP BY k",
		// White space MySQL takes before the parenthesis, and a comment there
		// (removed before the list is read, as MySQL skips it).
		"SELECT ST_AsText (g) FROM t",
		"SELECT ST_AsText\t(g) FROM t",
		"SELECT ST_AsText\n(g) FROM t",
		"SELECT ST_AsText\v(g) FROM t",
		"SELECT ST_AsText/**/(g) FROM t",
		"SELECT ST_AsText /* why */ (g) FROM t",
		"SELECT ST_AsText -- why\n(g) FROM t",
		"SELECT/**/ST_X(g) FROM t",
		// Qualified, the qualifier bare or quoted: a stored function of that
		// schema to MySQL, which the copy cannot run either.
		"SELECT db.ST_AsText(g) FROM t",
		"SELECT `db`.ST_X(g) FROM t",
		"SELECT db . ST_SRID(g) FROM t",
		// Anywhere in the statement.
		"SELECT id FROM t WHERE ST_Contains(a, b)",
		"SELECT id FROM t WHERE MBRWithin(g, @x) ORDER BY id",
		"SELECT id FROM t ORDER BY ST_Distance(g, p)",
		"SELECT k, count(*) FROM t GROUP BY k HAVING max(ST_Area(g)) > 1",
		"SELECT a.id FROM a JOIN b ON ST_Intersects(a.g, b.g)",
		"SELECT * FROM (SELECT id, ST_SRID(g) AS s FROM t) d",
		"WITH c AS (SELECT ST_AsText(g) AS w FROM t) SELECT w FROM c",
		"SELECT id FROM t WHERE id IN (SELECT id FROM u WHERE ST_IsValid(g))",
		"(SELECT ST_AsText(g) FROM t)",
		// A prepared statement's template.
		"SELECT ST_AsText(g) FROM t WHERE id > ? AND k = ?",
		"SELECT id FROM t WHERE MBRContains(g, Point(?, ?))",
		// Prefixes: ST_ alone, and an MBR name MySQL does not have, are held
		// too (on MySQL each is a stored function the copy cannot run).
		"SELECT st_(1) FROM t",
		"SELECT mbrcontains2(a, b) FROM t",
		"SELECT MBREqual(a, b) FROM t",
	}
	// Every name the code lists, and every name written out above: a name
	// dropped from the code's list fails one way, a name the code adds that
	// the pattern does not match fails the other.
	names := append(append(SpatialFunctionNames(), MariaDBSpatialFunctionNames()...), mysqlSpatialNonST...)
	names = append(names, mariadbSpatialNonST...)
	for _, name := range names {
		cases = append(cases,
			"SELECT "+name+"(a, b) FROM t",
			"SELECT "+strings.ToLower(name)+"(a, b) FROM t",
			"SELECT "+strings.ToUpper(name)+" (a, b) FROM t",
			"SELECT `db`."+name+"(a, b) FROM t")
	}
	for _, stmt := range cases {
		spatialHeld(t, stmt)
	}
	if heavyRelaxes[vetoSpatial] {
		t.Errorf("heavyRelaxes lets an expensive statement past %q", vetoSpatial)
	}
	// The code's lists are the ones written out here (MBREqual, matched by
	// the MBR prefix, is on no list of the code).
	inCode := map[string]bool{}
	for _, name := range append(SpatialFunctionNames(), MariaDBSpatialFunctionNames()...) {
		inCode[name] = true
		if strings.EqualFold(name, "length") || strings.EqualFold(name, "x") || strings.EqualFold(name, "y") {
			t.Errorf("%s is on a list: it is left out on purpose (spatialnames.go)", name)
		}
	}
	written := 0
	for _, name := range append(append([]string(nil), mysqlSpatialNonST...), mariadbSpatialNonST...) {
		if name == "MBREqual" {
			continue
		}
		written++
		if !inCode[name] {
			t.Errorf("%s is written out in this test but on no list of the code", name)
		}
	}
	if written != len(inCode) {
		t.Errorf("the code lists %d names, this test writes out %d", len(inCode), written)
	}
}

// The column list of a CTE or a derived table named after a spatial
// function is held too: a cost accepted on purpose (spatialnames.go), the
// source answering it as the copy would have. X and Y are the exception.
func TestVetoSpatial_tableNamedLikeAFunction(t *testing.T) {
	for _, stmt := range []string{
		"WITH area(n) AS (SELECT 1) SELECT n FROM area",
		"SELECT v FROM (SELECT k FROM t) AS envelope(v)",
	} {
		spatialHeld(t, stmt)
	}
}

// A CAST or a CONVERT to a spatial type is held as a spatial call is: MySQL
// 8.0.24 and later cast a geometry to a subtype, which the copy, holding the
// bytes, cannot do as MySQL does.
func TestVetoSpatial_casts(t *testing.T) {
	cases := []string{
		"SELECT CAST(g AS POINT) FROM t",
		"SELECT cast(g as point) FROM t",
		"SELECT CAST (g AS LineString) FROM t",
		"SELECT CAST(g AS POLYGON) FROM t",
		"SELECT CAST(g AS MULTIPOINT) FROM t",
		"SELECT CAST(g AS MULTILINESTRING) FROM t",
		"SELECT CAST(g AS MULTIPOLYGON) FROM t",
		"SELECT CAST(g AS GEOMCOLLECTION) FROM t",
		"SELECT CAST(g AS GEOMETRYCOLLECTION) FROM t",
		"SELECT CAST(g AS GEOMETRY) FROM t",
		"SELECT CAST(g\vAS\vPOINT\v) FROM t",
		"SELECT CONVERT(g, POINT) FROM t",
		"SELECT convert( g , polygon ) FROM t",
		"SELECT id FROM t WHERE CAST(CASE WHEN a THEN g ELSE h END AS POINT) IS NULL",
		"SELECT CAST(CAST(g AS POINT) AS CHAR) FROM t",
		"SELECT * FROM (SELECT CONVERT(g, MULTIPOINT) AS m FROM t) d",
		"SELECT CAST(g AS POINT) FROM t WHERE k = ?",
		// A comment anywhere in the cast: MySQL skips it.
		"SELECT CAST(g AS/**/POINT) FROM t",
		"SELECT CAST(g AS -- c\nPOINT) FROM t",
		"SELECT CAST(g AS POINT /* c */) FROM t",
		"SELECT CONVERT(g, /* c */ POLYGON) FROM t",
		// Expressions and more than one call.
		"SELECT CONVERT(IF(a, g, h), POINT) FROM t",
		"SELECT CONVERT(COALESCE(g, h), POINT) FROM t",
		"SELECT CAST(CAST(g AS CHAR) AS POINT) FROM t",
		"SELECT CAST(a AS CHAR), CONVERT(g, POINT) FROM t",
		// A backtick-quoted name holding a comma or a parenthesis is one
		// word: it does not end the call or split its arguments.
		"SELECT CONVERT(`a,b`, POINT) FROM t",
		"SELECT CAST(`a)b` AS POINT) FROM t",
		"SELECT CAST(`a(b` AS POINT) FROM t",
		"SELECT CONVERT(`t`.`x,y`, MULTIPOINT) FROM t",
	}
	for _, stmt := range cases {
		if !spatialCast(scan(stmt).blankedCopy) {
			t.Errorf("spatialCast(%q) = false", stmt)
		}
		spatialHeld(t, stmt)
	}
	for _, stmt := range []string{
		"SELECT g AS point FROM t",
		"SELECT * FROM (SELECT g AS point FROM t) d",
		"SELECT CAST((SELECT g AS point FROM t LIMIT 1) AS CHAR) FROM t",
		"SELECT CAST(a AS CHAR) AS point FROM t",
		"SELECT CONVERT(a, CHAR) AS polygon FROM t",
		"SELECT CONVERT(a USING utf8mb4) FROM t",
		"SELECT CAST(a AS DECIMAL(10, 2)) FROM t",
		"SELECT CAST('POINT' AS CHAR) FROM t",
		"SELECT CAST(a AS pointx) FROM t",
		"SELECT mycast(a AS point) FROM t",
		"SELECT CAST(a AS point",
		// A quoted name that only looks like a cast's end.
		"SELECT CAST(`x AS point` AS CHAR) FROM t",
		"SELECT CONVERT(a, `point`) FROM t",
	} {
		if spatialCast(scan(stmt).blankedCopy) {
			t.Errorf("spatialCast(%q) = true", stmt)
		}
		if got := Veto(stmt); got == vetoSpatial {
			t.Errorf("Veto(%q) = %q", stmt, got)
		}
	}
}

// A backtick-quoted name before a parenthesis is MySQL's function
// (`ST_AsText` (g) is ST_AsText(g) on MySQL 8.0.46 and 8.4.13). Such a
// statement is held on the source by the veto on every quoted name before a
// parenthesis (vetoNameCall), which is read before the list; the list's own
// pattern holds it too, for the day that veto is narrowed.
func TestVetoSpatial_quotedName(t *testing.T) {
	for _, stmt := range []string{
		"SELECT `ST_AsText`(g) FROM t",
		"SELECT `ST_AsText` (g) FROM t",
		"SELECT `db`.`ST_X`(g) FROM t",
		"SELECT `Point`(1, 2) FROM t",
		"SELECT `mbrwithin` (a, b) FROM t",
		"SELECT `AsText`(g) FROM t",
	} {
		for _, hard := range []bool{false, true} {
			if got := vetoOpts(stmt, portOpts, hard); got != vetoNameCall {
				t.Errorf("vetoOpts(%q, heavy=%v) = %q, want %q", stmt, hard, got, vetoNameCall)
			}
		}
		if !spatialCall.MatchString(scan(stmt).blankedCopy) {
			t.Errorf("%q: the spatial pattern does not match %q", stmt, scan(stmt).blankedCopy)
		}
	}
	for _, stmt := range []string{
		"SELECT `my point`(a) FROM t",
		"SELECT `a st_x` (a) FROM t",
		"SELECT `pointx`(a) FROM t",
		// A quoted alias that spells a call: the quote is the whole name.
		"SELECT a AS `point(x)` FROM t",
		"SELECT a AS `ST_X(g)` FROM t",
	} {
		if spatialCall.MatchString(scan(stmt).blankedCopy) {
			t.Errorf("%q: the spatial pattern matches %q", stmt, scan(stmt).blankedCopy)
		}
	}
}

// A spatial call is named even beside another veto of the list (it is first
// on it), so the reason a statement went to the source names it. A check
// read before the list names its own reason.
func TestVetoSpatial_namedFirst(t *testing.T) {
	for _, stmt := range []string{
		"SELECT GROUP_CONCAT(ST_AsText(g)) FROM t",
		"SELECT GROUP_CONCAT(CAST(g AS POINT)) FROM t",
		"SELECT CONVERT(g, POINT) FROM t WHERE name LIKE 'a%'",
		"SELECT ST_AsText(g) FROM t WHERE name LIKE 'a%'",
		"SELECT ST_AsText(g) FROM t UNION SELECT ST_AsText(g) FROM u",
	} {
		if got := Veto(stmt); got != vetoSpatial {
			t.Errorf("Veto(%q) = %q, want %q", stmt, got, vetoSpatial)
		}
	}
	// An executable comment is MySQL's code: held, under its own reason.
	for _, stmt := range []string{
		"SELECT /*!80000 ST_AsText(g), */ id FROM t",
		"SELECT /*+ NO_INDEX(t) */ ST_AsText(g) FROM t",
	} {
		if got := Veto(stmt); got != vetoHintComment {
			t.Errorf("Veto(%q) = %q, want %q", stmt, got, vetoHintComment)
		}
	}
}

// What is not a call of a spatial function or a cast to a spatial type is
// not held by this veto: a name inside a string or a comment, a column of a
// spatial-sounding name, a longer word, a table named x with its columns.
func TestVetoSpatial_notCalls(t *testing.T) {
	free := func(stmt string) {
		t.Helper()
		b := scan(stmt).blankedCopy
		if spatialCall.MatchString(b) || spatialCast(b) {
			t.Errorf("%q (read as %q): matched as a spatial call or cast", stmt, b)
		}
	}
	// Held by nothing at all.
	for _, stmt := range []string{
		"",
		"SELECT count(*) FROM t",
		// Inside a string literal or a comment.
		"SELECT 'ST_AsText(g)' FROM t",
		"SELECT id FROM t WHERE note = 'Point(1, 2)'",
		"SELECT id FROM t WHERE note = 'it''s ST_X(g)'",
		"SELECT id /* ST_AsText(g) */ FROM t",
		"SELECT id FROM t -- ST_SRID(g)\nWHERE id > 3",
		// Columns and tables without a parenthesis after them.
		"SELECT st_name, point_x, x FROM t",
		"SELECT point, polygon, linestring, astext, srid FROM t",
		"SELECT `point`, `ST_AsText` FROM t",
		"SELECT t.point FROM t",
		"SELECT g FROM t",
		"SELECT mbrcontains FROM t",
		"SELECT id FROM point",
		// The same letters inside a longer name.
		"SELECT points(a) FROM t",
		"SELECT my_point(a, b) FROM t",
		"SELECT first_st_x(a) FROM t",
		"SELECT pointx(a) FROM t",
		"SELECT xst_astext(a) FROM t",
		"SELECT a$point(a) FROM t",
		"SELECT myarea(a) FROM t",
		// X and Y are left out: a table named x or y with its columns.
		"SELECT v FROM (SELECT k FROM t) AS x(v)",
		"SELECT v FROM (SELECT k FROM t) y (v)",
		"WITH x(n) AS (SELECT 1) SELECT n FROM x",
		// LENGTH is the string function on both servers.
		"SELECT length(name) FROM t",
	} {
		free(stmt)
		if got := Veto(stmt); got != "" {
			t.Errorf("Veto(%q) = %q, want none", stmt, got)
		}
	}
	// Not matched by this veto, but held by another one (asserted, so a
	// change of that one shows here): the name is read as MySQL reads it.
	for _, c := range []struct{ stmt, by string }{
		{"SELECT id FROM t # ST_SRID(g)\n", vetoHash},
		{"SELECT id FROM t WHERE x = \"ST_AsText(g)\"", "double-quoted string literal"},
		{"SELECT ñpoint(a) FROM t", ""},
	} {
		free(c.stmt)
		got := Veto(c.stmt)
		if c.by != "" && got != c.by {
			t.Errorf("Veto(%q) = %q, want %q", c.stmt, got, c.by)
		}
		if got == vetoSpatial {
			t.Errorf("Veto(%q) = %q", c.stmt, got)
		}
	}
	// 1point( is one name to MySQL, and the copy reads it as a number:
	// held, but not as a spatial call.
	free("SELECT 1point(a) FROM t")
	if got := Veto("SELECT 1point(a) FROM t"); got == "" || got == vetoSpatial {
		t.Errorf("Veto(1point(a)) = %q, want another veto", got)
	}
}
