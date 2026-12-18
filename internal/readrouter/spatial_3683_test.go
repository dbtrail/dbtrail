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

// A statement that calls a MySQL spatial function is held on MySQL (#3683),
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
		// White space MySQL takes before the parenthesis, and a comment there.
		"SELECT ST_AsText (g) FROM t",
		"SELECT ST_AsText\t(g) FROM t",
		"SELECT ST_AsText\n(g) FROM t",
		"SELECT ST_AsText\v(g) FROM t",
		"SELECT ST_AsText/**/(g) FROM t",
		"SELECT ST_AsText /* why */ (g) FROM t",
		// Qualified, the qualifier bare or quoted.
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
		// A name that is ST_ alone: over-vetoed, on purpose.
		"SELECT st_(1) FROM t",
	}
	for _, name := range mysqlSpatialNonST {
		cases = append(cases,
			"SELECT "+name+"(a, b) FROM t",
			"SELECT "+strings.ToLower(name)+"(a, b) FROM t",
			"SELECT "+strings.ToUpper(name)+" (a, b) FROM t",
			"SELECT `db`."+name+"(a, b) FROM t")
	}
	for _, stmt := range cases {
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
	if heavyRelaxes[vetoSpatial] {
		t.Errorf("heavyRelaxes lets an expensive statement past %q", vetoSpatial)
	}
}

// A backtick-quoted name before a parenthesis is MySQL's function
// (`ST_AsText` (g) is ST_AsText(g) on MySQL 8.0.46 and 8.4.13). Such a
// statement is held on MySQL by the veto on every quoted name before a
// parenthesis (vetoNameCall), which is read before the list; the list's own
// pattern holds it too, for the day that veto is narrowed.
func TestVetoSpatial_quotedName(t *testing.T) {
	for _, stmt := range []string{
		"SELECT `ST_AsText`(g) FROM t",
		"SELECT `ST_AsText` (g) FROM t",
		"SELECT `db`.`ST_X`(g) FROM t",
		"SELECT `Point`(1, 2) FROM t",
		"SELECT `mbrwithin` (a, b) FROM t",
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
	} {
		if spatialCall.MatchString(scan(stmt).blankedCopy) {
			t.Errorf("%q: the spatial pattern matches %q", stmt, scan(stmt).blankedCopy)
		}
	}
}

// A spatial call is named even beside another veto (it is first on the list),
// so the reason a statement went to MySQL names it.
func TestVetoSpatial_namedFirst(t *testing.T) {
	for _, stmt := range []string{
		"SELECT GROUP_CONCAT(ST_AsText(g)) FROM t",
		"SELECT ST_AsText(g) FROM t WHERE name LIKE 'a%'",
		"SELECT ST_AsText(g) FROM t UNION SELECT ST_AsText(g) FROM u",
	} {
		if got := Veto(stmt); got != vetoSpatial {
			t.Errorf("Veto(%q) = %q, want %q", stmt, got, vetoSpatial)
		}
	}
}

// What is not a call of a spatial function is not held by this veto: a
// name inside a string or a comment, a column of a spatial-sounding name, a
// longer word, a function of the copy whose name starts the same way. Each
// of these is held by nothing at all.
func TestVetoSpatial_notCalls(t *testing.T) {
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
		"SELECT point, polygon, linestring FROM t",
		"SELECT `point`, `ST_AsText` FROM t",
		"SELECT t.point FROM t",
		"SELECT g FROM t",
		"SELECT mbrcontains FROM t",
		"SELECT id FROM point",
		// The same letters inside a longer name.
		"SELECT points(a) FROM t",
		"SELECT my_point(a, b) FROM t",
		"SELECT first_st_x(a) FROM t",
		"SELECT mbrcontains2(a, b) FROM t",
		"SELECT pointx(a) FROM t",
		"SELECT xst_astext(a) FROM t",
		"SELECT a$point(a) FROM t",
	} {
		if got := Veto(stmt); got != "" {
			t.Errorf("Veto(%q) = %q, want none", stmt, got)
		}
		if got := VetoOpts(stmt, portOpts); got != "" {
			t.Errorf("VetoOpts(%q, port) = %q, want none", stmt, got)
		}
	}
	// Held, but by another veto than this one: the name is read as MySQL
	// reads it (one longer word, or MySQL's own comment).
	for _, stmt := range []string{
		"SELECT 1point(a) FROM t",
		"SELECT id FROM t # ST_SRID(g)\n",
		"SELECT id FROM t WHERE x = \"ST_AsText(g)\"",
	} {
		if got := Veto(stmt); got == vetoSpatial {
			t.Errorf("Veto(%q) = %q, want another veto or none", stmt, got)
		}
	}
}
