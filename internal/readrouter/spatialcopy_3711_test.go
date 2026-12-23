package readrouter

import (
	"strings"
	"testing"
)

// spatialOpts is the routing port's options for a statement sent as text over
// a MySQL source.
var spatialOpts = func() CopyOptions {
	o := portOpts
	o.MySQLDivision, o.MySQLSpatial = true, true
	return o
}()

const (
	pt12 = "from_hex('000000000101000000000000000000F03F0000000000000040')"
	sq   = "from_hex('0000000001030000000100000005000000" +
		"00000000000000000000000000000000" + "00000000000010400000000000000000" +
		"00000000000010400000000000001040" + "00000000000000000000000000001040" +
		"00000000000000000000000000000000')"
	sqText = "ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))')"
)

// What the copy is sent: the statement with its spatial calls written as the
// copy's macros, and nothing else changed.
func TestSpatialForCopy(t *testing.T) {
	for stmt, want := range map[string]string{
		"SELECT id, ST_AsText(g) FROM p":                              "SELECT id, _bintrail_st_astext(g) FROM p",
		"SELECT ST_AsText(g) AS g FROM p":                             "SELECT _bintrail_st_astext(g) AS g FROM p",
		"SELECT ST_AsText(g) g FROM p":                                "SELECT _bintrail_st_astext(g) g FROM p",
		"SELECT st_ASTEXT\n ( `p` . `g` ) t FROM `p`":                 `SELECT _bintrail_st_astext("p" . "g") t FROM "p"`,
		"SELECT/**/ST_X(/* the point */g)/**/,1 FROM p":               "SELECT/**/ _bintrail_st_x(g)/**/,1 FROM p",
		"SELECT ST_X(-- c\ng) FROM p":                                 "SELECT _bintrail_st_x(g) FROM p",
		"SELECT ST_X(g), ST_Y(db.p.g) FROM p;":                        "SELECT _bintrail_st_x(g), _bintrail_st_y(db.p.g) FROM p;",
		"SELECT ST_X(g) AS x, ST_Y(g) AS y FROM p ORDER BY x, y DESC": "SELECT _bintrail_st_x(g) AS x, _bintrail_st_y(g) AS y FROM p ORDER BY x, y DESC",
		// A column named as a function, or as one of its results.
		"SELECT ST_X(x) FROM p":                 "SELECT _bintrail_st_x(x) FROM p",
		"SELECT st_x, ST_X(st_x) FROM p":        "SELECT st_x, _bintrail_st_x(st_x) FROM p",
		"SELECT ST_X(`a,b)`) FROM p":            `SELECT _bintrail_st_x("a,b)") FROM p`,
		"SELECT ST_AsText(g), 'ST_X(g)' FROM p": "SELECT _bintrail_st_astext(g), 'ST_X(g)' FROM p",
		"SELECT ST_Distance(g, ST_GeomFromText('POINT(1 2)')) AS d FROM p ORDER BY d LIMIT 5": "SELECT _bintrail_st_distance(g, " + pt12 + ") AS d FROM p ORDER BY d LIMIT 5",
		"SELECT id FROM p ORDER BY ST_Distance(g, ST_GeomFromText('POINT(1 2)')), id":         "SELECT id FROM p ORDER BY _bintrail_st_distance(g, " + pt12 + "), id",
		"SELECT p.g FROM p ORDER BY ST_X(p.g) DESC":                                           "SELECT p.g FROM p ORDER BY _bintrail_st_x(p.g) DESC",
		"SELECT id FROM p WHERE ST_X(g) >= -74.25 AND ST_X(g) < 3":                            "SELECT id FROM p WHERE _bintrail_st_x(g) >= -74.25 AND _bintrail_st_x(g) < 3",
		"SELECT id FROM p WHERE (ST_Distance(g, h) <= 10)":                                    "SELECT id FROM p WHERE (_bintrail_st_distance(g, h) <= 10)",
		"SELECT id FROM p WHERE ST_Contains(" + sqText + ", g)":                               "SELECT id FROM p WHERE _bintrail_st_contains(" + sq + ", g)",
		"SELECT id, ST_Contains(z, g) AS c, ST_Within(g, z), ST_Intersects(g, z) FROM p":      "SELECT id, CAST(_bintrail_st_contains(z, g) AS INTEGER) AS c, CAST(_bintrail_st_within(g, z) AS INTEGER), CAST(_bintrail_st_intersects(g, z) AS INTEGER) FROM p",
		"SELECT z.id, COUNT(*) FROM z JOIN p ON ST_Contains(z.g, p.g) GROUP BY z.id":          "SELECT z.id, COUNT(*) FROM z JOIN p ON _bintrail_st_contains(z.g, p.g) GROUP BY z.id",
		"SELECT z.id FROM z JOIN p ON p.k = z.k AND (ST_Within(p.g, z.g)) WHERE p.id > 3":     "SELECT z.id FROM z JOIN p ON p.k = z.k AND (_bintrail_st_within(p.g, z.g)) WHERE p.id > 3",
		"SELECT COUNT(*) FROM (SELECT id FROM p WHERE ST_Intersects(g, z)) d":                 "SELECT COUNT(*) FROM (SELECT id FROM p WHERE _bintrail_st_intersects(g, z)) d",
		"WITH c AS (SELECT id FROM p WHERE ST_Intersects(g, z)) SELECT COUNT(*) FROM c":       "WITH c AS (SELECT id FROM p WHERE _bintrail_st_intersects(g, z)) SELECT COUNT(*) FROM c",
		"SELECT id FROM p WHERE id BETWEEN 1 AND 9 AND ST_Within(g, z) AND k = 1":             "SELECT id FROM p WHERE id BETWEEN 1 AND 9 AND _bintrail_st_within(g, z) AND k = 1",
		// An OR of its own, in parentheses or in another condition.
		"SELECT id FROM p WHERE ST_Within(g, z) AND (id = 1 OR k = 2)":                                                      "SELECT id FROM p WHERE _bintrail_st_within(g, z) AND (id = 1 OR k = 2)",
		"SELECT z.id FROM z JOIN p ON ST_Within(p.g, z.g) WHERE p.k = 1 OR z.k":                                             "SELECT z.id FROM z JOIN p ON _bintrail_st_within(p.g, z.g) WHERE p.k = 1 OR z.k",
		"SELECT z.id FROM z JOIN q ON z.k = q.k OR q.k = 1 JOIN p ON ST_Within(p.g, z.g) LEFT JOIN r ON r.k = 1 OR r.k = 2": "SELECT z.id FROM z JOIN q ON z.k = q.k OR q.k = 1 JOIN p ON _bintrail_st_within(p.g, z.g) LEFT JOIN r ON r.k = 1 OR r.k = 2",
		"SELECT id FROM p WHERE ST_Within(g, z) AND p.or = 1":                                                               "SELECT id FROM p WHERE _bintrail_st_within(g, z) AND p.or = 1",
		// A position as plain as it comes, and the name of a value on a
		// column of another table.
		"SELECT id, ST_X(g) FROM p ORDER BY 2, 1 DESC":              "SELECT id, _bintrail_st_x(g) FROM p ORDER BY 2, 1 DESC",
		"SELECT q.x, ST_X(p.g) AS x FROM p JOIN q ORDER BY x":       "SELECT q.x, _bintrail_st_x(p.g) AS x FROM p JOIN q ORDER BY x",
		"SELECT id FROM p WHERE n = 'g' ORDER BY ST_X(g), id":       "SELECT id FROM p WHERE n = 'g' ORDER BY _bintrail_st_x(g), id",
		"SELECT id, ST_X(g) AS x FROM p WHERE k IN (1, +2) LIMIT 3": "SELECT id, _bintrail_st_x(g) AS x FROM p WHERE k IN (1, +2) LIMIT 3",
	} {
		if v := VetoOpts(stmt, spatialOpts); v != "" {
			t.Errorf("VetoOpts(%q) = %q, want none", stmt, v)
		}
		got, why := ForCopyOpts(stmt, spatialOpts)
		if got != want || why != "" {
			t.Errorf("ForCopyOpts(%q)\n got %q (%s)\nwant %q", stmt, got, why, want)
		}
		if spatialCall.MatchString(scan(got).blankedCopy) {
			t.Errorf("%q still calls a spatial function of the source's", got)
		}
		// Without the option (prepared, a source that is not MySQL 8, the
		// port that answers from the copy alone) it is the source's.
		off := spatialOpts
		off.MySQLSpatial = false
		if v := VetoOpts(stmt, off); v != vetoSpatial {
			t.Errorf("VetoOpts(%q) with the option off = %q, want the spatial veto", stmt, v)
		}
	}
}

// Everything else a spatial call may be in stays on the source, whole, and
// however expensive its plan is.
func TestSpatialForCopy_keptOnTheSource(t *testing.T) {
	for _, stmt := range []string{
		// Functions that are not on the list, alone, around or inside one
		// that is.
		"SELECT ST_SRID(g) FROM p",
		"SELECT ST_AsText(g), ST_SRID(g) FROM p",
		"SELECT ST_AsText(ST_Buffer(g, 1)) FROM p",
		"SELECT ST_Area(z) FROM p WHERE ST_Contains(z, g)",
		"SELECT id FROM p WHERE ST_Contains(ST_Buffer(z, 1), g)",
		"SELECT ST_X(Point(1, 2)) FROM p",
		"SELECT ST_AsText(ST_GeomFromWKB(g)) FROM p",
		"SELECT ST_AsText(g), CAST(g AS POINT) FROM p",
		"SELECT ST_GeomFromText('POINT(1 2)') FROM p",
		"SELECT MBRContains(z, g) FROM p",
		"SELECT AsText(g) FROM p",
		// Arguments: a SRID, an option, a unit, another count, another thing.
		"SELECT id FROM p WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))', 4326), g)",
		"SELECT id FROM p WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))', 0), g)",
		"SELECT ST_AsText(g, 'axis-order=lat-long') FROM p",
		"SELECT ST_Distance(g, h, 'metre') FROM p",
		"SELECT ST_X(g, 5) FROM p",
		"SELECT ST_X() FROM p",
		"SELECT ST_Contains(g) FROM p",
		"SELECT ST_X(NULL) FROM p",
		"SELECT ST_X(true) FROM p",
		"SELECT ST_X('POINT(1 2)') FROM p",
		"SELECT ST_X(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))')) FROM p",
		"SELECT ST_Distance(g, ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))')) FROM p",
		"SELECT ST_X(0x00) FROM p",
		"SELECT ST_X((g)) FROM p",
		"SELECT ST_X(COALESCE(g, h)) FROM p",
		"SELECT ST_X((SELECT g FROM q)) FROM p",
		"SELECT ST_X(a.b.c.d) FROM p",
		"SELECT ST_X(g FROM p",
		// A name the source reads as a stored function, or a quoted one.
		"SELECT db.ST_AsText(g) FROM p",
		"SELECT `ST_AsText`(g) FROM p",
		// Prepared: the geometry, the text or the SRID a parameter.
		"SELECT ST_X(?) FROM p",
		"SELECT ST_X(g) FROM p WHERE id = ?",
		"SELECT id FROM p WHERE ST_Contains(ST_GeomFromText(?), g)",
		"SELECT id FROM p WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))', ?), g)",
		// A value inside something else: how it is printed, compared or
		// grouped is not measured.
		"SELECT ST_X(g) + 1 FROM p",
		"SELECT ROUND(ST_X(g), 2) FROM p",
		"SELECT CONCAT(ST_X(g), '') FROM p",
		"SELECT SUM(ST_Distance(g, h)) FROM p",
		"SELECT ST_X(g) / 2 FROM p",
		"SELECT ST_AsText(g) = 'x' FROM p",
		"SELECT NOT ST_Contains(z, g) FROM p",
		"SELECT CASE WHEN ST_Contains(z, g) THEN 1 ELSE 0 END FROM p",
		"SELECT DISTINCT ST_AsText(g) FROM p",
		"SELECT DISTINCT id, ST_X(g) FROM p",
		"SELECT ST_AsText(g), COUNT(*) FROM p GROUP BY g",
		"SELECT ST_X(g) AS x FROM p HAVING x > 1",
		"SELECT ST_X(g) FROM p UNION ALL SELECT k FROM q",
		"SELECT COUNT(*) FROM p GROUP BY ST_X(g)",
		"SELECT x FROM (SELECT ST_X(g) AS x FROM p) d",
		"WITH c AS (SELECT ST_AsText(g) AS t FROM p) SELECT t FROM c",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY ST_X(g)) FROM p",
		// Text compared or sorted by the copy's bytes, not by MySQL's collation.
		"SELECT ST_AsText(g) AS t FROM p ORDER BY t",
		"SELECT id, ST_AsText(g) AS T FROM p ORDER BY id, `t`",
		"SELECT ST_AsText(g) FROM p ORDER BY 1",
		"SELECT id, ST_AsText(g) FROM p ORDER BY id, 2 DESC",
		"SELECT id, ST_AsText(g) FROM p ORDER BY (2)",
		"SELECT id, ST_AsText(g) FROM p ORDER BY id, (2)",
		"SELECT id, ST_AsText(g) FROM p ORDER BY ((2)) DESC",
		"SELECT id, ST_AsText(g) FROM p ORDER BY\n( 2 ) LIMIT 1",
		"SELECT id, ST_AsText(g) FROM p ORDER BY 2 LOCK IN SHARE MODE",
		// A place written with a sign or in parentheses, of any value: the
		// copy reads +2 as a number and sorts by nothing.
		"SELECT id, ST_AsText(g) FROM p ORDER BY +2",
		"SELECT id, ST_X(g) FROM p ORDER BY +2",
		"SELECT id, ST_Y(g) FROM p ORDER BY + 2, id",
		"SELECT id, ST_X(g) FROM p ORDER BY ++2",
		"SELECT id, ST_X(g) FROM p ORDER BY + +2",
		"SELECT id, ST_X(g) FROM p ORDER BY +/**/2",
		"SELECT id, ST_X(g) FROM p ORDER BY (+2) DESC",
		"SELECT id, ST_X(g) FROM p ORDER BY id, +(2)",
		"SELECT id, ST_X(g) FROM p ORDER BY +(+(02))",
		"SELECT id, ST_X(g) FROM p ORDER BY (2)",
		"SELECT id, ST_Distance(g, h) FROM p ORDER BY +2 DESC LIMIT 1",
		"SELECT id, ST_Contains(z, g) FROM p ORDER BY +2",
		"SELECT id, k FROM p WHERE ST_Contains(z, g) ORDER BY +2",
		"SELECT k, COUNT(*) FROM p WHERE ST_X(g) > 0 GROUP BY k ORDER BY +2",
		"SELECT m FROM (SELECT MAX(id) m FROM p WHERE ST_X(g) > 0 GROUP BY k ORDER BY +1 LIMIT 2) d",
		"SELECT id FROM p ORDER BY ST_AsText(g)",
		"SELECT id FROM p WHERE ST_AsText(g) = 'POINT(1 2)'",
		"SELECT id FROM p WHERE ST_AsText(g) < 5",
		// A sort by a call whose argument may be the name of a column of the
		// answer.
		"SELECT h AS g FROM p ORDER BY ST_X(g)",
		"SELECT h g FROM p ORDER BY ST_X(g)",
		"SELECT h AS 'g' FROM p ORDER BY ST_X(g)",
		"SELECT h 'G' FROM p ORDER BY ST_Distance(g, ST_GeomFromText('POINT(1 2)'))",
		"SELECT p.h AS'g', k FROM p ORDER BY k, ST_X(g)",
		// The name of a value anywhere but as a whole ORDER BY item: the
		// table may have a column of that name.
		"SELECT id, ST_X(g) AS x FROM p ORDER BY ABS(x)",
		"SELECT id, ST_X(g) AS x FROM p ORDER BY -x",
		"SELECT id, ST_X(g) x FROM p ORDER BY `X` + 1",
		"SELECT id, ST_Distance(g, h) AS `d` FROM p ORDER BY id, ROUND(d)",
		"SELECT id, ST_Contains(z, g) AS c FROM p ORDER BY 1 - c",
		"SELECT id, ST_X(g) AS x FROM p WHERE x > 1",
		"SELECT x, ST_X(g) AS x FROM p ORDER BY x",
		"SELECT ST_X(g) AS x, ST_Y(g) AS x FROM p ORDER BY x",
		// Conditions of another form: never timed, or a join the copy would
		// not make as a spatial one.
		"SELECT id FROM p WHERE ST_Contains(z, g) = 1",
		"SELECT id FROM p WHERE 1 = ST_Contains(z, g)",
		"SELECT id FROM p WHERE NOT ST_Contains(z, g)",
		"SELECT id FROM p WHERE ST_Contains(z, g) IS NULL",
		"SELECT id FROM p WHERE ST_Contains(z, g) OR id = 1",
		"SELECT id FROM p WHERE id = 1 OR ST_Contains(z, g)",
		"SELECT id FROM p WHERE ST_Contains(z, g) AND id = 1 OR k = 2",
		"SELECT id FROM p WHERE k = 2 OR id = 1 AND ST_Contains(z, g)",
		"SELECT id FROM p WHERE ST_X(g) > 1 AND k = 1 OR k = 2",
		"SELECT id FROM p WHERE (ST_Contains(z, g)) AND id = 1 or k = 2",
		"SELECT id FROM p WHERE ST_Contains(z, g) AND LEFT(n, 1) = 'x' OR k = 2",
		"SELECT id FROM p WHERE ST_Contains(z, g) AND p.order = 1 OR k = 2",
		"SELECT id FROM p WHERE ST_Contains(z, g) AND `where` = 1 OR k = 2",
		"SELECT id FROM p WHERE ST_Contains(z, g) AND (k = 1) XOR k = 2",
		"SELECT id FROM p WHERE ST_Contains(z, g) AND k = 1 || k = 2",
		"SELECT z.id FROM z JOIN p ON ST_Contains(z.g, p.g) AND p.k = 1 OR p.k = 2",
		"SELECT z.id FROM z JOIN p ON p.k = 2 OR p.k = 1 AND ST_Contains(z.g, p.g)",
		"SELECT id FROM p WHERE id BETWEEN 0 AND ST_Contains(z, g)",
		"SELECT id FROM p WHERE id BETWEEN brand AND ST_Contains(z, g)",
		"SELECT id FROM p WHERE id BETWEEN (1) AND ST_Contains(z, g)",
		"SELECT id FROM p WHERE id IN (ST_Contains(z, g))",
		"SELECT id FROM p WHERE COALESCE(ST_Contains(z, g), 1)",
		"SELECT id FROM p ORDER BY ST_Contains(z, g)",
		"SELECT z, COUNT(*) FROM p GROUP BY z HAVING ST_Contains(z, z)",
		"SELECT id FROM p WHERE ST_X(g)",
		"SELECT id FROM p WHERE ST_X(g) > k",
		"SELECT id FROM p WHERE ST_X(g) > 1 + 1",
		"SELECT id FROM p WHERE ST_X(g) > 1e3",
		"SELECT id FROM p WHERE ST_X(g) > 0.1234567890123456",
		"SELECT id FROM p WHERE ST_X(g) <=> 1",
		"SELECT id FROM p WHERE ST_X(g) BETWEEN 1 AND 2",
		"SELECT id FROM p WHERE ST_X(g) > '1'",
		// The macros are the port's own to write.
		"SELECT _bintrail_st_x(g) FROM p",
		"SELECT _bintrail_st_x(g), ST_X(g) FROM p",
		// Held by another veto, which a spatial call does not lift.
		"SELECT ST_X(g) FROM p WHERE RAND() > 0.5",
	} {
		if v := VetoOpts(stmt, spatialOpts); v == "" {
			t.Errorf("VetoOpts(%q): sent to the copy", stmt)
		}
		if v := HardVetoOpts(stmt, spatialOpts); v == "" {
			t.Errorf("HardVetoOpts(%q): sent to the copy when it is expensive", stmt)
		}
	}
	// A spatial statement is held to every veto however expensive it is: it
	// must come out as MySQL's, not as near it.
	for _, stmt := range []string{
		"SELECT ST_X(g), WEEK(d) FROM p",
		"SELECT ST_X(g), INSTR(a, 'x') FROM p",
	} {
		if v := HardVetoOpts(stmt, spatialOpts); v == "" {
			t.Errorf("HardVetoOpts(%q): let past a veto", stmt)
		}
		if v := HardVetoOpts(strings.Replace(stmt, "ST_X(g)", "k", 1), spatialOpts); v != "" {
			t.Errorf("without the spatial call, HardVetoOpts = %q: the case does not test what it says", v)
		}
	}
}

// The geometry written in the statement is read here, not by the copy, whose
// reader takes text MySQL refuses. What this does not read is the source's.
func TestSpatialLiteral(t *testing.T) {
	const x1y2 = "000000000101000000000000000000F03F0000000000000040"
	for text, want := range map[string]string{
		"POINT(1 2)":                     x1y2,
		"point (1 2)":                    x1y2,
		"\n PoInT\t( +1.0  2. ) \n":      x1y2,
		"POINT(1e0 .2E+1)":               x1y2,
		"POINT(0.1 -0)":                  "0000000001010000009A9999999999B93F0000000000000080",
		"POINT(123456789012345678 1)":    "",
		"POINT(1e400 1)":                 "",
		"POINT(nan 1)":                   "",
		"POINT(0x10 1)":                  "",
		"POINT(1_0 1)":                   "",
		"POINT(1 2 3)":                   "",
		"POINT Z(1 2 3)":                 "",
		"POINT(1)":                       "",
		"POINT(1,2)":                     "",
		"POINT()":                        "",
		"POINT EMPTY":                    "",
		"POINT(1 2) x":                   "",
		"POINT(1 2))":                    "",
		"POINT 1 2":                      "",
		"SRID=0;POINT(1 2)":              "",
		"POINT(1\u00a02)":                "",
		"":                               "",
		"LINESTRING(0 0,1 1)":            "",
		"MULTIPOINT((1 2))":              "",
		"GEOMETRYCOLLECTION EMPTY":       "",
		"POLYGON((0 0,4 0,4 4,0 0)":      "",
		"POLYGON(0 0,4 0,4 4,0 0)":       "",
		"POLYGON((0 0,4 0,4 4,0 1))":     "", // not closed
		"POLYGON((0 0,4 0,0 0))":         "", // three points
		"POLYGON((0 0,4 0,4 4,0 0),)":    "",
		"POLYGON()":                      "",
		"POLYGON((0 0,4 0,4 4,0 4,0 0))": strings.TrimSuffix(strings.TrimPrefix(sq, "from_hex('"), "')"),
		"MULTIPOLYGON(((0 0,1 0,1 1,0 0)), ((5 5,6 5,6 6,5 5),(1 1,2 1,2 2,1 1)))": "00000000" + "0106000000" + "02000000" +
			"0103000000" + "01000000" + "04000000" + p0 + "000000000000F03F" + z8 + "000000000000F03F000000000000F03F" + p0 +
			"0103000000" + "02000000" + "04000000" + p5 + "0000000000001840" + "0000000000001440" + "00000000000018400000000000001840" + p5 +
			"04000000" + "000000000000F03F000000000000F03F" + "0000000000000040" + "000000000000F03F" + "00000000000000400000000000000040" + "000000000000F03F000000000000F03F",
	} {
		got, _, ok := spatialLiteral(text, 0)
		if got != want || ok != (want != "") {
			t.Errorf("spatialLiteral(%q)\n got %q %v\nwant %q", text, got, ok, want)
		}
	}
}

const (
	z8 = "0000000000000000"
	p0 = z8 + z8
	p5 = "00000000000014400000000000001440"
)

// Which statements need DuckDB's spatial extension: the ones with a
// predicate, as the copy is sent them.
func TestNeedsSpatialExtension(t *testing.T) {
	for stmt, want := range map[string]bool{
		"SELECT ST_AsText(g), ST_X(g), ST_Y(g), ST_Distance(g, h) FROM p": false,
		"SELECT id FROM p WHERE ST_Contains(z, g)":                        true,
		"SELECT ST_Within(g, z) FROM p":                                   true,
		"SELECT id FROM p WHERE ST_Intersects(z, g)":                      true,
	} {
		text, why := ForCopyOpts(stmt, spatialOpts)
		if why != "" || !CallsSpatialMacro(text) || NeedsSpatialExtension(text) != want {
			t.Errorf("%q: %q %q, needs the extension %v, want %v", stmt, text, why, NeedsSpatialExtension(text), want)
		}
	}
	if CallsSpatialMacro("SELECT id FROM p") {
		t.Error("a statement with no spatial call is said to have one")
	}
}
