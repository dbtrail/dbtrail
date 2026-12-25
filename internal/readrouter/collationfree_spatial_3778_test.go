package readrouter

import "testing"

// #3778: the spatial calls the copy answers take geometries and return a
// number (or, ST_GeomFromText, a geometry), so the connection's collation
// cannot change their answer. A client on utf8mb4_general_ci (PyMySQL's and
// go-sql-driver's default) had every spatial statement sent to MySQL for
// them, a join of a million points by 200 zones included.
func TestCollationFree_spatial_3778(t *testing.T) {
	free := []string{
		"SELECT z.id, COUNT(*) FROM zones z JOIN points p ON ST_Contains(z.g, p.g) GROUP BY z.id", // the issue's join
		"SELECT z.id, p.id FROM zones z JOIN points p ON ST_Within(p.g, z.g)",
		"SELECT z.id, p.id FROM points p, zones z WHERE ST_Intersects(z.g, p.g) AND z.id <> 3",
		"SELECT id, ST_Distance(p, q) AS d FROM pts ORDER BY d, id",
		"SELECT id, ST_Distance_Sphere(p, q) FROM pts",
		"SELECT id FROM pts WHERE ST_X(p) > 100.25 AND ST_Y(p) <= -3",
		"SELECT id, st_x (p), ST_Y(`p`) FROM pts", // lower case, a space before the parenthesis, a quoted column
		"SELECT id, ST_Contains(z, g), ST_Within(g, z), ST_Intersects(z, g) FROM wholes",
		"SELECT id FROM t WHERE ST_Contains(ST_GeomFromText(wkt), g)", // the text is a column's
		// ST_AsText, printed and nothing else.
		"SELECT id, ST_AsText(g) FROM shapes",
		"SELECT id, ST_AsText(g) AS t, ST_X(g) AS x FROM shapes ORDER BY x, id",
		"SELECT id, st_astext ( `g` ) AS `g`, ST_AsText(g) FROM `shapes` WHERE id + 0 > 1",
		"SELECT s.id, ST_AsText(s.g) FROM shapes s JOIN near n ON n.id + 0 = s.id WHERE ST_Intersects(s.g, n.p)",
	}
	for _, stmt := range free {
		if !CollationFree(stmt) {
			t.Errorf("CollationFree(%q) = false, want true", stmt)
		}
		if !CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = false, want true", stmt)
		}
	}

	// The text of ST_AsText sorted, grouped or compared follows the
	// connection's collation: MySQL's, under both rules.
	notFree := []string{
		"SELECT id, ST_AsText(g) AS t FROM shapes ORDER BY t",
		"SELECT id, ST_AsText(g) AS t FROM shapes ORDER BY `t`, id",
		"SELECT id, ST_AsText(g) t FROM shapes ORDER BY id, T",
		"SELECT id, ST_AsText(g) FROM shapes ORDER BY 2",
		"SELECT id, ST_AsText(g) FROM shapes ORDER BY `ST_AsText(g)`", // a column with no alias, named by its text
		"SELECT id FROM shapes ORDER BY ST_AsText(g)",
		"SELECT ST_AsText(g), COUNT(*) FROM shapes GROUP BY ST_AsText(g)",
		"SELECT ST_AsText(g) AS t, COUNT(*) FROM shapes GROUP BY t",
		"SELECT DISTINCT ST_AsText(g) FROM shapes",
		"SELECT MIN(ST_AsText(g)) FROM shapes",
		"SELECT COUNT(DISTINCT ST_AsText(g)) FROM shapes",
		"SELECT id FROM shapes WHERE ST_AsText(g) = name",
		"SELECT id FROM shapes WHERE ST_AsText(g) < ST_AsText(h)",
		"SELECT id, ST_AsText(g) = name FROM shapes",
		"SELECT id, ST_AsText(g) < name AS lower FROM shapes",
		"SELECT a.id FROM shapes a JOIN shapes b ON ST_AsText(a.g) = ST_AsText(b.g)",
		"SELECT t FROM (SELECT ST_AsText(g) AS t FROM shapes) d ORDER BY t", // sorted outside the subquery
		"WITH c AS (SELECT ST_AsText(g) AS t FROM shapes) SELECT t FROM c ORDER BY t",
		"SELECT id FROM shapes WHERE name IN (SELECT ST_AsText(g) FROM shapes)",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY id), ST_AsText(g) FROM shapes",
		"SELECT ST_AsText(g) FROM shapes UNION SELECT name FROM shapes",
		// Spatial calls that are not on the list.
		"SELECT id, ST_AsGeoJSON(g) AS j FROM shapes ORDER BY j",
		"SELECT id, ST_GeoHash(g, 8) AS h FROM shapes ORDER BY h",
		"SELECT id, ST_AsWKT(g) FROM shapes",
		"SELECT id FROM shapes WHERE s.ST_X(g) > 0", // a stored function
	}
	for _, stmt := range notFree {
		if CollationFree(stmt) {
			t.Errorf("CollationFree(%q) = true, want false", stmt)
		}
		if CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = true, want false", stmt)
		}
	}
}

// Under the _general_ci family the copy also answers a statement whose
// literals are ASCII (#3718): the WKT of ST_GeomFromText is one, read as a
// geometry and compared with no text. A number a spatial call returns anchors
// an ordering as any number does.
func TestCollationFreeASCII_spatial_3778(t *testing.T) {
	const zone = "ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))')"
	free := []string{
		"SELECT id FROM points WHERE ST_Contains(" + zone + ", g)", // the issue's filter
		"SELECT id, ST_Within(g, " + zone + ") AS c FROM points",
		"SELECT id FROM near WHERE ST_Distance(p, ST_GeomFromText('POINT(50 50)')) < 10.5",
		"SELECT id FROM near ORDER BY ST_Distance(near.p, ST_GeomFromText('POINT(50 50)')), id",
		"SELECT id, ST_Distance_Sphere(p, ST_GeomFromText('POINT(4.6 -74.08)', 4326)) FROM wgs",
		"SELECT id FROM pts WHERE ST_X(p) > 100.25 AND name = 'bogota'",
		"SELECT id FROM pts WHERE name = 'bogota' AND ST_Y(p) <= -3",
		"SELECT id, ST_AsText(g) FROM shapes WHERE kind = 'zone'",
		"SELECT id, ST_AsText(g), ST_X(g) FROM near WHERE ST_Contains(" + zone + ", g)",
	}
	for _, stmt := range free {
		if CollationFree(stmt) {
			t.Errorf("CollationFree(%q) = true, want false: it holds a literal", stmt)
		}
		if !CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = false, want true", stmt)
		}
	}
	notFree := []string{
		"SELECT id FROM points WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,8 0,8 8,0 0))'), g) AND 'a' < 'B'",
		"SELECT id FROM points WHERE ST_Contains(ST_GeomFromText(?), g)",
		"SELECT id FROM points WHERE ST_Contains(ST_GeomFromText('POINT(1 1) é'), g)", // not ASCII
		"SELECT id, ST_AsText(g) AS t FROM shapes WHERE kind = 'zone' ORDER BY t",
		"SELECT id FROM shapes WHERE ST_AsText(g) = 'POINT(1 2)'",
		"SELECT id FROM shapes WHERE ST_AsText(g) < 'POINT(1 2)'",
		"SELECT id FROM shapes WHERE 'POINT(1 2)' > ST_AsText(g)",
		"SELECT id FROM shapes WHERE ST_GeomFromText('POINT(1 2)') < 'x'", // not a number: anchors nothing
	}
	for _, stmt := range notFree {
		if CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = true, want false", stmt)
		}
	}
}
