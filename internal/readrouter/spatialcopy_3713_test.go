package readrouter

import "testing"

const (
	// POINT(4.6 -74.08) with SRID 4326 is latitude 4.6: MySQL stores the
	// longitude first.
	bogota = "from_hex('E61000000101000000" + "85EB51B81E8552C0" + "6666666666661240" + "')"
	from12 = "ST_GeomFromText('POINT(1 2)')"
)

// ST_Distance_Sphere (#3713) as the copy is sent it, by the rules of the
// other values: what it is given and where it stands.
func TestDistanceSphereForCopy(t *testing.T) {
	for stmt, want := range map[string]string{
		"SELECT ST_Distance_Sphere(g, h) FROM p":                                                    "SELECT _bintrail_st_distance_sphere(g, h) FROM p",
		"SELECT st_DISTANCE_sphere\n (p.g ,`p`.`h`) AS d FROM p":                                    `SELECT _bintrail_st_distance_sphere(p.g, "p"."h") AS d FROM p`,
		"SELECT ST_Distance_Sphere(g, " + from12 + ") d FROM p":                                     "SELECT _bintrail_st_distance_sphere(g, " + pt12 + ") d FROM p",
		"SELECT ST_Distance_Sphere(g, ST_GeomFromText('POINT(4.6 -74.08)', 4326)) FROM p":           "SELECT _bintrail_st_distance_sphere(g, " + bogota + ") FROM p",
		"SELECT ST_Distance_Sphere(ST_GeomFromText('point( 4.6 -74.08 )' , 4326 ), g) AS d FROM p":  "SELECT _bintrail_st_distance_sphere(" + bogota + ", g) AS d FROM p",
		"SELECT id FROM p WHERE ST_Distance_Sphere(g, h) < 5000 AND k = 1":                          "SELECT id FROM p WHERE _bintrail_st_distance_sphere(g, h) < 5000 AND k = 1",
		"SELECT id FROM p ORDER BY ST_Distance_Sphere(g, h) DESC, id LIMIT 5":                       "SELECT id FROM p ORDER BY _bintrail_st_distance_sphere(g, h) DESC, id LIMIT 5",
		"SELECT id, ST_Distance_Sphere(g, h) AS d FROM p ORDER BY d LIMIT 5":                        "SELECT id, _bintrail_st_distance_sphere(g, h) AS d FROM p ORDER BY d LIMIT 5",
		"SELECT id, ST_Distance_Sphere(g, h) FROM p ORDER BY 2":                                     "SELECT id, _bintrail_st_distance_sphere(g, h) FROM p ORDER BY 2",
		"SELECT a.id FROM a JOIN b ON ST_Distance_Sphere(a.g, b.g) <= 10.5":                         "SELECT a.id FROM a JOIN b ON _bintrail_st_distance_sphere(a.g, b.g) <= 10.5",
		"SELECT ST_Distance(g, h), ST_Distance_Sphere(g, h), ST_X(g) FROM p":                        "SELECT _bintrail_st_distance(g, h), _bintrail_st_distance_sphere(g, h), _bintrail_st_x(g) FROM p",
		"SELECT st_distance_sphere, ST_Distance_Sphere(st_distance_sphere, `4326`) FROM p":          `SELECT st_distance_sphere, _bintrail_st_distance_sphere(st_distance_sphere, "4326") FROM p`,
		"SELECT 'ST_Distance_Sphere(g, h, 1)', ST_Distance_Sphere(g, h) FROM p WHERE n = ', 4326)'": "SELECT 'ST_Distance_Sphere(g, h, 1)', _bintrail_st_distance_sphere(g, h) FROM p WHERE n = ', 4326)'",
	} {
		got, why := ForCopyOpts(stmt, spatialOpts)
		if v := VetoOpts(stmt, spatialOpts); v != "" || got != want || why != "" {
			t.Errorf("%q\n got %q (%s, veto %q)\nwant %q", stmt, got, why, v, want)
		}
		if !NeedsSameMath(got) || NeedsSpatialExtension(got) || !CallsSpatialMacro(got) {
			t.Errorf("%q: needs the same math library %v, the extension %v; want the first alone", got, NeedsSameMath(got), NeedsSpatialExtension(got))
		}
		off := spatialOpts
		off.MySQLSpatial = false
		if v := VetoOpts(stmt, off); v != vetoSpatial {
			t.Errorf("VetoOpts(%q) with the option off = %q", stmt, v)
		}
	}
	for _, stmt := range []string{"SELECT ST_Distance(g, h), ST_X(g) FROM p", "SELECT id FROM p WHERE ST_Contains(z, g)", "SELECT id FROM p"} {
		if got, why := ForCopyOpts(stmt, spatialOpts); why != "" || NeedsSameMath(got) {
			t.Errorf("%q: %q %q, asks for the math library", stmt, got, why)
		}
	}
}

func TestDistanceSphereForCopy_keptOnTheSource(t *testing.T) {
	at := func(literal string) string { return "SELECT ST_Distance_Sphere(g, " + literal + ") FROM p" }
	for _, stmt := range []string{
		// A radius, another count of arguments, NULL.
		"SELECT ST_Distance_Sphere(g, h, 6370986) FROM p",
		"SELECT ST_Distance_Sphere(g, h, 0) FROM p",
		"SELECT ST_Distance_Sphere(g, h, NULL) FROM p",
		"SELECT ST_Distance_Sphere(g, h, r) FROM p",
		"SELECT ST_Distance_Sphere(g) FROM p",
		"SELECT ST_Distance_Sphere() FROM p",
		"SELECT ST_Distance_Sphere(g, NULL) FROM p",
		// Another argument.
		"SELECT ST_Distance_Sphere(g, Point(1, 2)) FROM p",
		"SELECT ST_Distance_Sphere(g, ST_SRID(h, 4326)) FROM p",
		"SELECT ST_Distance_Sphere(g, (SELECT h FROM q)) FROM p",
		"SELECT ST_Distance_Sphere(g, ?) FROM p",
		"SELECT ST_Distance_Sphere(g, h) FROM p WHERE id = ?",
		at("ST_GeomFromText(?, 4326)"),
		at("ST_GeomFromText('POINT(1 2)', ?)"),
		// Not points: an error on MySQL (3618, 3704), or a MULTIPOINT.
		at("ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)"),
		at("ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 0))', 4326)"),
		at("ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 0))')"),
		at("ST_GeomFromText('MULTIPOINT((1 1))', 4326)"),
		// Two points of the text and no column.
		"SELECT ST_Distance_Sphere(" + from12 + ", " + from12 + ") FROM p",
		"SELECT id FROM p WHERE ST_Distance_Sphere(" + from12 + ", ST_GeomFromText('POINT(1 2)', 4326)) < 5",
		"SELECT id FROM p WHERE ST_Distance_Sphere(ST_GeomFromText('POINT(200 2)'), " + from12 + ") < 5 AND k < 0",
		// Another SRID, or 4326 written otherwise; an option.
		at("ST_GeomFromText('POINT(1 2)', 0)"),
		at("ST_GeomFromText('POINT(1 2)', 4258)"),
		at("ST_GeomFromText('POINT(1 2)', 43260)"),
		at("ST_GeomFromText('POINT(1 2)', 4326.0)"),
		at("ST_GeomFromText('POINT(1 2)', +4326)"),
		at("ST_GeomFromText('POINT(1 2)', '4326')"),
		at("ST_GeomFromText('POINT(1 2)', (4326))"),
		at("ST_GeomFromText('POINT(1 2)', 4326, 'axis-order=long-lat')"),
		// Out of range as latitude, longitude: an error on MySQL (3617, 3616),
		// also over no rows.
		at("ST_GeomFromText('POINT(-74.08 181)', 4326)"),
		at("ST_GeomFromText('POINT(90.5 18)', 4326)"),
		at("ST_GeomFromText('POINT(-120 45)', 4326)"),
		at("ST_GeomFromText('', 4326)"),
		// SRID 4326 where it is not taken.
		"SELECT ST_Distance(g, ST_GeomFromText('POINT(1 2)', 4326)) FROM p",
		"SELECT ST_X(ST_GeomFromText('POINT(1 2)', 4326)) FROM p",
		"SELECT id FROM p WHERE ST_Contains(z, ST_GeomFromText('POINT(1 2)', 4326))",
		// Its place in the statement, by the rules of the other values.
		"SELECT ROUND(ST_Distance_Sphere(g, h)) FROM p",
		"SELECT ST_Distance_Sphere(g, h) / 1000 FROM p",
		"SELECT MIN(ST_Distance_Sphere(g, h)) FROM p",
		"SELECT DISTINCT ST_Distance_Sphere(g, h) FROM p",
		"SELECT ST_Distance_Sphere(g, h) AS d, COUNT(*) FROM p GROUP BY d",
		"SELECT ST_Distance_Sphere(g, h) AS d FROM p HAVING d < 5",
		"SELECT id, ST_Distance_Sphere(g, h) FROM p ORDER BY +2",
		"SELECT id, ST_Distance_Sphere(g, h) FROM p ORDER BY (2)",
		"SELECT id, ST_Distance_Sphere(g, h) AS d FROM p ORDER BY d + 1",
		"SELECT q AS g FROM p ORDER BY ST_Distance_Sphere(g, h)",
		"SELECT id FROM p WHERE ST_Distance_Sphere(g, h) < 5 OR k = 1",
		"SELECT id FROM p WHERE ST_Distance_Sphere(g, h) < r",
		"SELECT id FROM p WHERE ST_Distance_Sphere(g, h) BETWEEN 1 AND 5",
		"SELECT d FROM (SELECT ST_Distance_Sphere(g, h) AS d FROM p) x",
		"SELECT db.ST_Distance_Sphere(g, h) FROM p",
		"SELECT ST_Distance_Sphere2(g, h) FROM p",
	} {
		if VetoOpts(stmt, spatialOpts) == "" || HardVetoOpts(stmt, spatialOpts) == "" {
			t.Errorf("%q: sent to the copy", stmt)
		}
	}
}

// A point written with SRID 4326, as MySQL stores it.
func TestSpatialLiteral_srid4326(t *testing.T) {
	for text, want := range map[string]string{
		"POINT(1 2)":                 "E61000000101000000" + "0000000000000040" + "000000000000F03F",
		"POINT(90 180)":              "E61000000101000000" + "0000000000806640" + "0000000000805640",
		"POINT(-90 -180)":            "E61000000101000000" + "00000000008066C0" + "00000000008056C0",
		"POINT(-0 0)":                "E61000000101000000" + "0000000000000000" + "0000000000000080",
		"POINT(90.0001 0)":           "",
		"POINT(0 180.0001)":          "",
		"POINT(0 -181)":              "",
		"POINT(1)":                   "",
		"POINT EMPTY":                "",
		"":                           "",
		"POLYGON((0 0,4 0,4 4,0 0))": "",
	} {
		if got, _, ok := spatialLiteral(text, 4326); got != want || ok != (want != "") {
			t.Errorf("spatialLiteral(%q, 4326) = %q %v, want %q", text, got, ok, want)
		}
	}
}
