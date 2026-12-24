package readrouter

import (
	"strings"
	"testing"
)

// distance4326Opts is spatialOpts when the source computes ST_Distance in SRID
// 4326 as the copy does.
var distance4326Opts = func() CopyOptions {
	o := spatialOpts
	o.MySQLDistance4326 = true
	return o
}()

// ST_Distance (#3713) as the copy is sent it: by the macro that takes SRID 4326
// too, unless a point of the statement says the SRID is 0. on is the text with
// the option, off without it: "" is kept on the source.
func TestDistance4326ForCopy(t *testing.T) {
	const lit4326 = "ST_GeomFromText('POINT(4.6 -74.08)', 4326)"
	for _, c := range []struct{ stmt, on, off string }{
		{"SELECT ST_Distance(g, h) FROM p", "SELECT _bintrail_st_distance_4326(g, h) FROM p", "SELECT _bintrail_st_distance(g, h) FROM p"},
		{"SELECT ST_Distance(g, " + lit4326 + ") d FROM p", "SELECT _bintrail_st_distance_4326(g, " + bogota + ") d FROM p", ""},
		{"SELECT st_DISTANCE\n (ST_GeomFromText('point( 4.6 -74.08 )' , 4326 ) ,`p`.`h`) FROM p", `SELECT _bintrail_st_distance_4326(` + bogota + `, "p"."h") FROM p`, ""},
		{"SELECT id FROM p WHERE ST_Distance(g, " + lit4326 + ") < 5000 AND k = 1", "SELECT id FROM p WHERE _bintrail_st_distance_4326(g, " + bogota + ") < 5000 AND k = 1", ""},
		{"SELECT id, ST_Distance(g, h) AS d FROM p ORDER BY d LIMIT 5", "SELECT id, _bintrail_st_distance_4326(g, h) AS d FROM p ORDER BY d LIMIT 5", "SELECT id, _bintrail_st_distance(g, h) AS d FROM p ORDER BY d LIMIT 5"},
		{"SELECT id FROM p ORDER BY ST_Distance(g, h), id", "SELECT id FROM p ORDER BY _bintrail_st_distance_4326(g, h), id", "SELECT id FROM p ORDER BY _bintrail_st_distance(g, h), id"},
		// The same macro as ever beside a point in SRID 0, and for two of them.
		{"SELECT ST_Distance(g, " + from12 + ") FROM p", "SELECT _bintrail_st_distance(g, " + pt12 + ") FROM p", "SELECT _bintrail_st_distance(g, " + pt12 + ") FROM p"},
		{"SELECT ST_Distance(" + from12 + ", " + from12 + ") FROM p", "SELECT _bintrail_st_distance(" + pt12 + ", " + pt12 + ") FROM p", "SELECT _bintrail_st_distance(" + pt12 + ", " + pt12 + ") FROM p"},
		// The other functions are written alike with the option and without.
		{"SELECT ST_X(g), ST_Distance_Sphere(g, " + lit4326 + ") FROM p", "SELECT _bintrail_st_x(g), _bintrail_st_distance_sphere(g, " + bogota + ") FROM p", "SELECT _bintrail_st_x(g), _bintrail_st_distance_sphere(g, " + bogota + ") FROM p"},
		{"SELECT ST_Distance(g, h), 'ST_Distance(g, h)' FROM p", "SELECT _bintrail_st_distance_4326(g, h), 'ST_Distance(g, h)' FROM p", "SELECT _bintrail_st_distance(g, h), 'ST_Distance(g, h)' FROM p"},

		// Two points of the text and one in SRID 4326: MySQL fails on a bad pair
		// over no rows too.
		{"SELECT ST_Distance(" + lit4326 + ", " + lit4326 + ") FROM p", "", ""},
		{"SELECT id FROM p WHERE ST_Distance(" + from12 + ", " + lit4326 + ") < 5", "", ""},
		{"SELECT id FROM p WHERE ST_Distance(" + lit4326 + ", " + from12 + ") < 5", "", ""},
		// Out of range, another shape, another SRID, an option, a parameter.
		{"SELECT ST_Distance(g, ST_GeomFromText('POINT(90.5 1)', 4326)) FROM p", "", ""},
		{"SELECT ST_Distance(g, ST_GeomFromText('POINT(1 180.5)', 4326)) FROM p", "", ""},
		{"SELECT ST_Distance(g, ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)) FROM p", "", ""},
		{"SELECT ST_Distance(g, ST_GeomFromText('', 4326)) FROM p", "", ""},
		{"SELECT ST_Distance(g, ST_GeomFromText('POINT(1 2)', 4258)) FROM p", "", ""},
		{"SELECT ST_Distance(g, ST_GeomFromText('POINT(1 2)', 4326, 'axis-order=long-lat')) FROM p", "", ""},
		{"SELECT ST_Distance(g, ST_GeomFromText('POINT(1 2)', ?)) FROM p", "", ""},
		{"SELECT ST_Distance(g, h) FROM p WHERE id = ?", "", ""},
		// A unit, NULL.
		{"SELECT ST_Distance(g, h, 'kilometre') FROM p", "", ""},
		{"SELECT ST_Distance(g, NULL) FROM p", "", ""},
		// SRID 4326 in the functions that do not take it, and the length.
		{"SELECT ST_X(" + lit4326 + ") FROM p", "", ""},
		{"SELECT id FROM p WHERE ST_Contains(z, " + lit4326 + ")", "", ""},
		{"SELECT id FROM p WHERE ST_Within(" + lit4326 + ", z)", "", ""},
		{"SELECT ST_Length(g) FROM p", "", ""},
	} {
		for _, o := range []struct {
			name, want string
			opts       CopyOptions
		}{{"on", c.on, distance4326Opts}, {"off", c.off, spatialOpts}} {
			got, why := ForCopyOpts(c.stmt, o.opts)
			veto, hard := VetoOpts(c.stmt, o.opts), HardVetoOpts(c.stmt, o.opts)
			if o.want == "" {
				if why == "" || veto == "" || hard == "" {
					t.Errorf("%s, %q: sent to the copy as %q", o.name, c.stmt, got)
				}
				continue
			}
			if got != o.want || why != "" || veto != "" {
				t.Errorf("%s, %q\n got %q (%s, veto %q)\nwant %q", o.name, c.stmt, got, why, veto, o.want)
			}
			if MayMeet4326(got) != strings.Contains(o.want, "distance_4326(") || NeedsSameMath(got) != strings.Contains(o.want, "distance_sphere(") || !CallsSpatialMacro(got) || NeedsSpatialExtension(got) {
				t.Errorf("%s, %q: may meet 4326 %v, needs the sphere's math %v, the extension %v", o.name, got, MayMeet4326(got), NeedsSameMath(got), NeedsSpatialExtension(got))
			}
		}
	}
	// A client's own call of the macro is no way to it.
	if VetoOpts("SELECT _bintrail_st_distance_4326(g, h) FROM p", distance4326Opts) == "" {
		t.Error("the client's own _bintrail_st_distance_4326 is sent to the copy")
	}
}
