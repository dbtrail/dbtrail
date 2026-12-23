//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"net"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	gomysqlclient "github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3711: a routed client's spatial statement over geometries in SRID 0 is
// answered by the copy, with the source's rows as they are on the wire, byte
// by byte; and by the source where the two could differ. Against a real
// MySQL, a real copy and DuckDB's real spatial extension, which it downloads
// (about 28 MB).
func TestIntegrationSpatialOnCopyAnswersAsMySQL(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	extension := downloadSpatial(t)

	r := rand.New(rand.NewSource(3711))
	pt := func(x, y float64) []byte {
		b := []byte{0, 0, 0, 0, 1, 1, 0, 0, 0}
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
		return binary.LittleEndian.AppendUint64(b, math.Float64bits(y))
	}
	// A double MySQL prints with no exponent: a few decimals, whole, or any.
	number := func() float64 {
		switch r.Intn(4) {
		case 0:
			return math.Round((r.Float64()-0.5)*1e9) / 1e6
		case 1:
			return float64(r.Int63n(2e14) - 1e14)
		case 2:
			return math.Copysign(0, float64(r.Intn(2))-0.5)
		}
		return math.Copysign(math.Pow(10, r.Float64()*17-3)*0.999, r.Float64()-0.5)
	}
	g := func(wkt string) string { return "ST_GeomFromText('" + wkt + "')" }
	lit := func(b []byte) string { return "0x" + hex.EncodeToString(b) }
	tables := map[string][]string{}
	add := func(table string, values ...string) {
		tables[table] = append(tables[table], fmt.Sprintf("(%d, 'live', %s)", len(tables[table])+1, strings.Join(values, ", ")))
	}
	for range 3000 {
		add("pts", lit(pt(number(), number())), lit(pt(number(), number())))
		add("near", lit(pt(r.Float64()*120-10, r.Float64()*120-10)))
	}
	add("pts", lit(pt(1, 2)), "NULL")
	add("pts", "NULL", "NULL")
	add("near", "NULL")
	for i := range 12 {
		// A star around its center, never crossing itself.
		cx, cy, n := r.Float64()*100, r.Float64()*100, 3+r.Intn(20)
		var corners []string
		for k := range n {
			a, d := 2*math.Pi*(float64(k)+0.8*r.Float64())/float64(n), 5+r.Float64()*30
			corners = append(corners, fmt.Sprintf("%v %v", cx+d*math.Cos(a), cy+d*math.Sin(a)))
		}
		if i%2 == 0 {
			for a, b := 0, len(corners)-1; a < b; a, b = a+1, b-1 {
				corners[a], corners[b] = corners[b], corners[a]
			}
		}
		add("zones", g("POLYGON(("+strings.Join(append(corners, corners[0]), ",")+"))"))
	}
	add("zones", g("POLYGON((0 0,90 0,90 90,0 90,0 0),(30 30,30 60,60 60,60 30,30 30))"))
	add("zones", g("MULTIPOLYGON(((0 0,20 0,20 20,0 20,0 0)),((50 50,99 50,99 99,50 99,50 50),(60 60,60 70,70 70,60 60)))"))
	add("zones", "NULL")
	// Whole numbers: on the sides, the corners and the hole's.
	for x := range 10 {
		for y := range 10 {
			add("grid", g(fmt.Sprintf("POINT(%d %d)", x, y)))
		}
	}
	for _, wkt := range []string{"POINT(1 2)", "POINT(-0 0.1)", "POINT(0.30000000000000004 123456789.123)", "LINESTRING(0 0,1.5 1)",
		"POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,1 1))", "MULTILINESTRING((0 0,1 1),(2 2,3 3,4 4))",
		"MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5)))", "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))",
		"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 2)),POLYGON((0 0,1 0,1 1,0 0)))", "GEOMETRYCOLLECTION EMPTY", "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY)"} {
		add("shapes", g(wkt))
	}
	add("shapes", "NULL")
	for _, wkt := range []string{"POINT(0.00001 1)", "POINT(1e300 1)", "POINT(1 -1000000000000000)"} {
		add("exponents", g(wkt))
	}
	add("exponents", g("POINT(3 4)"))
	add("multipoints", g("MULTIPOINT((1 1),(2 2))"))
	add("multipoints", g("GEOMETRYCOLLECTION(MULTIPOINT((1 1)))"))
	add("multipoints", g("POINT(1 1)"))
	add("mixed", g("POINT(1 2)"))
	add("mixed", "ST_GeomFromText('POINT(4.6 -74.08)', 4326)")
	add("mixed", g("POINT(3 4)"))
	add("wgs", "ST_GeomFromText('POINT(4.6 -74.08)', 4326)")
	add("wgs", "ST_GeomFromText('POINT(1 2)', 4326)")
	add("wgs", "NULL")
	add("crossed", g("POLYGON((0 0,4 4,4 0,0 4,0 0))"))
	add("crossed", g("POLYGON((0 0,40 0,40 40,0 0))"))
	// Points and one empty geometry, which is near nothing: alone in its
	// table too.
	for _, wkt := range []string{"POINT(1 1)", "GEOMETRYCOLLECTION EMPTY", "POINT(9 9)"} {
		add("empties", g(wkt))
	}
	add("lone", g("GEOMETRYCOLLECTION EMPTY"))
	add("lone", g("GEOMETRYCOLLECTION EMPTY"))
	// Points beside every side of a polygon with a hole and a second polygon,
	// none of whose corners is whole, at a third of the side and two thirds.
	const sided = "MULTIPOLYGON(((0.5 0.5,8.25 0.5,8.25 8.75,0.5 8.75,0.5 0.5),(2.5 2.5,2.5 6.5,6.5 6.75,6.5 2.5,2.5 2.5)),((20.5 0.5,30.5 3.25,22 9.5,20.5 0.5)))"
	for _, ring := range [][][2]float64{
		{{0.5, 0.5}, {8.25, 0.5}, {8.25, 8.75}, {0.5, 8.75}, {0.5, 0.5}},
		{{2.5, 2.5}, {2.5, 6.5}, {6.5, 6.75}, {6.5, 2.5}, {2.5, 2.5}},
		{{20.5, 0.5}, {30.5, 3.25}, {22, 9.5}, {20.5, 0.5}},
	} {
		for k := range len(ring) - 1 {
			a, dx, dy := ring[k], ring[k+1][0]-ring[k][0], ring[k+1][1]-ring[k][1]
			for table, distances := range map[string][]float64{"besides": {2e-7, 1e-6, 1e-3}, "onside": {0}, "nearest": {1e-9}, "nearer": {5e-8}} {
				for _, d := range distances {
					for _, d := range []float64{d, -d} {
						for _, at := range []float64{1. / 3, 2. / 3} {
							l := math.Hypot(dx, dy)
							add(table, lit(pt(a[0]+at*dx-d*dy/l, a[1]+at*dy+d*dx/l)))
						}
					}
				}
			}
		}
	}
	// Differences whose square is 0 to a DOUBLE, or barely not.
	for _, x := range []float64{1e-170, -3e-162, 2e-162, 3e-155, 1e-154, 1e-146, 1e-100, 1e153} {
		add("tiny", lit(pt(x, 0)))
		add("tiny", lit(pt(x, x/3)))
	}
	add("strays", g("POINT(3 3)"))
	add("strays", "ST_GeomFromText('POINT(0 5)', 4326)")
	add("strays", g("POINT(20 20)"))
	// Triangles whose corners are whole numbers of six digits and points of
	// whole numbers on their sides, on their corners and one unit beside.
	within := func(n int) int { return 100000 + r.Intn(n) }
	for len(tables["wholes"]) < 600 {
		p, q, u, v := r.Intn(401)-200, r.Intn(401)-200, r.Intn(401)-200, r.Intn(401)-200
		n, m := 1+r.Intn(900), 1+r.Intn(900)
		ax, ay := within(900000), within(900000)
		bx, by := ax+n*p, ay+n*q
		cx, cy := bx+m*u, by+m*v
		if p*v == q*u || min(ax, ay, bx, by, cx, cy) < 0 || max(ax, ay, bx, by, cx, cy) > 999999 {
			continue
		}
		z := g(fmt.Sprintf("POLYGON((%d %d,%d %d,%d %d,%d %d))", ax, ay, bx, by, cx, cy, ax, ay))
		for _, w := range [][2]int{{ax, ay}, {bx, by}, {cx, cy}, {ax + r.Intn(n+1)*p, 0}, {bx + r.Intn(m+1)*u, 1}} {
			switch w[1] {
			case 0:
				if p != 0 {
					w[1] = ay + (w[0]-ax)/p*q
				} else {
					w[1] = ay
				}
			case 1:
				if u != 0 {
					w[1] = by + (w[0]-bx)/u*v
				} else {
					w[1] = by
				}
			}
			for _, d := range [][2]int{{0, 0}, {1, 0}, {0, -1}} {
				if x, y := w[0]+d[0], w[1]+d[1]; x <= 999999 && y >= 0 {
					add("wholes", z, g(fmt.Sprintf("POINT(%d %d)", x, y)))
				}
			}
		}
	}
	// Coordinates of one to twenty million with decimals, and points 2e-7 to
	// 1e-3 from a side.
	for len(tables["millions"]) < 600 {
		var c [3][2]float64
		for i := range c {
			c[i] = [2]float64{1e6 + r.Float64()*1.9e7, 1e6 + r.Float64()*1.9e7}
		}
		z := g(fmt.Sprintf("POLYGON((%v %v,%v %v,%v %v,%v %v))", c[0][0], c[0][1], c[1][0], c[1][1], c[2][0], c[2][1], c[0][0], c[0][1]))
		for i := range c {
			a, b := c[i], c[(i+1)%3]
			dx, dy := b[0]-a[0], b[1]-a[1]
			for _, d := range []float64{2e-7, -2e-7, 1e-6, -1e-6, 1e-3, -1e-3} {
				at := 0.1 + 0.8*r.Float64()
				add("millions", z, lit(pt(a[0]+at*dx-d*dy/math.Hypot(dx, dy), a[1]+at*dy+d*dx/math.Hypot(dx, dy))))
			}
		}
	}
	// One polygon and one point far from its sides, the polygon or the point
	// past what the copy takes in one direction alone.
	var pairs []string
	for table, zg := range map[string][2]string{
		"farwest":    {"POLYGON((-30000000 0.5,10 0.5,10 100,-30000000 100,-30000000 0.5))", "POINT(5.5 50)"},
		"farsouth":   {"POLYGON((0.5 -30000000,100 -30000000,100 10,0.5 10,0.5 -30000000))", "POINT(50 5.5)"},
		"westpoint":  {"POLYGON((0.5 0.5,10 0.5,10 10,0.5 10,0.5 0.5))", "POINT(-30000000 5)"},
		"southpoint": {"POLYGON((0.5 0.5,10 0.5,10 10,0.5 10,0.5 0.5))", "POINT(5 -30000000)"},
		"west":       {"POLYGON((-20000000 0.5,10 0.5,10 100,-20000000 100,-20000000 0.5))", "POINT(5.5 50)"},
		"south":      {"POLYGON((0.5 -20000000,100 -20000000,100 10,0.5 10,0.5 -20000000))", "POINT(50 5.5)"},
		// A side of 0.47: short beside a height of ten million, and not
		// beside a width of ten.
		"tallshort": {"POLYGON((0.5 0,10.5 0,10.5 10000000,5 10000000.25,4.6 10000000,0.5 10000000,0.5 0))", "POINT(5.25 5000)"},
		"tall":      {"POLYGON((0.5 0,10.5 0,10.5 10000000,5 10000002.25,0.5 10000000,0.5 0))", "POINT(5.25 5000)"},
		// Half a unit wide, with a side of 6e-8 or none.
		"smallshort": {"POLYGON((0.25 0.25,0.75 0.25,0.75 0.75,0.25000006 0.75,0.25 0.75,0.25 0.25))", "POINT(0.5 0.4)"},
		"small":      {"POLYGON((0.25 0.25,0.75 0.25,0.75 0.75,0.25 0.75,0.25 0.25))", "POINT(0.5 0.4)"},
	} {
		pairs = append(pairs, table)
		add(table, g(zg[0]), g(zg[1]))
		add(table, g(zg[0]), g(zg[1]))
	}
	for _, p := range [][3]string{{"1 2", "9 1", "7"}, {"1 2.5", "3 1", "5"}, {"-4 2", "-5 1", "1"}, {"20 3", "1 1", "3"}} {
		add("places", g("POINT("+p[0]+")"), g("POINT("+p[1]+")"), "'"+p[2]+"'")
	}
	// MySQL stores these when it is given their bytes.
	add("notnumbers", lit(pt(1, 2)))
	add("notnumbers", lit(pt(math.NaN(), math.NaN())))
	add("notnumbers", lit(pt(math.Inf(1), 1)))
	columns := map[string]string{
		"pts": "p POINT NULL SRID 0, q POINT NULL", "near": "p POINT NULL", "zones": "z GEOMETRY NULL SRID 0", "wgs": "g POINT NULL SRID 4326",
		"places": "g POINT NULL, h POINT NULL, x VARCHAR(8) NOT NULL",
	}
	for _, table := range append([]string{"wholes", "millions"}, pairs...) {
		columns[table] = "z GEOMETRY NULL, g POINT NULL"
	}

	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, loadSpatialTables(t, src, tables, columns))

	probe := extension
	bench := startSpatialBench(t, sourceDSN, srcName, baseDir, func() duckdbext.Result { return probe })
	source, port, check := bench.source, bench.port, bench.check

	const box = "POLYGON((0 0,8 0,8 8,0 8,0 0),(2 2,2 6,6 6,6 2,2 2))"
	inBox := func(f string) string {
		if f == "ST_Within" {
			return "ST_Within(g, " + g(box) + ")"
		}
		return f + "(" + g(box) + ", g)"
	}
	// What a client is told each column holds, with a name of its own and
	// without one.
	const described = "SELECT side, ST_AsText(p) AS t, ST_X(p) AS x, ST_Distance(p, ST_GeomFromText('POINT(50 50)')) AS d, ST_Contains(ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))'), p) AS c FROM near"
	const unnamed = "SELECT side, ST_X(p), st_astext( p ), ST_Distance(p, ST_GeomFromText('POINT(50 50)')) FROM near"
	cases := []spatialCase{
		// The setup routes a full scan to the copy.
		{"SELECT side, id FROM pts", "copy"},
		{"SELECT side, id, ST_AsText(g) FROM shapes", "copy"},
		{"SELECT side, id, st_astext ( `g` ) AS `g`, ST_AsText(g) FROM `shapes` WHERE id + 0 > 1", "copy"},
		{"SELECT side, ST_AsText(p), ST_AsText(q) AS t, ST_X(p) AS x, ST_Y(p), ST_X(q), ST_Y(q) FROM pts", "copy"},
		{"SELECT side, id, ST_Distance(p, q) AS d FROM pts", "copy"},
		{"SELECT side, id, ST_Distance(p, ST_GeomFromText('POINT(12.5 -3.25)')) FROM pts", "copy"},
		{"SELECT side, id, ST_Distance(ST_GeomFromText('point( 1e2 +.5 )'), p) FROM pts", "copy"},
		{"SELECT side, id FROM pts WHERE ST_X(p) > 100.25 AND ST_Y(p) <= -3", "copy"},
		{"SELECT side, id FROM pts WHERE ST_X(p) = 0", "copy"},
		{"SELECT side, id FROM near WHERE ST_Distance(p, ST_GeomFromText('POINT(50 50)')) < 10.5", "copy"},
		{"SELECT side, id, ST_X(p) AS x FROM near ORDER BY x, id", "copy"},
		{"SELECT side, id FROM near ORDER BY ST_Distance(near.p, ST_GeomFromText('POINT(50 50)')), id", "copy"},
		{"SELECT side, id FROM near WHERE ST_Contains(ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))'), p)", "copy"},
		{"SELECT side, id, ST_Contains(ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))'), p) AS c FROM near", "copy"},
		{"SELECT MIN(z.side), z.id, COUNT(*) FROM zones z JOIN near n ON ST_Contains(z.z, n.p) GROUP BY z.id", "copy"},
		{"SELECT z.side, z.id, n.id FROM zones z JOIN near n ON ST_Within(n.p, z.z) WHERE n.id > 1000", "copy"},
		{"SELECT z.side, z.id, n.id FROM near n, zones z WHERE ST_Intersects(z.z, n.p) AND z.id <> 3", "copy"},
		{"SELECT z.side, z.id, n.id FROM zones z LEFT JOIN near n ON ST_Intersects(n.p, z.z) AND n.id < 50", "copy"},
		{"SELECT MIN(side), COUNT(*) FROM (SELECT side, id FROM near WHERE ST_Within(p, ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))'))) d", "copy"},
		{"WITH c AS (SELECT side, id FROM near WHERE ST_Contains(ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))'), p)) SELECT side, id FROM c", "copy"},
		{"SELECT side, id, " + inBox("ST_Contains") + ", " + inBox("ST_Within") + ", " + inBox("ST_Intersects") + " FROM grid", "copy"},
		{"SELECT side, id FROM grid WHERE " + inBox("ST_Contains"), "copy"},
		{"SELECT side, id FROM grid WHERE " + inBox("ST_Intersects"), "copy"},
		{"SELECT side, id, ST_X(g), ST_Y(g) FROM exponents", "copy"},

		// Values and a predicate in one statement: with the extension loaded
		// the engine has more forms of the functions the values are made of.
		{described, "copy"},
		{unnamed, "copy"},
		{"SELECT side, id, ST_AsText(p), ST_X(p), ST_Y(p) FROM near WHERE ST_Contains(ST_GeomFromText('POLYGON((10.5 10.5,70.25 20,60 80.125,10.5 10.5))'), p)", "copy"},
		{"SELECT s.side, s.id, ST_AsText(s.g) FROM shapes s JOIN near n ON n.id + 0 = s.id WHERE ST_Intersects(ST_GeomFromText('POLYGON((-50 -50,150 -50,150 150,-50 150,-50 -50))'), n.p)", "copy"},
		// Not whole numbers, 2e-7 to 1e-3 from a side, a corner's two, a hole's
		// or the second polygon's, inside and out.
		{"SELECT side, id, ST_Contains(" + g(sided) + ", g), ST_Within(g, " + g(sided) + "), ST_Intersects(" + g(sided) + ", g) FROM besides", "copy"},
		{"SELECT side, id FROM besides WHERE ST_Intersects(g, " + g(sided) + ")", "copy"},
		{"SELECT side, id, ST_Distance(g, ST_GeomFromText('POINT(0 0)')) FROM tiny", "copy"},

		// On a side, and nearer than that to it.
		{"SELECT side, id, ST_Contains(" + g(sided) + ", g) FROM onside", "value"},
		{"SELECT side, id, ST_Contains(" + g(sided) + ", g) FROM nearest", "value"},
		{"SELECT side, id, ST_Contains(" + g(sided) + ", g) FROM nearer", "value"},
		// A point in SRID 4326 whose numbers are on a side: an error on MySQL
		// (3033), and never a row left out.
		{"SELECT side, id FROM strays WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,8 0,8 8,0 8,0 0))'), g)", "value"},
		{"SELECT side, id FROM strays WHERE ST_Within(g, ST_GeomFromText('POLYGON((0 0,8 0,8 8,0 8,0 0))'))", "value"},
		// A polygon that crosses itself, and a point where it does.
		{"SELECT side, id FROM crossed WHERE ST_Intersects(g, ST_GeomFromText('POINT(2 2)'))", "value"},
		{"SELECT side, id, ST_Contains(g, ST_GeomFromText('POINT(1 1)')) FROM shapes", "value"},
		{"SELECT side, id, ST_AsText(g) FROM notnumbers", "value"},
		{"SELECT side, id, ST_Y(g) FROM notnumbers", "value"},
		{"SELECT side, id, ST_AsText(g) FROM exponents", "value"},
		{"SELECT side, id, ST_AsText(g) FROM multipoints", "value"},
		{"SELECT side, id, ST_AsText(g) FROM mixed", "value"},
		{"SELECT side, id, ST_X(g) FROM mixed", "value"},
		{"SELECT side, id, ST_AsText(g), ST_X(g), ST_Y(g) FROM wgs", "value"},
		{"SELECT side, id FROM wgs WHERE ST_Contains(ST_GeomFromText('POLYGON((0 -80,10 -80,10 -70,0 -70,0 -80))', 4326), g)", "veto"},
		{"SELECT side, id FROM wgs WHERE ST_Contains(ST_GeomFromText('POLYGON((0 -80,10 -80,10 -70,0 -70,0 -80))'), g)", "value"},
		// One table in SRID 0 and the other in 4326.
		{"SELECT pts.side, pts.id, ST_X(p), ST_X(g) FROM pts JOIN wgs ON pts.id = wgs.id", "value"},
		{"SELECT side, id, ST_X(g) FROM shapes", "value"},
		{"SELECT side, id, ST_Distance(g, ST_GeomFromText('POINT(1 1)')) FROM shapes", "value"},
		{"SELECT side, id, " + inBox("ST_Contains") + " FROM empties", "value"},
		{"SELECT side, id, " + inBox("ST_Within") + " FROM empties", "value"},
		{"SELECT side, id, " + inBox("ST_Intersects") + " FROM empties", "value"},
		{"SELECT side, id, ST_Intersects(g, " + g(box) + ") FROM lone", "value"},
		{"SELECT side, id, " + inBox("ST_Contains") + " FROM lone", "value"},
		{"SELECT side, id FROM empties WHERE " + inBox("ST_Contains"), "value"},
		{"SELECT side, id FROM empties WHERE " + inBox("ST_Within"), "value"},
		{"SELECT side, id FROM empties WHERE " + inBox("ST_Intersects"), "value"},
		{"SELECT side, id FROM crossed WHERE ST_Contains(g, ST_GeomFromText('POINT(2 1)'))", "value"},
		// A point on a side that is not made of whole numbers.
		{"SELECT side, id FROM grid WHERE ST_Intersects(ST_GeomFromText('POLYGON((0 0.5,8 0,8 8,0 8,0 0.5))'), g)", "value"},
		{"SELECT side, id, ST_SRID(g) FROM grid", "veto"},
		{"SELECT side, id, ST_AsText(ST_Buffer(g, 1)) FROM grid", "veto"},
		{"SELECT side, id FROM grid WHERE " + inBox("ST_Contains") + " = 1", "veto"},
		{"SELECT side, ST_AsText(g) AS t FROM shapes ORDER BY t", "veto"},
		// The source refuses the text: its error is the client's.
		{"SELECT side, id FROM grid WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,8 0,8 8,0 8))'), g)", "veto"},
		{"SELECT side, ST_X('x') FROM grid", "veto"},
	}
	of := func(table string) string {
		return "SELECT side, id, ST_Contains(z, g), ST_Within(g, z), ST_Intersects(z, g) FROM " + table
	}
	cases = append(cases,
		// Whole numbers of six digits, on the sides and the corners too, and
		// the largest coordinates there are, 2e-7 or more from every side.
		spatialCase{of("wholes"), "copy"}, spatialCase{of("millions"), "copy"},
		// Past the size the copy takes, to the west and to the south alone.
		spatialCase{of("farwest"), "value"}, spatialCase{of("farsouth"), "value"},
		spatialCase{of("westpoint"), "value"}, spatialCase{of("southpoint"), "value"},
		spatialCase{of("west"), "copy"}, spatialCase{of("south"), "copy"},
		// A side is short beside the polygon's height, or on its own.
		spatialCase{of("tallshort"), "value"}, spatialCase{of("tall"), "copy"},
		spatialCase{of("smallshort"), "value"}, spatialCase{of("small"), "copy"},
	)
	// A place written with a sign or in parentheses in the ORDER BY: the
	// copy would sort by nothing, or a text by its bytes, where 2.5) is after
	// 2). In the order the rows come.
	for _, by := range []string{"3", "(3)", "((3)) DESC", "+3", "(+3) DESC", "+(+ 3)"} {
		for _, value := range []string{"ST_AsText(g)", "ST_X(g)", "ST_Distance(g, ST_GeomFromText('POINT(1 2)'))", "ST_Within(g, ST_GeomFromText('POLYGON((0.5 0.5,1.5 0.5,1.5 2.2,0.5 2.2,0.5 0.5))'))"} {
			who := "veto"
			if by == "3" && value != "ST_AsText(g)" {
				who = "copy"
			}
			cases = append(cases, spatialCase{"SELECT side, id, " + value + " FROM places ORDER BY " + by + ", id", who})
		}
	}
	for _, stmt := range []string{
		// A name that is a column of the table and one of the answer.
		"SELECT side, id, h AS 'g' FROM places ORDER BY ST_X(g), id",
		"SELECT side, id, ST_X(g) AS x FROM places ORDER BY ABS(x), id",
		// An OR beside the call, near or far.
		"SELECT side, id FROM places WHERE ST_X(g) > 0 AND id = 1 OR x = '1'",
		"SELECT side, id FROM places WHERE x = '1' OR id = 1 AND ST_X(g) > 0",
		"SELECT p.side, p.id FROM places p JOIN places q ON ST_X(p.g) > 0 AND q.id = 1 OR q.x = '9'",
	} {
		cases = append(cases, spatialCase{stmt, "veto"})
	}
	cases = append(cases, spatialCase{"SELECT side, id, ST_X(g) AS x FROM places ORDER BY x, id", "copy"},
		spatialCase{"SELECT side, id FROM places WHERE ST_X(g) > 0 AND (id = 1 OR x = '1')", "copy"})
	for _, c := range cases {
		check(c)
	}

	for stmt, want := range map[string][]string{
		described: {"side text", "t text", "x double", "d double", "c integer"},
		unnamed:   {"side text", "ST_X(p) double", "st_astext( p ) text", "ST_Distance(p, ST_GeomFromText('POINT(50 50)')) double"},
	} {
		fromSource, fromPort := spatialColumns(t, source, stmt), spatialColumns(t, port, stmt)
		t.Logf("columns: source %v, port %v", fromSource, fromPort)
		if !slices.Equal(fromSource, want) || !slices.Equal(fromPort, want) {
			t.Errorf("columns: source %v, port %v, want %v", fromSource, fromPort, want)
		}
	}

	// Two conditions in the order written: MySQL reads ST_X of a row the
	// second one leaves out and fails, the copy may leave it out first and
	// answer. In the other order both answer.
	for stmt, fails := range map[string]bool{
		"SELECT side, id FROM shapes WHERE ST_X(g) > 0 AND id + 0 <= 3": true,
		"SELECT side, id FROM shapes WHERE id + 0 <= 3 AND ST_X(g) > 0": false,
	} {
		_, fromSource, sourceErr := spatialPackets(source, stmt)
		side, fromPort, err := spatialPackets(port, stmt)
		t.Logf("%s: source %q %v, port %s %q %v", stmt, fromSource, sourceErr, side, fromPort, err)
		if (sourceErr != nil) != fails || err != nil || side != "copy" || len(fromPort) != 2 || !fails && !slices.Equal(fromSource, fromPort) {
			t.Errorf("%s: source %q %v, port %s %q %v", stmt, fromSource, sourceErr, side, fromPort, err)
		}
	}

	// Prepared, the source answers, with a parameter or none.
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", bench.server, bench.addr, srcName), "+00:00"))
	for _, stmt := range []string{"SELECT side, ST_AsText(p) FROM pts WHERE id <> ?", "SELECT side, id FROM grid WHERE ST_X(g) > 3 AND id <> ?"} {
		if sides, _, err := spatialAnswer(routed, stmt, 3); err != nil || sides["copy"] || !sides["live"] {
			t.Errorf("%s (prepared): answered by %v, %v; want the source", stmt, sides, err)
		}
	}

	// Without the extension, a predicate is the source's and the rest is not
	// touched. Built for another DuckDB it does not load, whatever the probe
	// thinks: the source answers and the client sees no error.
	probe = duckdbext.Result{Name: "spatial", State: duckdbext.StateMissing, Path: "/nowhere", From: duckdbext.FromSystem}
	check(spatialCase{"SELECT side, id FROM grid WHERE " + inBox("ST_Contains"), "veto"})
	check(spatialCase{"SELECT side, id, ST_AsText(g), ST_X(g) FROM grid", "copy"})
	probe = duckdbext.Result{Name: "spatial", State: duckdbext.StateFound, Path: t.TempDir() + "/spatial.duckdb_extension", From: duckdbext.FromSystem}
	check(spatialCase{"SELECT side, id FROM grid WHERE " + inBox("ST_Contains"), "refused"})

	spatialLiteralsAreMySQLs(t, src, r)
}

// loadSpatialTables makes tables in the source, each from its rows as SQL
// writes them and the columns after its id and its side, and returns them for
// the copy.
func loadSpatialTables(t *testing.T, src *sql.DB, tables map[string][]string, columns map[string]string) []orderTable {
	t.Helper()
	var snapshot []orderTable
	for table, rows := range tables {
		cols := columns[table]
		if cols == "" {
			cols = "g GEOMETRY NULL"
		}
		if _, err := src.Exec("CREATE TABLE " + table + " (id INT NOT NULL PRIMARY KEY, side VARCHAR(8) NOT NULL, " + cols + ")"); err != nil {
			t.Fatal(err)
		}
		for len(rows) > 0 {
			n := min(500, len(rows))
			if _, err := src.Exec("INSERT INTO " + table + " VALUES " + strings.Join(rows[:n], ",")); err != nil {
				t.Fatalf("%s: %v", table, err)
			}
			rows = rows[n:]
		}
		if _, err := src.Exec("ANALYZE TABLE " + table); err != nil {
			t.Fatal(err)
		}
		snapshot = append(snapshot, spatialTable(t, src, table))
	}
	return snapshot
}

type spatialCase struct {
	stmt string
	// by: who answers. "copy"; or the source, for a "value" the copy met
	// and refused, or by a "veto", the copy not tried, or "refused", a
	// fault of the copy.
	by string
}

// spatialBench is a source and the routing port in front of it.
type spatialBench struct {
	t            *testing.T
	source, port *gomysqlclient.Conn
	server, addr string
	srv          *console.Server
	// The port remembers the shape of a statement whose value the copy
	// refused: a second case of the shape would not try the copy.
	refused map[string]bool
}

func startSpatialBench(t *testing.T, sourceDSN, srcName, baseDir string, probe func() duckdbext.Result) *spatialBench {
	t.Helper()
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: seedFlashbackIndex(t, "alice", time.Now().UTC().Truncate(time.Hour)), SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg, SpatialProbe: probe,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: 24 * time.Hour, ScanRows: 2}})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: 24 * time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	cfg, err := drivermysql.ParseDSN(sourceDSN)
	if err != nil {
		t.Fatal(err)
	}
	return &spatialBench{t: t, server: ent.ID, addr: ln.Addr().String(), srv: srv, refused: map[string]bool{},
		source: spatialWire(t, cfg.Addr, cfg.User, cfg.Passwd, srcName), port: spatialWire(t, ln.Addr().String(), ent.ID, "tok", srcName)}
}

func (b *spatialBench) reasons() map[string]uint64 {
	return b.srv.RouterNumbers().Servers[b.server].Reasons
}

// check runs c on the source and through the port, and compares the rows as they
// come, who answered and what the port counted.
func (b *spatialBench) check(c spatialCase) {
	t := b.t
	t.Helper()
	_, want, wantErr := spatialPackets(b.source, c.stmt)
	before := b.reasons()
	side, got, err := spatialPackets(b.port, c.stmt)
	after := b.reasons()
	t.Logf("%s: %d rows from %s (refused +%d) %v", c.stmt, len(got), side, after["copy_spatial_value"]-before["copy_spatial_value"], err)
	if mysqlErrorText(err) != mysqlErrorText(wantErr) {
		t.Errorf("%s through the port: %v, want the source's %v", c.stmt, err, wantErr)
		return
	}
	wantSide := "live"
	if c.by == "copy" {
		wantSide = "copy"
	}
	if err == nil && side != wantSide {
		t.Errorf("%s through the port: answered by %s, want %s; reasons %v, before %v", c.stmt, side, wantSide, after, before)
	}
	reason := map[string]string{"copy": "expensive_plan", "value": "copy_spatial_value", "veto": "veto", "refused": "copy_refused"}[c.by]
	if n := after[reason] - before[reason]; n != 1 {
		t.Errorf("%s: counted %d as %s, want 1; reasons %v, before %v", c.stmt, n, reason, after, before)
	}
	for name, n := range after {
		if added := n - before[name]; name != reason && added != 0 {
			t.Errorf("%s: counted %d as %s, want 1 as %s alone", c.stmt, added, name, reason)
		}
	}
	if shape := readrouter.Fingerprint(c.stmt); c.by == "value" {
		if b.refused[shape] {
			t.Errorf("%s: a case before it has the same shape, so the copy was not tried", c.stmt)
		}
		b.refused[shape] = true
	}
	if err == nil && len(want) == 0 {
		t.Errorf("%s: no rows, the case compares nothing", c.stmt)
	}
	different := 0
	for i := range want {
		if i >= len(got) || got[i] != want[i] {
			if different++; different <= 3 && i < len(got) {
				t.Errorf("%s:\n got %q\nwant %q", c.stmt, got[i], want[i])
			}
		}
	}
	if different > 0 || len(got) != len(want) {
		t.Errorf("%s: %d of %d rows differ, the port gave %d", c.stmt, different, len(want), len(got))
	}
}

// spatialLiteralsAreMySQLs: the bytes the port writes for a geometry given as
// text are the ones MySQL stores for it, numbers of up to 17 digits included.
func spatialLiteralsAreMySQLs(t *testing.T, src *sql.DB, r *rand.Rand) {
	t.Helper()
	written := regexp.MustCompile(`from_hex\('([0-9A-F]+)'\)`)
	num := func() string {
		digits := strconv.FormatInt(r.Int63n(int64(math.Pow10(1+r.Intn(17)))), 10)
		if k := r.Intn(len(digits) + 1); r.Intn(4) > 0 {
			digits = digits[:k] + "." + digits[k:]
		}
		if digits == "." {
			digits = "0"
		}
		if r.Intn(3) == 0 {
			digits += "e" + strconv.Itoa(r.Intn(60)-30)
		}
		return []string{"", "-", "+"}[r.Intn(3)] + digits
	}
	const n = 5000
	different := 0
	for range n / 100 {
		var texts, exprs []string
		for range 100 {
			text := "POINT(" + num() + " " + num() + ")"
			if r.Intn(10) == 0 {
				a, b, c := num()+" "+num(), num()+" "+num(), num()+" "+num()
				text = "MULTIPOLYGON (( ( " + a + ", " + b + "," + c + " ,\n" + a + ") ))"
			}
			texts = append(texts, text)
			exprs = append(exprs, "HEX(ST_GeomFromText('"+text+"'))")
		}
		cells, ptrs := make([]string, 100), make([]any, 100)
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := src.QueryRow("SELECT " + strings.Join(exprs, ", ")).Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		for i, text := range texts {
			out, why := readrouter.ForCopyOpts("SELECT id FROM t WHERE ST_Contains(ST_GeomFromText('"+text+"'), g)", readrouter.CopyOptions{MySQLSpatial: true})
			m := written.FindStringSubmatch(out)
			if why != "" || m == nil || m[1] != cells[i] {
				if different++; different <= 5 {
					t.Errorf("%s: the port writes %q (%s), MySQL stores %s", text, out, why, cells[i])
				}
			}
		}
	}
	t.Logf("%d of %d geometries written as text differ", different, n)
}

// downloadSpatial installs DuckDB's spatial extension for the linked engine
// into a folder of the test's and returns what the program's probe says of it.
func downloadSpatial(t *testing.T) duckdbext.Result {
	t.Helper()
	dir := t.TempDir()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for try := 1; ; try++ {
		if _, err = db.Exec("SET extension_directory = '" + dir + "'; INSTALL spatial"); err == nil {
			break
		}
		if try == 4 {
			t.Fatalf("download DuckDB's spatial extension: %v", err)
		}
		time.Sleep(time.Duration(try) * 5 * time.Second)
	}
	t.Setenv(duckdbext.DirEnv, dir)
	res := duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify()})
	if res.State != duckdbext.StateFound {
		t.Fatalf("the probe does not find the file DuckDB just installed: %s", res.Summary())
	}
	return res
}

// spatialTable is a table of the source for the copy: its rows saying "copy",
// each geometry as the bytes the source stores.
func spatialTable(t *testing.T, src *sql.DB, table string) orderTable {
	t.Helper()
	var name, ddl string
	if err := src.QueryRow("SHOW CREATE TABLE "+table).Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	rs, err := src.Query("SELECT * FROM " + table + " ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	cols, err := rs.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var rows [][]string
	for rs.Next() {
		cells, ptrs := make([]sql.RawBytes, len(cols)), make([]any, len(cols))
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		row := []string{string(cells[0]), "copy"}
		for _, c := range cells[2:] {
			if c == nil {
				row = append(row, `\N`)
			} else {
				row = append(row, "0x"+strings.ToUpper(hex.EncodeToString(c)))
			}
		}
		rows = append(rows, row)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return orderTable{name: table, ddl: ddl + ";\n", rows: rows, footer: true}
}

// spatialWire is a connection that hands back the rows as they came.
func spatialWire(t *testing.T, addr, user, password, db string) *gomysqlclient.Conn {
	t.Helper()
	c, err := gomysqlclient.Connect(addr, user, password, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if _, err := c.Execute("SET time_zone = '+00:00'"); err != nil {
		t.Fatal(err)
	}
	return c
}

// spatialPackets runs stmt as text and returns its rows' packets without
// their first column, which says which side answered, sorted unless the
// statement sorts them.
func spatialPackets(c *gomysqlclient.Conn, stmt string) (side string, rows []string, err error) {
	res, err := c.Execute(stmt)
	if err != nil {
		return "", nil, err
	}
	for _, p := range res.RowDatas {
		// "\x04live" or "\x04copy".
		if len(p) < 5 || p[0] != 4 || side != "" && side != string(p[1:5]) {
			return "", nil, fmt.Errorf("a row that does not start with one side: %q", []byte(p))
		}
		side = string(p[1:5])
		rows = append(rows, string(p[5:]))
	}
	if !strings.Contains(stmt, "ORDER BY") {
		sort.Strings(rows)
	}
	return side, rows, nil
}

// spatialColumns is the name of each column stmt returns and the kind of value
// its type announces.
func spatialColumns(t *testing.T, c *gomysqlclient.Conn, stmt string) []string {
	t.Helper()
	res, err := c.Execute(stmt)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range res.Fields {
		kind := fmt.Sprintf("type %d", f.Type)
		switch f.Type {
		case gomysql.MYSQL_TYPE_TINY, gomysql.MYSQL_TYPE_SHORT, gomysql.MYSQL_TYPE_LONG, gomysql.MYSQL_TYPE_LONGLONG, gomysql.MYSQL_TYPE_INT24:
			kind = "integer"
		case gomysql.MYSQL_TYPE_DOUBLE:
			kind = "double"
		case gomysql.MYSQL_TYPE_STRING, gomysql.MYSQL_TYPE_VAR_STRING, gomysql.MYSQL_TYPE_VARCHAR, gomysql.MYSQL_TYPE_BLOB, gomysql.MYSQL_TYPE_MEDIUM_BLOB, gomysql.MYSQL_TYPE_LONG_BLOB, gomysql.MYSQL_TYPE_TINY_BLOB:
			kind = "text"
			if f.Charset == 63 {
				kind = "bytes"
			}
		}
		t.Logf("%s: type %d, character set %d, length %d, flags %d", f.Name, f.Type, f.Charset, f.ColumnLength, f.Flag)
		out = append(out, string(f.Name)+" "+kind)
	}
	return out
}

func mysqlErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
