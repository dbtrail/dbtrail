//go:build integration

package consoleapp

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3713: ST_Distance of two points in SRID 4326 is answered by the copy with
// the source's rows as they are on the wire, over a source that computes it as
// the copy does, and by the source over any other; SRID 0 by the copy over
// both. Against a real MySQL and a real copy.
//
// Which one a source is, the test says and does not ask: MySQL 8.0 on x86-64
// is another, and so is mysql:8.0.30 on any machine (BINTRAIL_TEST_OTHER_MATH=1).
func TestIntegrationSpatialDistance4326AnswersAsMySQL(t *testing.T) {
	logs := captureSlogFor(t)
	srcDB, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	var version, machine string
	if err := srcDB.QueryRow("SELECT VERSION(), @@version_compile_machine").Scan(&version, &machine); err != nil {
		t.Fatal(err)
	}
	otherMath := os.Getenv("BINTRAIL_TEST_OTHER_MATH") == "1"
	other := strings.HasPrefix(version, "8.0.") && machine == "x86_64" || otherMath
	t.Logf("source: %s on %s; it computes ST_Distance in SRID 4326 as the copy: %v", version, machine, !other)

	r := rand.New(rand.NewSource(4326))
	pt := func(srid uint32, long, lat float64) string {
		b := append(binary.LittleEndian.AppendUint32(nil, srid), 1, 1, 0, 0, 0)
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(long))
		return fmt.Sprintf("0x%X", binary.LittleEndian.AppendUint64(b, math.Float64bits(lat)))
	}
	tables := map[string][]string{}
	add := func(table string, values ...string) {
		tables[table] = append(tables[table], fmt.Sprintf("(%d, 'live', %s)", len(tables[table])+1, strings.Join(values, ", ")))
	}
	opposite := func(long float64) float64 {
		if long > 0 {
			return long - 180
		}
		return long + 180
	}
	for i := range 6000 {
		x, y, u, v := 180-r.Float64()*360, 90-r.Float64()*180, 180-r.Float64()*360, 90-r.Float64()*180
		switch i % 11 {
		case 1: // the same point
			u, v = x, y
		case 2: // the other end of the world
			u, v = opposite(x), -y
		case 3: // next to it
			u, v = opposite(x), -y*(1-1e-6*r.Float64())
		case 4: // the same meridian
			u = x
		case 5: // the opposite one
			u = opposite(x)
		case 6: // a pole
			y = []float64{90, -90}[r.Intn(2)]
		case 7: // on both sides of the 180th meridian
			x, u = 180-r.Float64()/10, r.Float64()/10-180
		case 8: // a city, in millionths of a degree
			x, y = math.Round(x*1e6)/1e6, math.Round(y*0.9e6)/1e6
			u, v = math.Round((x*0.999+0.01)*1e6)/1e6, math.Round((y+0.05*r.Float64())*1e6)/1e6
		case 9:
			x, y, u, v = math.Round(x), math.Round(y), math.Round(u), math.Round(v)
		case 10: // from less than a millimeter to a few meters apart
			near := func() float64 { return math.Pow(10, -10+5*r.Float64()) * float64(1-2*r.Intn(2)) }
			x, y = x*0.99, y*0.99
			u, v = x+near()*float64(r.Intn(4)), y+near()*float64(r.Intn(4)) // one in four, the same meridian or parallel
		}
		add("world", pt(4326, x, y), pt(4326, u, v))
		add("plane", pt(0, x, y), pt(0, u, v))
	}
	for _, x := range []float64{-180, 0, 180} {
		for _, y := range []float64{-90, 0, 10, 90} {
			for _, u := range []float64{-180, 0, 180} {
				for _, v := range []float64{-90, 0, 20, 90} {
					add("world", pt(4326, x, y), pt(4326, u, v))
				}
			}
		}
	}
	add("world", pt(4326, 1, 2), "NULL")
	add("world", "NULL", pt(4326, 1, 2))
	add("world", "NULL", "NULL")
	add("world", pt(4326, 0, 0), pt(4326, 1e-25, 0))
	add("world", pt(4326, 0, 0), pt(4326, 1e-170, 1e-170))
	// Each row in its own SRID, both sides alike, and one row whose are not.
	alike := [][2]string{{pt(0, 1, 2), pt(0, 3, 4)}, {pt(4326, 1, 2), pt(4326, 3, 4)}, {"NULL", pt(4326, 3, 4)}, {pt(0, 1, 2), "NULL"}}
	for _, p := range alike {
		add("alike", p[0], p[1])
		add("torn", p[0], p[1])
		add("tornback", p[0], p[1])
	}
	add("torn", pt(4326, 1, 2), pt(0, 3, 4))
	add("tornback", pt(0, 1, 2), pt(4326, 3, 4))
	// What the copy leaves to the source, by its rows.
	for table, p := range map[string][2]string{
		"etrs": {pt(4258, 1, 2), pt(4258, 3, 4)}, "wide": {pt(4326, 1, 2), pt(4326, 200, 4)}, "west": {pt(4326, -180.5, 2), pt(4326, 1, 4)},
		"high": {pt(4326, 1, 2), pt(4326, 1, 90.5)}, "nan": {pt(4326, math.NaN(), 2), pt(4326, 1, 2)}, "nanlat": {pt(4326, 1, 2), pt(4326, 1, math.NaN())},
		"inf": {pt(4326, 1, 2), pt(4326, 1, math.Inf(1))}, "line": {pt(4326, 1, 2), "ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)"},
		"multi": {pt(4326, 1, 2), "ST_GeomFromText('MULTIPOINT((1 1),(2 2))', 4326)"}, "nullwide": {"NULL", pt(4326, 200, 4)}, "nullnan": {pt(4326, 1, math.NaN()), "NULL"}, "nullline": {"NULL", "ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)"},
	} {
		add(table, p[0], p[1])
		add(table, pt(0, 1, 2), pt(0, 3, 4)) // the plan of one row is a cheap one, and MySQL's
	}
	columns := map[string]string{"world": "g POINT NULL SRID 4326, h POINT NULL SRID 4326", "plane": "g POINT NULL SRID 0, h POINT NULL"}
	for table := range tables {
		if columns[table] == "" {
			columns[table] = "g GEOMETRY NULL, h GEOMETRY NULL"
		}
	}
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, loadSpatialTables(t, src, tables, columns))
	bench := startSpatialBench(t, sourceDSN, srcName, baseDir, func() duckdbext.Result {
		return duckdbext.Result{Name: "spatial", State: duckdbext.StateMissing, Path: "/nowhere", From: duckdbext.FromSystem}
	})

	const bogota = "ST_GeomFromText('POINT(4.6 -74.08)', 4326)"
	of := func(table string) string { return "SELECT side, id, ST_Distance(g, h) FROM " + table }
	for _, c := range []struct{ stmt, same, other string }{
		{of("plane"), "copy", "copy"},
		{of("world"), "copy", "value"},
		{of("alike"), "copy", "value"},
		// MySQL reads the NULL first: no error, whatever the other is.
		{of("nullwide"), "copy", "value"},
		{of("nullnan"), "copy", "value"},
		{"SELECT side, id, st_DISTANCE ( `h` , g ) AS `g` FROM `world` WHERE id + 0 > 1", "copy", "value"},
		{"SELECT side, id FROM world WHERE id + 0 > 5 AND ST_Distance(g, h) = 0", "copy", "value"},
		{"SELECT side, id FROM world WHERE ST_Distance(g, h) > 20003000", "copy", "value"},
		{"SELECT side, id, ST_Distance(g, h) FROM world ORDER BY 3 DESC, 2 LIMIT 50", "copy", "value"},
		{"SELECT side, id, ST_Distance(g, h), ST_Distance_Sphere(g, h) FROM world", "copy", "value"},
		{"SELECT MIN(side), COUNT(*) FROM (SELECT side, id FROM world WHERE ST_Distance(g, h) > 100) d", "copy", "value"},
		{"SELECT side, id, ST_Distance(g, " + bogota + ") AS d FROM world", "copy", "veto"},
		{"SELECT side, id, ST_Distance(ST_GeomFromText('POINT(-90 -180)', 4326), g) FROM world", "copy", "veto"},
		{"SELECT side, id FROM world WHERE ST_Distance(g, " + bogota + ") < 2500000.5", "copy", "veto"},
		{"SELECT side, id, ST_Distance(g, " + bogota + ") AS d FROM world ORDER BY d, id LIMIT 50", "copy", "veto"},
		{"SELECT a.side, a.id, b.id FROM world a JOIN world b ON ST_Distance(a.g, b.h) < 300000 WHERE a.id + 0 < 200 AND b.id + 0 < 400", "copy", "value"},
		{"SELECT side, id, ST_Distance(g, ST_GeomFromText('POINT(-74.08 4.6)')) FROM plane", "copy", "copy"},
		{"SELECT side, id, ST_Distance(ST_GeomFromText('POINT(1 2)'), ST_GeomFromText('POINT(4 6)')) FROM world", "copy", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(g, h) FROM world WHERE id + 0 < 100", "copy", "copy"},

		// What the copy finds in the rows. The source's error, or its answer.
		{of("torn"), "value", "value"},
		{of("tornback"), "value", "value"},
		{of("etrs"), "value", "value"},
		{of("wide"), "value", "value"},
		{of("west"), "value", "value"},
		{of("high"), "value", "value"},
		{of("nan"), "value", "value"},
		{of("nanlat"), "value", "value"},
		{of("inf"), "value", "value"},
		{of("line"), "value", "value"},
		{of("multi"), "value", "value"},
		{of("nullline"), "value", "value"},
		{"SELECT side, id FROM world WHERE ST_Distance(g, ST_GeomFromText('POINT(1 2)')) < 5", "value", "value"},
		{"SELECT side, id FROM plane WHERE ST_Distance(g, " + bogota + ") < 5", "value", "veto"},
		{"SELECT side, id, ST_Distance(g, h), ST_X(g) FROM world", "value", "value"},

		// What the text says.
		{"SELECT side, id, ST_Distance(g, h, 'kilometre') FROM world", "veto", "veto"},
		{"SELECT side, id, ST_Distance(g, ST_GeomFromText('POINT(-74.08 181)', 4326)) FROM world", "veto", "veto"},
		{"SELECT side, id, ST_Distance(g, ST_GeomFromText('POINT(95 1)', 4326)) FROM world", "veto", "veto"},
		{"SELECT side, id, ST_Distance(g, ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)) FROM world", "veto", "veto"},
		{"SELECT side, id FROM world WHERE id + 0 < 0 AND ST_Distance(ST_GeomFromText('POINT(1 2)'), " + bogota + ") < 5", "veto", "veto"},
		{"SELECT side, id, ST_Distance(" + bogota + ", ST_GeomFromText('POINT(1 2)', 4326)) FROM world", "veto", "veto"},
		{"SELECT side, id, ST_Length(h) FROM line WHERE ST_Distance(g, h) >= 0", "veto", "veto"},
	} {
		by := c.same
		if other {
			by = c.other
		}
		if otherMath && strings.Contains(c.stmt, "Sphere") {
			by = "veto" // 8.0.30 gives that one other digits too
		}
		bench.check(spatialCase{c.stmt, by})
	}

	// The reason is in the log, once for the connection, and only when it is so.
	want := map[bool]int{true: 1}[other]
	if n := strings.Count(logs.String(), "the source computes ST_Distance in SRID 4326 otherwise than the copy"); n != want {
		t.Errorf("%d warnings that the source computes it otherwise, want %d", n, want)
	}
	for _, never := range []string{"the source did not answer the distances", "does not give MySQL's distances for ST_Distance"} {
		if strings.Contains(logs.String(), never) {
			t.Errorf("the log says %q", never)
		}
	}

	// Prepared, the source answers.
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", bench.server, bench.addr, srcName), "+00:00"))
	if sides, _, err := spatialAnswer(routed, "SELECT side, ST_Distance(g, h) FROM world WHERE id <> ?", 3); err != nil || sides["copy"] || !sides["live"] {
		t.Errorf("prepared: answered by %v, %v; want the source", sides, err)
	}
	// A number, of the kind and the name MySQL gives it.
	const named = "SELECT side, ST_Distance(g, h) FROM world"
	if fromSource, fromPort := spatialColumns(t, bench.source, named), spatialColumns(t, bench.port, named); len(fromPort) != 2 || fromSource[1] != fromPort[1] || !strings.HasSuffix(fromPort[1], " double") {
		t.Errorf("columns: source %v, port %v", fromSource, fromPort)
	}
}
