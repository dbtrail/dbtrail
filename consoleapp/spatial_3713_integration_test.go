//go:build integration

package consoleapp

import (
	"database/sql"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3713: ST_Distance_Sphere of two points, in SRID 4326 and in SRID 0, is
// answered by the copy with the source's rows as they are on the wire; and by
// the source over anything else, its errors included. Against a real MySQL and
// a real copy, with no DuckDB extension.
//
// It needs a source whose math library rounds as MySQL 8.0.46's image, which
// the images the CI runs do. BINTRAIL_TEST_OTHER_MATH=1 says it is run over one
// that does not (mysql:8.0.30, glibc 2.28): then the source answers all of it.
func TestIntegrationDistanceSphereOnCopyAnswersAsMySQL(t *testing.T) {
	otherMath := os.Getenv("BINTRAIL_TEST_OTHER_MATH") == "1"
	srcDB, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	var version, machine string
	if err := srcDB.QueryRow("SELECT VERSION(), @@version_compile_machine").Scan(&version, &machine); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s on %s", version, machine)

	r := rand.New(rand.NewSource(3713))
	pt := func(srid uint32, long, lat float64) string {
		b := append(binary.LittleEndian.AppendUint32(nil, srid), 1, 1, 0, 0, 0)
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(long))
		return fmt.Sprintf("0x%X", binary.LittleEndian.AppendUint64(b, math.Float64bits(lat)))
	}
	tables := map[string][]string{}
	add := func(table string, values ...string) {
		tables[table] = append(tables[table], fmt.Sprintf("(%d, 'live', %s)", len(tables[table])+1, strings.Join(values, ", ")))
	}
	turn := func(long float64) float64 {
		if long > 180 {
			return long - 360
		}
		return long
	}
	for i := range 4000 {
		x, y, u, v := 180-r.Float64()*360, 90-r.Float64()*180, 180-r.Float64()*360, 90-r.Float64()*180
		switch i % 8 {
		case 1: // the same point
			u, v = x, y
		case 2: // the other end of the world, or next to it
			u, v = turn(x+180), -y
			if i%16 == 2 {
				v *= 1 - 1e-9*r.Float64()
			}
		case 3:
			y = []float64{90, -90}[r.Intn(2)]
		case 4: // on both sides of the 180th meridian
			x, u, v = 180-r.Float64()/10, r.Float64()/10-179.9999, y
		case 5: // a distance the wire writes with an exponent, or almost
			u, v = x, y*(1-math.Pow(10, -9-7*r.Float64()))
		case 6: // a city, in millionths of a degree
			x, y = math.Round(x*1e6)/1e6, math.Round(y*0.9e6)/1e6
			u, v = math.Round((x*0.999+0.01)*1e6)/1e6, math.Round((y+0.05*r.Float64())*1e6)/1e6
		case 7:
			x, y, u, v = math.Round(x), math.Round(y), math.Round(u), math.Round(v)
			if x == -180 {
				x = 180
			}
			if u == -180 {
				u = 180
			}
		}
		add("world", pt(4326, x, y), pt(4326, u, v))
		add("degrees", pt(0, x, y), pt(0, u, v))
	}
	for _, table := range []struct {
		name string
		srid uint32
	}{{"world", 4326}, {"degrees", 0}} {
		add(table.name, pt(table.srid, 1, 2), "NULL")
		add(table.name, "NULL", pt(table.srid, 1, 2))
		add(table.name, "NULL", "NULL")
		add(table.name, pt(table.srid, 0, 0), pt(table.srid, 1e-25, 0))
		add(table.name, pt(table.srid, 0, 0), pt(table.srid, 1e-170, 0))
	}
	// A longitude of -180, which MySQL takes in SRID 4326 alone.
	for _, long := range []float64{-180, 180, 0, 179.5} {
		add("west", pt(4326, -180, 45), pt(4326, long, 45))
	}
	add("west0", pt(0, -180, 45), pt(0, 1, 45))
	add("high0", pt(0, 1, 45), pt(0, 1, 90.5))
	add("east0", pt(0, 1, 45), pt(0, 180.5, 4))
	// A column with no SRID: each row in its own, both sides alike, and one
	// row whose sides are not.
	add("alike", pt(0, 1, 2), pt(0, 3, 4))
	add("alike", pt(4326, 1, 2), pt(4326, 3, 4))
	add("alike", "NULL", pt(4326, 3, 4))
	for i, row := range tables["alike"] {
		tables["torn"] = append(tables["torn"], row)
		if i == 1 {
			add("torn4", pt(4326, 1, 2), pt(0, 3, 4))
		}
	}
	add("torn", pt(4326, 1, 2), pt(0, 3, 4))
	add("etrs", pt(4258, 1, 2), pt(4258, 3, 4))
	add("line", pt(4326, 1, 2), "ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)")
	add("line0", pt(0, 1, 2), "ST_GeomFromText('LINESTRING(1 1,2 2)')")
	columnC := []string{pt(4326, 20, 10), pt(4326, 21, 11)}
	add("lettered", columnC...)
	add("lettered", columnC[1], columnC[0])
	add("multi", pt(4326, 1, 2), "ST_GeomFromText('MULTIPOINT((1 1),(2 2))', 4326)")
	add("hollow", pt(0, 1, 2), "ST_GeomFromText('GEOMETRYCOLLECTION EMPTY')")
	// The NULL is read first: no error, whatever the other is.
	add("nulls", "NULL", "ST_GeomFromText('LINESTRING(1 1,2 2)')")
	add("nulls", pt(0, 181, 91), "NULL")
	// The plan of a table of one row is a cheap one, and MySQL's.
	for table, rows := range tables {
		if len(rows) == 1 {
			add(table, pt(0, 1, 2), pt(0, 3, 4))
		}
	}
	columns := map[string]string{"world": "g POINT NULL SRID 4326, h POINT NULL SRID 4326", "degrees": "g POINT NULL SRID 0, h POINT NULL", "lettered": "c POINT NULL SRID 4326, a POINT NULL SRID 4326"}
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
	of := func(table string) string { return "SELECT side, id, ST_Distance_Sphere(g, h) FROM " + table }
	for _, c := range []spatialCase{
		{of("world"), "copy"},
		{of("degrees"), "copy"},
		{"SELECT side, id, st_distance_SPHERE ( `h` , g ) AS `g` FROM `world` WHERE id + 0 > 1", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(g, " + bogota + ") AS d FROM world", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(ST_GeomFromText('POINT(-90 -180)', 4326), g) FROM world", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(g, ST_GeomFromText('POINT(-74.08 4.6)')) FROM degrees", "copy"},
		{"SELECT side, id FROM world WHERE ST_Distance_Sphere(g, " + bogota + ") < 2500000.5", "copy"},
		{"SELECT side, id FROM world WHERE id + 0 > 5 AND ST_Distance_Sphere(g, h) = 0", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(g, " + bogota + ") AS d FROM world ORDER BY d, id LIMIT 50", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(g, h) FROM world ORDER BY 3 DESC, 2 LIMIT 50", "copy"},
		{"SELECT side, id FROM degrees ORDER BY ST_Distance_Sphere(g, h) DESC, id", "copy"},
		{"SELECT a.side, a.id, b.id FROM world a JOIN world b ON ST_Distance_Sphere(a.g, b.h) < 300000 WHERE a.id + 0 < 200 AND b.id + 0 < 400", "copy"},
		{"SELECT MIN(side), COUNT(*) FROM (SELECT side, id FROM world WHERE ST_Distance_Sphere(g, h) > 100) d", "copy"},
		{"SELECT side, id, ST_Distance_Sphere(g, h), ST_Distance(g, h), ST_X(g) FROM degrees", "copy"},
		{of("west"), "copy"},
		{of("alike"), "copy"},
		{of("nulls"), "copy"},
		{"SELECT side, id, ST_Distance_Sphere(c, a) FROM lettered", "copy"},

		// What the copy finds in the rows. The source's error, or its answer.
		{of("west0"), "value"},
		{of("high0"), "value"},
		{of("east0"), "value"},
		{of("torn"), "value"},
		{of("torn4"), "value"},
		{of("etrs"), "value"},
		{of("line"), "value"},
		{of("line0"), "value"},
		{of("multi"), "value"},
		{of("hollow"), "value"},
		{"SELECT side, id FROM world WHERE ST_Distance_Sphere(g, ST_GeomFromText('POINT(1 2)')) < 5", "value"},
		{"SELECT side, id FROM degrees WHERE ST_Distance_Sphere(g, " + bogota + ") < 5", "value"},
		{"SELECT side, id, ST_Distance_Sphere(g, h), ST_X(g) FROM world", "value"},

		// What the text says.
		{"SELECT side, id, ST_Distance_Sphere(g, h, 6371000) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(g, h, 0) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(g, h, NULL) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(g, ST_GeomFromText('POINT(-74.08 181)', 4326)) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(g, ST_GeomFromText('POINT(95 1)', 4326)) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(g, ST_GeomFromText('LINESTRING(1 1,2 2)', 4326)) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(ST_GeomFromText('POINT(1 2)'), ST_GeomFromText('POINT(3 4)')) FROM world", "veto"},
		{"SELECT side, id FROM world WHERE id + 0 < 0 AND ST_Distance_Sphere(ST_GeomFromText('POINT(1 2)'), " + bogota + ") < 5", "veto"},
		{"SELECT side, id, ROUND(ST_Distance_Sphere(g, h)) FROM world", "veto"},
		{"SELECT side, id, ST_Distance_Sphere(g, h) FROM world ORDER BY +3, id", "veto"},
		{"SELECT side, id FROM world WHERE ST_Distance_Sphere(g, h) = 0 OR id = 1", "veto"},
		{"SELECT side, id, ST_Distance(g, h) FROM world WHERE ST_Distance_Sphere(g, h) = 0 AND ST_Length(g) IS NULL", "veto"},
		{"SELECT side, id FROM world", "copy"},
	} {
		if otherMath && c.by != "veto" && strings.Contains(c.stmt, "istance") {
			c.by = "veto"
		}
		bench.check(c)
	}

	// A row MySQL fails on, left out by the other condition: as with ST_X,
	// MySQL fails when it reads the distance first, and the copy answers. In
	// the other order both answer.
	for _, c := range []struct {
		table, keep string
		rows        int
	}{{"torn", "id + 0 <= 2", 2}, {"west0", "id + 0 > 1", 1}, {"east0", "id + 0 > 1", 1}} {
		if otherMath {
			break
		}
		for _, first := range []bool{true, false} {
			where := "ST_Distance_Sphere(g, h) > 0 AND " + c.keep
			if !first {
				where = c.keep + " AND ST_Distance_Sphere(g, h) > 0"
			}
			stmt := "SELECT side, id FROM " + c.table + " WHERE " + where
			_, fromSource, sourceErr := spatialPackets(bench.source, stmt)
			side, fromPort, err := spatialPackets(bench.port, stmt)
			t.Logf("%s: source %q %v, port %s %q %v", stmt, fromSource, sourceErr, side, fromPort, err)
			if (sourceErr != nil) != first || err != nil || side != "copy" || len(fromPort) != c.rows || !first && !slices.Equal(fromSource, fromPort) {
				t.Errorf("%s: source %q %v, port %s %q %v", stmt, fromSource, sourceErr, side, fromPort, err)
			}
		}
	}

	// Prepared, the source answers.
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", bench.server, bench.addr, srcName), "+00:00"))
	if sides, _, err := spatialAnswer(routed, "SELECT side, ST_Distance_Sphere(g, h) FROM world WHERE id <> ?", 3); err != nil || sides["copy"] || !sides["live"] {
		t.Errorf("prepared: answered by %v, %v; want the source", sides, err)
	}

	// A number, of the kind and the name MySQL gives it.
	for _, c := range []string{"SELECT side, ST_Distance_Sphere(g, h) FROM world", "SELECT side, ST_Distance_Sphere(g, h) AS d FROM degrees"} {
		if fromSource, fromPort := spatialColumns(t, bench.source, c), spatialColumns(t, bench.port, c); len(fromPort) != 2 || fromSource[1] != fromPort[1] || !strings.HasSuffix(fromPort[1], " double") {
			t.Errorf("columns: source %v, port %v", fromSource, fromPort)
		}
	}
	pointsAreMySQLs(t, src, r)
}

// pointsAreMySQLs: the bytes the port writes for a point given as text with
// SRID 4326 are the ones MySQL stores, and it writes none MySQL refuses.
func pointsAreMySQLs(t *testing.T, src *sql.DB, r *rand.Rand) {
	t.Helper()
	written := regexp.MustCompile(`from_hex\('([0-9A-F]+)'\)`)
	num := func(most float64) string {
		return strconv.FormatFloat((r.Float64()*2-1)*most, []byte("fge")[r.Intn(3)], 1+r.Intn(14), 64)
	}
	different, refused := 0, 0
	const n = 3000
	for range n {
		text := "POINT(" + num(90.5) + " " + num(181) + ")"
		var want string
		err := src.QueryRow("SELECT HEX(ST_GeomFromText('" + text + "', 4326))").Scan(&want)
		out, why := readrouter.ForCopyOpts("SELECT id FROM t WHERE ST_Distance_Sphere(ST_GeomFromText('"+text+"', 4326), g) < 5", readrouter.CopyOptions{MySQLSpatial: true})
		m := written.FindStringSubmatch(out)
		if err != nil {
			refused++
		}
		if (err == nil) != (why == "" && m != nil) || err == nil && m[1] != want {
			if different++; different <= 5 {
				t.Errorf("%s: the port writes %q (%s), MySQL stores %s %v", text, out, why, want, err)
			}
		}
	}
	t.Logf("%d of %d points written as text differ; MySQL refuses %d", different, n, refused)
	if refused == 0 || refused == n {
		t.Error("the points are all in range or all out of it")
	}
}
