//go:build integration

package consoleapp

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	gomysqlclient "github.com/go-mysql-org/go-mysql/client"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3778: a client on utf8mb4_general_ci (PyMySQL's and go-sql-driver's
// default) has its spatial statements answered by the copy, with the source's
// rows as they are on the wire: the calls take geometries and return a number,
// or a text that is only sent. One that sorts the text of ST_AsText is still
// the source's. Against a real MySQL, a real copy and DuckDB's real spatial
// extension.
func TestIntegrationSpatialOnCopyUnderGeneralCI(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	extension := downloadSpatial(t)

	r := rand.New(rand.NewSource(3778))
	g := func(wkt string) string { return "ST_GeomFromText('" + wkt + "')" }
	tables := map[string][]string{}
	add := func(table string, values ...string) {
		tables[table] = append(tables[table], fmt.Sprintf("(%d, 'live', %s)", len(tables[table])+1, strings.Join(values, ", ")))
	}
	// Points with three decimals, far from the sides below, whose corners
	// have none in common with them.
	for range 2000 {
		add("near", g(fmt.Sprintf("POINT(%.3f %.3f)", r.Float64()*100, r.Float64()*100)))
	}
	for _, wkt := range []string{
		"POLYGON((10.0625 10.0625,70.0625 20.0625,60.0625 81.0625,10.0625 10.0625))",
		"POLYGON((0.0625 0.0625,40.0625 0.0625,40.0625 40.0625,0.0625 40.0625,0.0625 0.0625))",
		"POLYGON((50.0625 50.0625,99.0625 50.0625,99.0625 99.0625,50.0625 99.0625,50.0625 50.0625))",
	} {
		add("zones", g(wkt))
	}
	for _, wkt := range []string{"POINT(1 2)", "LINESTRING(0 0,1.5 1)", "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,1 1))"} {
		add("shapes", g(wkt))
	}
	columns := map[string]string{"near": "p POINT NULL", "zones": "z GEOMETRY NULL"}

	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, loadSpatialTables(t, src, tables, columns))
	bench := startSpatialBench(t, sourceDSN, srcName, baseDir, func() duckdbext.Result { return extension })

	// Both sides again, asking for utf8mb4_general_ci in the handshake.
	general := func(addr, user, password string) *gomysqlclient.Conn {
		t.Helper()
		c, err := gomysqlclient.Connect(addr, user, password, srcName, func(c *gomysqlclient.Conn) error {
			return c.SetCollation("utf8mb4_general_ci")
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		if _, err := c.Execute("SET time_zone = '+00:00'"); err != nil {
			t.Fatal(err)
		}
		return c
	}
	cfg, err := drivermysql.ParseDSN(sourceDSN)
	if err != nil {
		t.Fatal(err)
	}
	modern := bench.port
	bench.source, bench.port = general(cfg.Addr, cfg.User, cfg.Passwd), general(bench.addr, bench.server, "tok")
	for name, c := range map[string]*gomysqlclient.Conn{"the source": bench.source, "the port": bench.port} {
		res, err := c.Execute("SELECT @@collation_connection")
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := res.GetString(0, 0); got != "utf8mb4_general_ci" {
			// MariaDB 11.4 and later turn the handshake into another one.
			t.Skipf("%s: the session's collation is %s, not utf8mb4_general_ci", name, got)
		}
	}

	// A statement the collation does keep on the source, where a session on
	// the copy's collation has the copy's answer: the cases below are not
	// answered by the copy for want of asking.
	const made = "SELECT side, id, CONCAT(id) AS c FROM shapes ORDER BY c"
	if side, _, err := spatialPackets(modern, made); err != nil || side != "copy" {
		t.Logf("%s under utf8mb4_0900_ai_ci: answered by %q, %v: it does not tell the two sessions apart", made, side, err)
	} else if side, _, err := spatialPackets(bench.port, made); err != nil || side != "live" {
		t.Errorf("%s under utf8mb4_general_ci: answered by %q, %v; want the source", made, side, err)
	}

	const zone = "ST_GeomFromText('POLYGON((10.0625 10.0625,70.0625 20.0625,60.0625 81.0625,10.0625 10.0625))')"
	for _, c := range []spatialCase{
		// The issue's join and its filter.
		{"SELECT MIN(z.side), z.id, COUNT(*) FROM zones z JOIN near n ON ST_Contains(z.z, n.p) GROUP BY z.id", "copy"},
		{"SELECT side, id FROM near WHERE ST_Contains(" + zone + ", p)", "copy"},
		{"SELECT z.side, z.id, n.id FROM zones z JOIN near n ON ST_Within(n.p, z.z) WHERE n.id > 1000", "copy"},
		{"SELECT z.side, z.id, n.id FROM near n, zones z WHERE ST_Intersects(z.z, n.p) AND z.id <> 3", "copy"},
		{"SELECT side, id FROM near WHERE ST_X(p) > 50.25 AND ST_Y(p) <= 30", "copy"},
		{"SELECT side, id, ST_X(p) AS x, ST_Y(p) FROM near ORDER BY x, id", "copy"},
		{"SELECT side, id FROM near WHERE ST_Distance(p, ST_GeomFromText('POINT(50 50)')) < 10.5", "copy"},
		{"SELECT side, id FROM near ORDER BY ST_Distance(near.p, ST_GeomFromText('POINT(50 50)')), id", "copy"},
		{"SELECT side, id, ST_Contains(" + zone + ", p) AS c FROM near", "copy"},
		// The text of ST_AsText, sent and nothing else.
		{"SELECT side, id, ST_AsText(g) FROM shapes", "copy"},
		{"SELECT side, id, ST_AsText(p) AS t, ST_X(p) FROM near WHERE ST_Contains(" + zone + ", p)", "copy"},
		// Sorted, it follows a collation.
		{"SELECT side, ST_AsText(g) AS t FROM shapes ORDER BY t", "veto"},
	} {
		bench.check(c)
	}
}
