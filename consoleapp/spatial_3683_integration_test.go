//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3683 against a real MySQL and a real copy. The copy holds a spatial
// column as the source stores it (on MySQL a 4-byte SRID, then WKB) in a
// plain BLOB, and its engine has functions of its own under some of the
// source's spatial names. A routed statement that calls a spatial function,
// or casts to a spatial type, must be answered by the source, with the
// source's own bytes and text, even when its plan would send it to the copy.
// The table holds rows in two SRIDs, so that goes for the functions the copy
// answers over SRID 0 (#3711) too.
// Every name the veto lists must be a function of the source.
func TestIntegrationSpatialStaysOnMySQL(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	spatialStaysOnSource(t, srcDB, srcName, testutil.IntegrationDSN(srcName), false)
}

// The same against a MariaDB source, which still has the spatial names
// without the ST_ prefix that MySQL 8.0 removed. A test of its own, with
// MariaDB in its name: the MariaDB job picks its tests by name.
func TestIntegrationSpatialStaysOnSourceMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	spatialStaysOnSource(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true", true)
}

// greetedAs is dsn through a relay that changes the version in the server's
// greeting and nothing else.
func greetedAs(t *testing.T, dsn, version string) string {
	t.Helper()
	cfg, err := drivermysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	server := cfg.Addr
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer client.Close()
				up, err := net.Dial("tcp", server)
				if err != nil {
					return
				}
				defer up.Close()
				// A packet is 3 bytes of length, its number and its content:
				// here the protocol, the version and a zero byte.
				head := make([]byte, 4)
				if _, err := io.ReadFull(up, head); err != nil {
					return
				}
				body := make([]byte, int(head[0])|int(head[1])<<8|int(head[2])<<16)
				if _, err := io.ReadFull(up, body); err != nil {
					return
				}
				end := bytes.IndexByte(body, 0)
				if end < 1 {
					return
				}
				body = append(append(body[:1:1], version...), body[end:]...)
				head[0], head[1], head[2] = byte(len(body)), byte(len(body)>>8), byte(len(body)>>16)
				if _, err := client.Write(append(head, body...)); err != nil {
					return
				}
				go func() { _, _ = io.Copy(up, client); up.Close() }()
				_, _ = io.Copy(client, up)
			}()
		}
	}()
	cfg.Addr = ln.Addr().String()
	return cfg.FormatDSN()
}

func spatialStaysOnSource(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string, mariadb bool) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	if mariadb {
		spatialNamesMatchMariaDB(t, srcDB)
	} else {
		spatialNamesMatchMySQL(t, srcDB)
	}

	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	// No SRID attribute on the column, so rows of SRID 0 and 4326 sit in it
	// together. The 4326 points are written latitude first, as MySQL's
	// ST_GeomFromText reads them for that SRID.
	for _, q := range []string{
		"CREATE TABLE places (id INT NOT NULL PRIMARY KEY, side VARCHAR(8) NOT NULL, g GEOMETRY NULL)",
		`INSERT INTO places VALUES
		 (1, 'live', ST_GeomFromText('POINT(1 2)')),
		 (2, 'live', ST_GeomFromText('POINT(-3.5 7.25)')),
		 (3, 'live', ST_GeomFromText('POINT(4.6 -74.08)', 4326)),
		 (4, 'live', ST_GeomFromText('POINT(10 20)', 4326)),
		 (5, 'live', NULL)`,
		// Every row in SRID 0, where the copy could answer: only what the
		// source is keeps it from it.
		"CREATE TABLE plain (id INT NOT NULL PRIMARY KEY, side VARCHAR(8) NOT NULL, g GEOMETRY NULL)",
		"INSERT INTO plain SELECT * FROM places WHERE id NOT IN (3, 4)",
		"ANALYZE TABLE places, plain",
	} {
		if _, err := src.Exec(q); err != nil {
			t.Fatalf("%.60s: %v", q, err)
		}
	}
	// The copy: the same rows saying "copy", each geometry as the bytes the
	// source stores (HEX(g)), as a --hex-blob dump carries them.
	var tables []orderTable
	for _, table := range []string{"places", "plain"} {
		var copyRows [][]string
		hexRows, err := src.Query("SELECT id, HEX(g) FROM " + table + " ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		for hexRows.Next() {
			var id int
			var h sql.NullString
			if err := hexRows.Scan(&id, &h); err != nil {
				t.Fatal(err)
			}
			g := `\N`
			if h.Valid {
				g = "0x" + h.String
			}
			copyRows = append(copyRows, []string{strconv.Itoa(id), "copy", g})
		}
		if err := hexRows.Close(); err != nil {
			t.Fatal(err)
		}
		var name, ddl string
		if err := src.QueryRow("SHOW CREATE TABLE "+table).Scan(&name, &ddl); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, orderTable{name: table, ddl: ddl + ";\n", rows: copyRows, footer: true})
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, tables)

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg,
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
		// The scan rule alone, at 2 rows: a full scan over the 5-row table
		// goes to the copy unless something keeps it on the source.
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: 24 * time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	addr := ln.Addr().String()
	if mariadb {
		// Greeted as MySQL 8, as a proxy does whatever is behind it: the
		// spatial statement is the source's still, and the rest the copy's.
		proxied, err := reg.Add(console.ServerEntry{Name: "proxied", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: greetedAs(t, routeAccountDSN(t, sourceDSN), "8.0.30"), BaselineDir: baseDir})
		if err != nil {
			t.Fatal(err)
		}
		conn := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", proxied.ID, addr, srcName), "+00:00"))
		for stmt, want := range map[string]string{
			"SELECT side, id FROM plain":                        "copy",
			"SELECT side, id, ST_AsText(g), ST_X(g) FROM plain": "live",
		} {
			before := srv.RouterNumbers().Servers[proxied.ID].Reasons
			sides, rows, err := spatialAnswer(conn, stmt)
			after := srv.RouterNumbers().Servers[proxied.ID].Reasons
			t.Logf("%s behind a proxy: %v, %d rows, %v, reasons %v", stmt, sides, len(rows), err, after)
			if err != nil || len(sides) != 1 || !sides[want] || (after["veto"]-before["veto"] == 1) != (want == "live") {
				t.Errorf("%s behind a proxy that greets as MySQL 8: %v %v, reasons %v, before %v; want %s", stmt, sides, err, after, before, want)
			}
		}
	}
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))
	only := openRaw(t, withZone(fmt.Sprintf("%s@copy:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))
	reasons := func() map[string]uint64 { return srv.RouterNumbers().Servers[ent.ID].Reasons }

	// The setup routes: the same full scan with no spatial function is the
	// copy's, as text and prepared. Without this, "answered by the source"
	// below would hold for any reason at all.
	if sides, _, err := spatialAnswer(routed, "SELECT side, id FROM places"); err != nil || !sides["copy"] || sides["live"] {
		t.Fatalf("plain full scan through the port: sides %v, err %v; want the copy's", sides, err)
	}
	if sides, _, err := spatialAnswer(routed, "SELECT side, id FROM places WHERE side <> ?", "x"); err != nil || !sides["copy"] || sides["live"] {
		t.Fatalf("plain prepared full scan through the port: sides %v, err %v; want the copy's", sides, err)
	}

	const (
		bySpatial = "spatial function or cast to a spatial type"
		byQuoted  = "backtick-quoted name right before a parenthesis"
	)
	for _, c := range []struct {
		stmt string
		args []any
		// by starts the reason the router's veto list names for the
		// statement; "" for one the copy may answer.
		by string
		// anySide: no veto, and either side may answer (the copy fails on
		// it and hands it to the source); the rows must be the source's.
		anySide bool
		// refusedOnMariaDB: on a MariaDB source the copy is tried and fails
		// (copy_refused), which is what keeps it right: a copy that gains a
		// function of that name shows here.
		refusedOnMariaDB bool
		// copyOnMySQL: a MySQL source's copy answers it as MySQL does
		// (#3711, spatial_3711_integration_test.go), a MariaDB's does not.
		copyOnMySQL bool
		// byValue: on a MySQL source the copy is tried and refuses the rows
		// in a SRID other than 0; on a MariaDB it is a veto as the others.
		byValue bool
	}{
		{stmt: "SELECT side, id, ST_AsText(g) FROM places", by: bySpatial, byValue: true},
		{stmt: "SELECT side, id, ST_AsWKB(g) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, ST_SRID(g) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, ST_GeomFromWKB(ST_AsWKB(g)) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, st_astext(g) FROM places", by: bySpatial, byValue: true},
		// Quoted, the name is still the source's function (MySQL 8.0.46 and
		// 8.4.13 answer it): held by the veto on any quoted name before a
		// parenthesis, which the router reads before the spatial one.
		{stmt: "SELECT side, id, `ST_AsText` (g) FROM places", by: byQuoted},
		{stmt: "SELECT side, id, ST_AsText(g) FROM places WHERE side <> ?", args: []any{"x"}, by: bySpatial},
		{stmt: "SELECT side, id, ST_SRID(g) FROM places WHERE side <> ?", args: []any{"x"}, by: bySpatial},
		{stmt: "SELECT side, id, s FROM (SELECT side, id, ST_SRID(g) AS s FROM places) d", by: bySpatial},
		// The copy's st_geomfromwkb takes a BLOB, which is what the copy
		// holds: the source's stored bytes, a SRID before the WKB on MySQL.
		{stmt: "SELECT side, id, ST_GeomFromWKB(g) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, ST_AsText(ST_GeomFromWKB(g)) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, ST_AsWKB(ST_GeomFromWKB(g)) FROM places", by: bySpatial},
		// Only rows of SRID 0 read (id + 0 keeps the plan a full scan).
		{stmt: "SELECT side, id, ST_AsText(ST_GeomFromWKB(g)) FROM places WHERE id + 0 IN (1, 2)", by: bySpatial},
		{stmt: "SELECT side, id, ST_AsText(ST_GeomFromText('POINT(1 2)')) FROM places", by: bySpatial, copyOnMySQL: true},
		{stmt: "SELECT side, id, ST_AsText(g), ST_X(g) FROM plain", by: bySpatial, copyOnMySQL: true},
		{stmt: "SELECT side, id FROM plain WHERE ST_Y(g) > 0", by: bySpatial, copyOnMySQL: true},
		{stmt: "SELECT side, id, ST_Distance(g, ST_GeomFromText('POINT(4 6)')) FROM plain", by: bySpatial, copyOnMySQL: true},
		{stmt: "SELECT side, id, ST_Distance_Sphere(g, ST_GeomFromText('POINT(4 6)')) FROM plain", by: bySpatial, copyOnMySQL: true},
		{stmt: "SELECT side, id, ST_AsText(Point(id, id)) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, MBRContains(g, g) FROM places", by: bySpatial},
		// Casts to a spatial type: MySQL takes them since 8.0.24, MariaDB
		// refuses them; either way the source answers.
		{stmt: "SELECT side, id, CAST(g AS POINT) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, CAST(g AS GEOMETRYCOLLECTION) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, CONVERT(g, POINT) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, CONVERT(g, POINT) FROM places WHERE side <> ?", args: []any{"x"}, by: bySpatial},
		// MariaDB's names without a prefix (MySQL refuses them: 1305).
		{stmt: "SELECT side, id, AsText(g) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, Contains(g, g), Within(g, g) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, GLength(g), SRID(g) FROM places", by: bySpatial},
		{stmt: "SELECT side, id, MBREqual(g, g) FROM places", by: bySpatial},
		// Left off the list on purpose (spatialnames.go): X and Y, which the
		// copy's engine does not have, and LENGTH, the string function.
		{stmt: "SELECT side, id, X(g), Y(g) FROM places", anySide: true, refusedOnMariaDB: true},
		{stmt: "SELECT side, id, LENGTH(g) FROM places", anySide: true},
		// No spatial function: the copy answers, with the source's bytes.
		{stmt: "SELECT side, id, g FROM places"},
	} {
		if got := readrouter.Veto(c.stmt); !strings.HasPrefix(got, c.by) || (c.by == "") != (got == "") {
			t.Errorf("readrouter.Veto(%q) = %q, want it to start with %q", c.stmt, got, c.by)
		}
		_, want, wantErr := spatialAnswer(src, c.stmt, c.args...)
		before := reasons()
		sides, got, err := spatialAnswer(routed, c.stmt, c.args...)
		after := reasons()
		t.Logf("%s\n  source:      %v %v\n  routed port: %v %v %v (veto +%d, copy_refused +%d)", c.stmt, want, wantErr, sides, got, err,
			after["veto"]-before["veto"], after["copy_refused"]-before["copy_refused"])
		if c.copyOnMySQL && !mariadb {
			if err != nil || !sides["copy"] || sides["live"] || strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("%s through the port: %v %v %v, want the copy's answer, %v", c.stmt, sides, got, err, want)
			}
			continue
		}
		if len(c.args) > 0 && wantErr != nil && !mariadb {
			// Every prepared statement here runs on MySQL; MariaDB refuses
			// some of them as it prepares them (a cast to a spatial type).
			t.Errorf("%s (prepared) on the source: %v; the test needs MySQL to run it", c.stmt, wantErr)
		}
		if c.refusedOnMariaDB && mariadb && after["copy_refused"]-before["copy_refused"] != 1 {
			t.Errorf("%s through the port: reasons %v, before %v; want the copy tried and refused once (the copy's engine has no such function)", c.stmt, after, before)
		}
		if c.by != "" && !(len(c.args) > 0 && wantErr != nil) {
			// A prepared statement the source refuses to prepare never
			// reaches the router: no veto is counted for it.
			//
			// Held by a veto, before the copy is tried. Which veto is the
			// readrouter.Veto check above: the port reads the statement with
			// the same list. The copy that fails on a call and hands it to
			// the source would answer the same today, and stop doing so the
			// day it has a function of that name that runs.
			reason := "veto"
			if c.byValue && !mariadb {
				reason = "copy_spatial_value"
			}
			if after[reason]-before[reason] != 1 || after["copy_refused"] != before["copy_refused"] {
				t.Errorf("%s through the port: reasons %v, before %v; want one more %s and no copy refusal", c.stmt, after, before, reason)
			}
		}
		// A connection that asked for the copy is still the copy's: those
		// answer in the copy's own SQL, by design (#3436), and the source
		// never answers them.
		if len(c.args) == 0 {
			hinted := strings.Replace(c.stmt, "SELECT", "SELECT /*+ "+readrouter.CopyHintName+" */", 1)
			hb := reasons()
			hs, hg, herr := spatialAnswer(routed, hinted)
			ha := reasons()
			cs, cg, cerr := spatialAnswer(only, c.stmt)
			t.Logf("  copy hint:   %v %v %v\n  @copy:       %v %v %v", hs, hg, herr, cs, cg, cerr)
			if hs["live"] || ha["copy_hint"]-hb["copy_hint"] != 1 {
				t.Errorf("%s with the copy hint: sides %v, copy_hint +%d; want the copy's answer or its refusal", c.stmt, hs, ha["copy_hint"]-hb["copy_hint"])
			}
			if cs["live"] {
				t.Errorf("%s as %s@copy: answered by %v, want the copy", c.stmt, ent.ID, cs)
			}
			switch {
			case c.by == "" && !c.anySide:
				// The copy can answer it: both ask for the copy and get it,
				// with the source's rows.
				if cerr != nil || !cs["copy"] || strings.Join(cg, "\n") != strings.Join(want, "\n") {
					t.Errorf("%s as %s@copy: %v %v %v, want the copy's answer, %v", c.stmt, ent.ID, cs, cg, cerr, want)
				}
				if herr != nil || !hs["copy"] || strings.Join(hg, "\n") != strings.Join(want, "\n") {
					t.Errorf("%s with the copy hint: %v %v %v, want the copy's answer, %v", c.stmt, hs, hg, herr, want)
				}
			default:
				// The copy may refuse it, in its own words: an error of the
				// server's (a code), never a login or connection failure.
				for _, e := range []error{herr, cerr} {
					if e != nil && (mysqlCode(e) == 0 || mysqlCode(e) == 1045) {
						t.Errorf("%s asking for the copy: %v, want the copy's own answer or error", c.stmt, e)
					}
				}
				if cerr == nil && !cs["copy"] {
					t.Errorf("%s as %s@copy: %v, want the copy's answer", c.stmt, ent.ID, cs)
				}
			}
		}
		if wantErr != nil {
			// The source refuses it: the port gives the source's error.
			if code := mysqlCode(wantErr); code == 0 || mysqlCode(err) != code {
				t.Errorf("%s through the port: %v, want the source's %v", c.stmt, err, wantErr)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s through the port: %v, want the source's answer", c.stmt, err)
			continue
		}
		switch {
		case c.anySide:
		case c.by != "" && (sides["copy"] || !sides["live"]):
			t.Errorf("%s through the port: answered by %v, want the source alone", c.stmt, sides)
		case c.by == "" && (!sides["copy"] || sides["live"]):
			t.Errorf("%s through the port: answered by %v, want the copy", c.stmt, sides)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s through the port:\n got %v\nwant %v (the source's)", c.stmt, got, want)
		}
	}
}

// spatialNamesMatchMySQL checks the veto's lists against a MySQL source:
// each listed MySQL name is a function there, the list is every spatial
// function name of its help tables without the ST_ prefix, and none of
// MariaDB's extra names is a function there (so vetoing them costs MySQL
// nothing).
func spatialNamesMatchMySQL(t *testing.T, srcDB *sql.DB) {
	t.Helper()
	// Called with NULLs, in a count its grammar takes, each is not "does not
	// exist" (1305), nor a syntax error (1064), nor a call of a stored
	// function (1630). A name added to the list without its count here fails
	// the test.
	arity := map[string]int{
		"Point": 2, "LineString": 1, "Polygon": 1, "MultiPoint": 1, "MultiLineString": 1, "MultiPolygon": 1,
		"GeomCollection": 1, "GeometryCollection": 1,
		"MBRContains": 2, "MBRCoveredBy": 2, "MBRCovers": 2, "MBRDisjoint": 2, "MBREquals": 2,
		"MBRIntersects": 2, "MBROverlaps": 2, "MBRTouches": 2, "MBRWithin": 2,
	}
	for _, name := range readrouter.SpatialFunctionNames() {
		n, ok := arity[name]
		if !ok {
			t.Errorf("%s: no argument count in this test", name)
			continue
		}
		stmt := "SELECT " + name + "(" + strings.TrimSuffix(strings.Repeat("NULL, ", n), ", ") + ")"
		_, err := srcDB.Exec(stmt)
		switch code := mysqlCode(err); {
		case err != nil && code == 0:
			t.Fatalf("%s: %v", stmt, err)
		case code == 1305 || code == 1064 || code == 1630:
			t.Errorf("%s on the source: %v, want a function it has", stmt, err)
		}
	}
	if len(arity) != len(readrouter.SpatialFunctionNames()) {
		t.Errorf("the veto lists %v; this test counts the arguments of %d names", readrouter.SpatialFunctionNames(), len(arity))
	}
	// MariaDB's names are no function of MySQL 8: 1305 whatever the count,
	// or 1064 for the two its grammar reserves as words (CONTAINS, SRID).
	for _, name := range readrouter.MariaDBSpatialFunctionNames() {
		want := uint16(1305)
		if name == "Contains" || name == "SRID" {
			want = 1064
		}
		if _, err := srcDB.Exec("SELECT " + name + "(NULL)"); mysqlCode(err) != want {
			t.Errorf("SELECT %s(NULL) on MySQL: %v, want %d (a function it does not have)", name, err, want)
		}
	}
	// The list is the source's own: every function name in the spatial
	// categories of its help tables that does not start with ST_ (matched by
	// prefix) is on it. On MySQL 8.0.46 and 8.4.13 they are the categories
	// under Spatial Functions (Geometry Constructors, MBR Functions, ...);
	// the JSON functions and operators the help data files under MBR
	// Functions are left out.
	topics := helpTopics(t, srcDB, "Spatial Functions")
	listed := map[string]bool{}
	for _, name := range readrouter.SpatialFunctionNames() {
		listed[strings.ToUpper(name)] = true
	}
	var stTopics, helpNames int
	for _, topic := range topics {
		switch {
		case strings.HasPrefix(topic, "ST_"):
			stTopics++
		case strings.HasPrefix(topic, "JSON_") || strings.ContainsAny(topic, " ->()"):
		default:
			helpNames++
			if !listed[topic] {
				t.Errorf("%s is a spatial function of the source (its help tables) the veto does not list", topic)
			}
		}
	}
	t.Logf("help tables: %d ST_ topics, %d other spatial function names", stTopics, helpNames)
	if stTopics == 0 || helpNames != len(listed) {
		t.Errorf("help tables: %d ST_ topics and %d other spatial function names, want some and %d: the source's help tables are not loaded, or the list differs", stTopics, helpNames, len(listed))
	}
}

// spatialNamesMatchMariaDB checks the veto's lists against a MariaDB source:
// its "Geographic Features" help category holds every spatial function name
// of the server, and each one without the ST_ or MBR prefix is on one of the
// lists, but for the names left out on purpose; each listed MariaDB name is
// in that category.
func spatialNamesMatchMariaDB(t *testing.T, srcDB *sql.DB) {
	t.Helper()
	// Each MariaDB name is a function there: called with one NULL it is not
	// "does not exist" (1305), nor a syntax error (1064), nor a stored
	// function (1630); a wrong argument count (1582) still names a function.
	for _, name := range readrouter.MariaDBSpatialFunctionNames() {
		_, err := srcDB.Exec("SELECT " + name + "(NULL)")
		switch code := mysqlCode(err); {
		case err != nil && code == 0:
			t.Fatalf("SELECT %s(NULL): %v", name, err)
		case code == 1305 || code == 1064 || code == 1630:
			t.Errorf("SELECT %s(NULL) on MariaDB: %v, want a function it has", name, err)
		}
	}
	topics := helpTopics(t, srcDB, "Geographic Features")
	listed := map[string]bool{}
	for _, name := range append(readrouter.SpatialFunctionNames(), readrouter.MariaDBSpatialFunctionNames()...) {
		listed[strings.ToUpper(name)] = true
	}
	// Topics that are not functions, and the two names left out on purpose
	// (spatialnames.go: a table named x or y with its column list).
	notFunctions := map[string]bool{"GEOMETRY": true, "WKB": true, "WKT": true, "X": true, "Y": true}
	inHelp := map[string]bool{}
	var stTopics int
	for _, topic := range topics {
		inHelp[topic] = true
		switch {
		case strings.HasPrefix(topic, "ST_"):
			stTopics++
		case strings.HasPrefix(topic, "MBR") && !strings.ContainsAny(topic, " ()"):
			// Matched by the MBR prefix.
		case strings.ContainsAny(topic, " ()") || notFunctions[topic]:
		default:
			if !listed[topic] {
				t.Errorf("%s is a spatial function of the source (its help tables) the veto does not list", topic)
			}
		}
	}
	for _, name := range readrouter.MariaDBSpatialFunctionNames() {
		if !inHelp[strings.ToUpper(name)] {
			t.Errorf("%s is on the MariaDB list but not in the source's help tables", name)
		}
	}
	t.Logf("help tables: %d topics, %d ST_", len(topics), stTopics)
	if stTopics == 0 {
		t.Errorf("help tables: no ST_ topic under Geographic Features: the source's help tables are not loaded")
	}
}

// helpTopics is every help topic under category root and the categories
// below it, upper-cased.
func helpTopics(t *testing.T, db *sql.DB, root string) []string {
	t.Helper()
	rows, err := db.Query(`WITH RECURSIVE cats AS (
		  SELECT help_category_id FROM mysql.help_category WHERE name = ?
		  UNION ALL
		  SELECT c.help_category_id FROM mysql.help_category c JOIN cats p ON c.parent_category_id = p.help_category_id)
		SELECT DISTINCT t.name FROM mysql.help_topic t JOIN cats USING (help_category_id)`, root)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			t.Fatal(err)
		}
		out = append(out, strings.ToUpper(topic))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// spatialAnswer runs stmt and returns the values of its first column (which
// side answered) and every row's other columns as text, sorted: bytes that
// are not printable text in hex, so the source's geometry bytes can be
// compared.
func spatialAnswer(db *sql.DB, stmt string, args ...any) (sides map[string]bool, rows []string, err error) {
	rs, err := db.Query(stmt, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rs.Close()
	cols, err := rs.Columns()
	if err != nil {
		return nil, nil, err
	}
	sides = map[string]bool{}
	for rs.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		sides[spatialCell(vals[0])] = true
		parts := make([]string, 0, len(vals)-1)
		for _, v := range vals[1:] {
			parts = append(parts, spatialCell(v))
		}
		rows = append(rows, strings.Join(parts, "|"))
	}
	sort.Strings(rows)
	return sides, rows, rs.Err()
}

func spatialCell(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		if utf8.Valid(x) && strings.IndexFunc(string(x), func(r rune) bool { return !unicode.IsPrint(r) }) < 0 {
			return string(x)
		}
		return "0x" + strings.ToUpper(hex.EncodeToString(x))
	default:
		return fmt.Sprint(x)
	}
}
