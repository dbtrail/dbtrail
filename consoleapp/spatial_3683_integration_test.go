//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3683 against a real MySQL and a real copy. The copy holds a spatial
// column as MySQL stores it (a 4-byte SRID, then WKB) in a plain BLOB, and
// its engine has functions of its own under some of MySQL's spatial names. A
// routed statement that calls a spatial function must be answered by MySQL,
// with MySQL's own bytes and text, even when its plan would send it to the
// copy. Every name the veto lists must be a function of the source.
func TestIntegrationSpatialStaysOnMySQL(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)

	// Each listed name is a function of the source: called with NULLs, in a
	// count its grammar takes, it is not "does not exist" (1305), nor a
	// syntax error (1064), nor a call of a stored function (1630). A name
	// added to the list without its count here fails the test.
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
		default:
			t.Logf("%s: %v", stmt, err)
		}
	}
	// The check tells a missing function from one that exists: AsText was
	// removed in MySQL 8.0.
	if _, err := srcDB.Exec("SELECT AsText(NULL)"); mysqlCode(err) != 1305 {
		t.Errorf("SELECT AsText(NULL) on the source: %v, want 1305 (a function it does not have)", err)
	}
	if len(arity) != len(readrouter.SpatialFunctionNames()) {
		t.Errorf("the veto lists %v; this test counts the arguments of %d names", readrouter.SpatialFunctionNames(), len(arity))
	}
	// The list is the source's own: every function name in the spatial
	// categories of its help tables that does not start with ST_ (matched by
	// prefix) is on it. On MySQL 8.0.46 and 8.4.13 they are the categories
	// under Spatial Functions (Geometry Constructors, MBR Functions, ...);
	// the JSON functions and operators the help data files under MBR
	// Functions are left out.
	helpRows, err := srcDB.Query(`WITH RECURSIVE cats AS (
		  SELECT help_category_id FROM mysql.help_category WHERE name = 'Spatial Functions'
		  UNION ALL
		  SELECT c.help_category_id FROM mysql.help_category c JOIN cats p ON c.parent_category_id = p.help_category_id)
		SELECT DISTINCT t.name FROM mysql.help_topic t JOIN cats USING (help_category_id)`)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, name := range readrouter.SpatialFunctionNames() {
		listed[strings.ToUpper(name)] = true
	}
	var stTopics, helpNames int
	for helpRows.Next() {
		var topic string
		if err := helpRows.Scan(&topic); err != nil {
			t.Fatal(err)
		}
		topic = strings.ToUpper(topic)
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
	if err := helpRows.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("help tables: %d ST_ topics, %d other spatial function names", stTopics, helpNames)
	if stTopics == 0 || helpNames != len(listed) {
		t.Errorf("help tables: %d ST_ topics and %d other spatial function names, want some and %d: the source's help tables are not loaded, or the list differs", stTopics, helpNames, len(listed))
	}

	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	sourceDSN := testutil.IntegrationDSN(srcName)
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	// No SRID attribute on the column, so rows of SRID 0 and 4326 sit in it
	// together, as MySQL allows. The 4326 points are written latitude first,
	// as ST_GeomFromText reads them for that SRID.
	for _, q := range []string{
		"CREATE TABLE places (id INT NOT NULL PRIMARY KEY, side VARCHAR(8) NOT NULL, g GEOMETRY NULL)",
		`INSERT INTO places VALUES
		 (1, 'live', ST_GeomFromText('POINT(1 2)')),
		 (2, 'live', ST_GeomFromText('POINT(-3.5 7.25)')),
		 (3, 'live', ST_GeomFromText('POINT(4.6 -74.08)', 4326)),
		 (4, 'live', ST_GeomFromText('POINT(10 20)', 4326)),
		 (5, 'live', NULL)`,
		"ANALYZE TABLE places",
	} {
		if _, err := src.Exec(q); err != nil {
			t.Fatalf("%.60s: %v", q, err)
		}
	}
	// The copy: the same rows saying "copy", each geometry as the bytes MySQL
	// stores (HEX(g)), as a --hex-blob dump carries them.
	var copyRows [][]string
	hexRows, err := src.Query("SELECT id, HEX(g) FROM places ORDER BY id")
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
	if err := src.QueryRow("SHOW CREATE TABLE places").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{{name: "places", ddl: ddl + ";\n", rows: copyRows, footer: true}})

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
		// goes to the copy unless something keeps it on MySQL.
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: 24 * time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	addr := ln.Addr().String()
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))
	only := openRaw(t, withZone(fmt.Sprintf("%s@copy:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))

	// The setup routes: the same full scan with no spatial function is the
	// copy's, as text and prepared. Without this, "answered by MySQL" below
	// would hold for any reason at all.
	if sides, _, err := spatialAnswer(routed, "SELECT side, id FROM places"); err != nil || !sides["copy"] || sides["live"] {
		t.Fatalf("plain full scan through the port: sides %v, err %v; want the copy's", sides, err)
	}
	if sides, _, err := spatialAnswer(routed, "SELECT side, id FROM places WHERE side <> ?", "x"); err != nil || !sides["copy"] || sides["live"] {
		t.Fatalf("plain prepared full scan through the port: sides %v, err %v; want the copy's", sides, err)
	}

	for _, c := range []struct {
		stmt    string
		args    []any
		spatial bool // calls a spatial function: MySQL must answer it
	}{
		{stmt: "SELECT side, id, ST_AsText(g) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_AsWKB(g) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_SRID(g) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_GeomFromWKB(ST_AsWKB(g)) FROM places", spatial: true},
		{stmt: "SELECT side, id, st_astext(g) FROM places", spatial: true},
		// Quoted, the name is still MySQL's function (MySQL 8.0.46 and
		// 8.4.13 answer it); the copy's engine has an st_astext of its own.
		{stmt: "SELECT side, id, `ST_AsText` (g) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_AsText(g) FROM places WHERE side <> ?", args: []any{"x"}, spatial: true},
		{stmt: "SELECT side, id, ST_SRID(g) FROM places WHERE side <> ?", args: []any{"x"}, spatial: true},
		{stmt: "SELECT side, id, s FROM (SELECT side, id, ST_SRID(g) AS s FROM places) d", spatial: true},
		// The copy's st_geomfromwkb takes a BLOB, which is what the copy
		// holds: MySQL's stored bytes, a SRID before the WKB.
		{stmt: "SELECT side, id, ST_GeomFromWKB(g) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_AsText(ST_GeomFromWKB(g)) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_AsWKB(ST_GeomFromWKB(g)) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_AsText(ST_GeomFromText('POINT(1 2)')) FROM places", spatial: true},
		{stmt: "SELECT side, id, ST_AsText(Point(id, id)) FROM places", spatial: true},
		{stmt: "SELECT side, id, MBRContains(g, g) FROM places", spatial: true},
		// No spatial function: the copy may answer, with MySQL's bytes.
		{stmt: "SELECT side, id, g FROM places"},
	} {
		if !c.spatial {
			t.Logf("%s column types: mysql %v, port %v", c.stmt, spatialTypes(src, c.stmt), spatialTypes(routed, c.stmt))
		}
		_, want, wantErr := spatialAnswer(src, c.stmt, c.args...)
		before := srv.RouterNumbers().Servers[ent.ID].Reasons
		vetoed, refused := before["veto"], before["copy_refused"]
		sides, got, err := spatialAnswer(routed, c.stmt, c.args...)
		after := srv.RouterNumbers().Servers[ent.ID].Reasons
		t.Logf("%s\n  mysql direct: %v %v\n  routed port:  %v %v %v (veto +%d, copy_refused +%d)", c.stmt, want, wantErr, sides, got, err,
			after["veto"]-vetoed, after["copy_refused"]-refused)
		// Held by the veto, before the copy is tried: the copy that fails on
		// the call and hands it to MySQL would answer the same today, and
		// stop doing so the day it has a function of that name that runs.
		if c.spatial && (after["veto"]-vetoed != 1 || after["copy_refused"] != refused) {
			t.Errorf("%s through the port: reasons %v, before %v; want one more veto and no copy refusal", c.stmt, after, before)
		}
		// What a connection that asked for the copy gets, for the record:
		// those answer in the copy's own SQL, by design (#3436).
		if len(c.args) == 0 {
			hinted := strings.Replace(c.stmt, "SELECT", "SELECT /*+ "+readrouter.CopyHintName+" */", 1)
			hs, hg, herr := spatialAnswer(routed, hinted)
			cs, cg, cerr := spatialAnswer(only, c.stmt)
			t.Logf("  copy hint:    %v %v %v\n  @copy:        %v %v %v", hs, hg, herr, cs, cg, cerr)
		}
		if wantErr != nil {
			// MySQL refuses it: the port gives MySQL's error, not an answer.
			if code := mysqlCode(wantErr); code == 0 || mysqlCode(err) != code {
				t.Errorf("%s through the port: %v, want the source's %v", c.stmt, err, wantErr)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s through the port: %v, want MySQL's answer", c.stmt, err)
			continue
		}
		if c.spatial && (sides["copy"] || !sides["live"]) {
			t.Errorf("%s through the port: answered by %v, want MySQL alone", c.stmt, sides)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s through the port:\n got %v\nwant %v (MySQL's)", c.stmt, got, want)
		}
	}
}

// spatialAnswer runs stmt and returns the values of its first column (which
// side answered) and every row's other columns as text, sorted: bytes that
// are not printable text in hex, so MySQL's geometry bytes can be compared.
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

// spatialTypes is the column types stmt's answer carries, as the driver
// names them.
func spatialTypes(db *sql.DB, stmt string) []string {
	rs, err := db.Query(stmt)
	if err != nil {
		return []string{"ERROR " + err.Error()}
	}
	defer rs.Close()
	types, err := rs.ColumnTypes()
	if err != nil {
		return []string{"ERROR " + err.Error()}
	}
	out := make([]string, len(types))
	for i, ct := range types {
		out[i] = ct.Name() + ":" + ct.DatabaseTypeName()
	}
	return out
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
