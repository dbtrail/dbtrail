//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3741 against a real MySQL and a real copy: a statement that turns a
// binary column into text is answered by the source, as text (an expensive
// plan) and prepared, and every other function over a binary column gives
// the source's answer whoever answers it. The last list is the other string
// functions, so a new version of the copy's engine that starts taking a BLOB
// in one of them, and answers something else, fails here.
func TestIntegrationBinaryToText(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	binaryToText(t, srcDB, srcName, testutil.IntegrationDSN(srcName), false)
}

// The same against a MariaDB source. A test of its own, with MariaDB in its
// name: the MariaDB job picks its tests by name.
func TestIntegrationBinaryToTextMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	binaryToText(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true", true)
}

func binaryToText(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string, mariadb bool) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	indexDSN := seedFlashbackIndex(t, "alice", time.Now().UTC().Truncate(time.Hour))
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	// Bytes that are not text, bytes that are, a NULL in every column, and
	// what the copy's own spelling of a byte looks like (a\x41b).
	for _, q := range []string{
		"CREATE TABLE bins (id INT NOT NULL PRIMARY KEY, side VARCHAR(8) NOT NULL, t VARCHAR(20) NULL, " +
			"b BLOB NULL, v VARBINARY(20) NULL, f BINARY(4) NULL, bt BIT(12) NULL, g GEOMETRY NULL)",
		`INSERT INTO bins VALUES
		 (1, 'live', 'abc', X'00E61041', X'FF0041', X'E6100000', b'100000000001', ST_GeomFromText('POINT(1 2)')),
		 (2, 'live', 'ABC', 'abc', 'abc', 'abcd', b'000001100001', ST_GeomFromText('POINT(3 4)')),
		 (3, 'live', NULL, NULL, NULL, NULL, NULL, NULL),
		 (4, 'live', 'x', X'615C78343162', '', X'6127225C', b'0', ST_GeomFromText('POINT(1 1)'))`,
		"ANALYZE TABLE bins",
	} {
		if _, err := src.Exec(q); err != nil {
			t.Fatalf("%.60s: %v", q, err)
		}
	}
	// The copy: the same rows saying "copy", the bytes as a --hex-blob dump
	// carries them.
	var copyRows [][]string
	rs, err := src.Query("SELECT id, t, HEX(b), HEX(v), HEX(f), LPAD(HEX(bt + 0), 4, '0'), HEX(g) FROM bins ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rs.Next() {
		var id int
		cells := make([]sql.NullString, 6)
		if err := rs.Scan(&id, &cells[0], &cells[1], &cells[2], &cells[3], &cells[4], &cells[5]); err != nil {
			t.Fatal(err)
		}
		row := []string{strconv.Itoa(id), "copy"}
		for i, c := range cells {
			switch {
			case !c.Valid:
				row = append(row, `\N`)
			case i == 0 || c.String == "":
				row = append(row, c.String)
			default:
				row = append(row, "0x"+c.String)
			}
		}
		copyRows = append(copyRows, row)
	}
	if err := rs.Close(); err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if err := src.QueryRow("SHOW CREATE TABLE bins").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{{name: "bins", ddl: ddl + ";\n", rows: copyRows, footer: true}})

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
		// The scan rule at 2 rows: a full scan of the 4 is an expensive plan.
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: 24 * time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, ln.Addr(), srcName), "+00:00"))

	// ask runs a statement on both sides, as text and, for an expression,
	// prepared, and wants the source's rows: from the source when side is
	// "live", from the copy when it is "copy", from either when it is "".
	ask := func(e, side string) {
		t.Helper()
		stmt, prepared := e, false
		if !strings.HasPrefix(e, "SELECT") && !strings.HasPrefix(e, "WITH") {
			stmt, prepared = "SELECT side, id, "+e+" FROM bins", true
		}
		run := func(stmt string, args ...any) {
			t.Helper()
			_, want, wantErr := spatialAnswer(src, stmt, args...)
			sides, got, err := spatialAnswer(routed, stmt, args...)
			if wantErr != nil {
				// This source does not have it, or refuses the bytes. A
				// function it does not have (1305: MD5 and SHA1 on MySQL
				// 9.7) is no statement to compare.
				if side != "" && !mariadb && mysqlCode(wantErr) != 1305 {
					t.Errorf("%s on the source: %v; the test needs it to run", stmt, wantErr)
				}
				if mysqlCode(err) != mysqlCode(wantErr) {
					t.Errorf("%s through the port: %v, want the source's %v", stmt, err, wantErr)
				}
				return
			}
			if err != nil {
				t.Errorf("%s through the port: %v, want the source's answer", stmt, err)
				return
			}
			if side != "" && (len(sides) != 1 || !sides[side]) {
				t.Errorf("%s through the port: answered by %v, want %s", stmt, sides, side)
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("%s through the port (%v):\n got %q\nwant %q (the source's)", stmt, sides, got, want)
			}
		}
		run(stmt)
		if prepared {
			run(stmt+" WHERE side <> ?", "x")
		}
	}

	// The copy answers here at all, so "live" below is the refusal's doing.
	for _, e := range []string{"b", "v", "f", "bt", "g", "HEX(b)", "HEX(g)", "MD5(b)", "MD5(bt)", "SHA1(b)", "TO_BASE64(b)",
		"UNHEX(HEX(b))", "COALESCE(b, 'x')", "CAST(b AS BINARY)", "b IS NULL", "b = 'abc'",
		"CAST(t AS CHAR)", "CAST(id AS CHAR)", "CONCAT_WS(',', t, id)", "CONCAT_WS(',', HEX(b), t)",
		"SELECT MIN(side), MIN(b), MAX(b) FROM bins",
		"SELECT side, id, CONCAT_WS(',', m) FROM (SELECT side, id, MD5(b) AS m FROM bins) q",
		"SELECT side, id, b FROM bins UNION ALL SELECT side, id, HEX(b) FROM bins",
	} {
		ask(e, "copy")
	}
	for _, c := range []string{"b", "v", "f", "bt", "g"} {
		for _, e := range []string{"CONCAT(%s, 'x')", "CONCAT(t, %s)", "CONCAT(%s, NULL)", "CONCAT_WS(',', %s, t)", "CAST(%s AS CHAR)",
			"CAST(%s AS CHAR(2))", "CONCAT(COALESCE(%s, 'x'), 'y')", "HEX(CONCAT(%s, 'x'))"} {
			ask(fmt.Sprintf(e, c), "live")
		}
	}
	for _, e := range []string{"LEAST(b, 'x')", "GREATEST(b, 'x')", "CONCAT(IF(id = 1, b, 'z'), 'y')", "CONCAT(NULLIF(b, 'abc'), 'y')",
		"CONCAT(REPEAT(b, 2), 'x')", "CONCAT(UNHEX('00E6'), 'x')", "CAST(UNHEX(HEX(b)) AS CHAR)", "CONCAT(FROM_BASE64(TO_BASE64(b)), 'x')",
		"HEX(bt)", "CONCAT((SELECT b FROM bins i WHERE i.id = bins.id), 'a')",
		"SELECT MIN(side), HEX(MAX(bt)) FROM bins",
		"SELECT MIN(side), MAX(CONCAT(b, 'x')) FROM bins",
		"SELECT MIN(side), CAST(b AS CHAR) c FROM bins GROUP BY c",
		"SELECT side, id FROM bins WHERE CONCAT(b) IS NOT NULL",
		"SELECT side, id, CONCAT(x, 'a') FROM (SELECT side, id, b AS x FROM bins) q",
		"SELECT side, id, CONCAT(t, 'a') FROM (SELECT side, id, b AS t FROM bins) q",
		"WITH q(side, id, x) AS (SELECT side, id, b FROM bins) SELECT side, id, CONCAT(x, 'a') FROM q",
		"SELECT side, id, CONCAT(t, 'a') FROM (SELECT side, id, t FROM bins UNION ALL SELECT side, id, b FROM bins) q",
		"SELECT side, id, CONCAT(LAG(b) OVER (ORDER BY id), 'x') FROM bins",
	} {
		ask(e, "live")
	}
	if !mariadb {
		// MariaDB has no cast to JSON.
		ask("CAST(b AS JSON)", "live")
	}

	// Every other string function over the BLOB, and over the BIT where it
	// reads a number: the source's answer, from either side.
	for _, e := range []string{
		"CONVERT(b, CHAR)", "CONVERT(b USING utf8mb4)", "CAST(b AS BINARY(2))", "CAST(b AS DECIMAL(10,2))", "LEAST(b, t)", "COALESCE(b, t)",
		"IFNULL(b, t)", "IFNULL(b, 0)", "NULLIF(b, t)", "IF(id = 1, b, t)", "UPPER(b)", "LOWER(b)", "TRIM(b)", "LTRIM(b)", "RTRIM(b)",
		"REPLACE(b, 'a', 'z')", "REVERSE(b)", "REPEAT(b, 2)", "LEFT(b, 2)", "RIGHT(b, 2)", "SUBSTRING(b, 1, 2)", "SUBSTR(b, 2)", "MID(b, 1, 2)",
		"SUBSTRING_INDEX(b, 'b', 1)", "LPAD(b, 5, 'x')", "RPAD(b, 5, 'x')", "INSTR(b, 'b')", "LOCATE('b', b)", "POSITION('b' IN b)",
		"UNHEX(b)", "SHA(b)", "SHA2(b, 256)", "CRC32(b)", "FROM_BASE64(b)", "ASCII(b)", "ORD(b)", "BIN(bt)", "OCT(bt)",
		"CHAR_LENGTH(b)", "LENGTH(b)", "LENGTH(bt)", "BIT_LENGTH(b)", "BIT_COUNT(b)", "BIT_COUNT(bt)", "QUOTE(b)", "FIELD(b, 'abc', 'x')",
		"FIND_IN_SET(b, 'abc,x')", "ELT(1, b)", "FORMAT(bt, 2)", "JSON_OBJECT('b', b)", "JSON_ARRAY(b)", "JSON_QUOTE(b)", "STRCMP(b, 'abc')",
		"SOUNDEX(b)", "INSERT(b, 1, 1, 'z')", "MAKE_SET(1, b)", "WEIGHT_STRING(b)", "b LIKE 'a%'", "t LIKE b", "INET6_NTOA(f)",
		"bt + 0", "bt = 97", "bt > 1", "MD5(g)", "TO_BASE64(bt)", "REPEAT(bt, 2)",
		"SELECT MIN(side), GROUP_CONCAT(b ORDER BY id) FROM bins",
	} {
		ask(e, "")
	}

	bitCompared(ask, mariadb)
}
