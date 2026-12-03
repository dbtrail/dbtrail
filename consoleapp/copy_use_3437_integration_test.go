//go:build integration

package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/testutil/mysqlwire"
)

// #3437 against a real copy: on a <server>@copy connection the mysql client
// sends SELECT DATABASE() before each USE, and took the empty OK the port
// gave it for a lost connection: it opened a new connection for every USE.
// One connection here (mysqlwire never reconnects) does what the client
// does, while a snapshot update is half written next to the copy: USE keeps
// the connection and moves it, SELECT DATABASE() follows, COM_FIELD_LIST is
// refused without a line in the standard log, and the copy still answers.
func TestIntegrationCopyOnlyUseKeepsTheConnection(t *testing.T) {
	var std syncBuffer
	stdLogTo(t, &std)
	_, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	src := openRaw(t, sourceDSN)
	var tables []orderTable
	for i := range 3 {
		name := fmt.Sprintf("t%d", i)
		ddl := fmt.Sprintf("CREATE TABLE `%s` (\n  `id` int NOT NULL,\n  `v` varchar(16) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n", name)
		if _, err := src.Exec(ddl); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, orderTable{name: name, ddl: ddl, rows: [][]string{{"1", "a"}, {"2", "b"}}, footer: true})
	}
	indexDSN := seedFlashbackIndex(t, "alice", time.Now().UTC().Truncate(time.Hour))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, tables)

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "shop", DSN: indexDSN, SourceDSN: sourceDSN, BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg, FlashbackListen: "127.0.0.1:3308",
		ReadRouting: console.ReadRoutingConfig{MaxCopyAge: 24 * time.Hour}})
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
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: 24 * time.Hour})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })

	c, err := mysqlwire.Dial(ln.Addr().String(), ent.Name+"@copy", "tok", srcName)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	database := func(what string) string {
		t.Helper()
		rep, err := c.Exec("SELECT DATABASE()")
		if err != nil {
			t.Fatalf("%s: SELECT DATABASE(): %v", what, err)
		}
		if !rep.Resultset || len(rep.Rows) != 1 || len(rep.Rows[0]) != 1 {
			t.Fatalf("%s: SELECT DATABASE() answered without a row: %+v", what, rep)
		}
		if rep.Rows[0][0] == nil {
			return "NULL"
		}
		return *rep.Rows[0][0]
	}
	count := func(what string) string {
		t.Helper()
		rep, err := c.Exec("SELECT COUNT(*) FROM t1")
		if err != nil {
			t.Fatalf("%s: the copy: %v", what, err)
		}
		if len(rep.Rows) != 1 || rep.Rows[0][0] == nil {
			t.Fatalf("%s: the copy answered %+v", what, rep)
		}
		return *rep.Rows[0][0]
	}
	if got := database("after login"); got != srcName {
		t.Errorf("after login: %q, want %q", got, srcName)
	}

	// A snapshot update half written: a newer folder, flagged incomplete,
	// with one table copied so far.
	newer := filepath.Join(baseDir, time.Now().UTC().Format("2006-01-02T15-04-05Z"))
	if err := os.MkdirAll(filepath.Join(newer, srcName), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newer, baseline.IncompleteMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	olds, _ := filepath.Glob(filepath.Join(baseDir, "*", srcName, "t0.parquet"))
	if len(olds) != 1 {
		t.Fatalf("the snapshot's t0.parquet: %q", olds)
	}
	part, err := os.ReadFile(olds[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newer, srcName, "t0.parquet"), part, 0o644); err != nil {
		t.Fatal(err)
	}

	// What `use <db>` sends, three times over: SELECT DATABASE(), then
	// COM_INIT_DB, on the same connection.
	for i := range 3 {
		if got := database(fmt.Sprintf("USE %d", i)); got != srcName {
			t.Errorf("before USE %d: %q, want %q", i, got, srcName)
		}
		if _, err := c.InitDB(srcName); err != nil {
			t.Fatalf("USE %d: %v", i, err)
		}
	}
	if got := count("after the USEs"); got != "2" {
		t.Errorf("SELECT COUNT(*) FROM t1 = %s, want 2", got)
	}

	// The mysql client's name completion: one COM_FIELD_LIST per table.
	for _, tbl := range []string{"t0", "t1", "t2"} {
		_, err := c.FieldList(tbl)
		var me *mysqlwire.Error
		if !errors.As(err, &me) || !strings.Contains(me.Message, "COM_FIELD_LIST is not supported") {
			t.Errorf("COM_FIELD_LIST %s: %v, want the port's refusal", tbl, err)
		}
	}
	if _, err := c.Ping(); err != nil {
		t.Errorf("PING after COM_FIELD_LIST: %v", err)
	}
	if got := count("after COM_FIELD_LIST"); got != "2" {
		t.Errorf("SELECT COUNT(*) FROM t1 after COM_FIELD_LIST = %s, want 2", got)
	}
	if out := std.String(); strings.Contains(out, "Received:") {
		t.Errorf("the client library's log line was written:\n%s", out)
	}
}
