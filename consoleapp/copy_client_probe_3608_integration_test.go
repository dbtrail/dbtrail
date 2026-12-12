//go:build integration

package consoleapp

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/testutil/mysqlwire"
)

// #3608 against a real copy: the mysql client (8.1 and later) sends
// "select $$" on every connection and ignores the error. On a
// <server>@copy connection the copy refuses it with 1064, and the status
// line counted that as an error, so errors= followed the number of
// connections. The probe is still refused, counted as answered; a person's
// own syntax error on the same connection is still an error.
func TestIntegrationCopyOnlyClientProbeIsNotAnError(t *testing.T) {
	_, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	src := openRaw(t, sourceDSN)
	ddl := "CREATE TABLE `t1` (\n  `id` int NOT NULL,\n  `v` varchar(16) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	if _, err := src.Exec(ddl); err != nil {
		t.Fatal(err)
	}
	indexDSN := seedFlashbackIndex(t, "alice", time.Now().UTC().Truncate(time.Hour))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{{name: "t1", ddl: ddl, rows: [][]string{{"1", "a"}, {"2", "b"}}, footer: true}})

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

	numbers := func() portCounts {
		t.Helper()
		n, ok := srv.RouterNumbers().Servers[ent.ID]
		if !ok {
			return portCounts{}
		}
		return portCountsOf(n)
	}
	refusedWith := func(stmt string, code uint16) {
		t.Helper()
		_, err := c.Exec(stmt)
		var me *mysqlwire.Error
		if !errors.As(err, &me) || me.Code != code {
			t.Fatalf("%q: %v, want error %d", stmt, err, code)
		}
	}

	before := numbers()
	// What the mysql 8.4 client sends after its login: the probe, then the
	// user's statement.
	refusedWith("select $$", 1064)
	rep, err := c.Exec("SELECT COUNT(*) FROM t1")
	if err != nil || len(rep.Rows) != 1 || rep.Rows[0][0] == nil || *rep.Rows[0][0] != "2" {
		t.Fatalf("the copy after the probe: %+v, %v", rep, err)
	}
	after := numbers()
	line := lineOf(portStatusAttrs("shop", 5*time.Second, after, before))
	if !strings.Contains(line, "queries=2 dbtrail=2 mysql=0 refused=0 errors=0") {
		t.Errorf("the probe was counted as an error:\n%s", line)
	}

	// The probe's text written by a person in another case, and a typo:
	// both still errors.
	before = after
	refusedWith("SELECT $$", 1064)
	refusedWith("selec 1", 1064)
	after = numbers()
	line = lineOf(portStatusAttrs("shop", 5*time.Second, after, before))
	if !strings.Contains(line, "queries=2 dbtrail=2 mysql=0 refused=0 errors=2") {
		t.Errorf("a person's syntax errors were not counted:\n%s", line)
	}
}
