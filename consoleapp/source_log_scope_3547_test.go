package consoleapp

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
)

// #3547: whether a source writes every change to its binary log, read over
// one connection. Any read that fails is "not known", never ok.
func TestSourceLogScopeOf_3547(t *testing.T) {
	status := func(do, ignore string) *sqlmock.Rows {
		return sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}).
			AddRow("binlog.000002", 157, do, ignore, "")
	}
	replicaRow := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"Replica_IO_State", "Source_Host"}).AddRow("Waiting for source", "primary")
	}
	noReplica := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"Replica_IO_State", "Source_Host"}) }
	cases := []struct {
		name   string
		expect func(m sqlmock.Sqlmock)
		ok     bool
		want   string
	}{
		{"no filter, not a replica", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("", ""))
			m.ExpectQuery("SHOW REPLICA STATUS").WillReturnRows(noReplica())
		}, true, ""},
		{"binlog-do-db", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("otherdb", ""))
		}, false, "binlog-do-db"},
		{"binlog-ignore-db", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("", "shop"))
		}, false, "binlog-ignore-db"},
		{"filters not readable", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnError(errors.New("denied"))
			m.ExpectQuery("SHOW MASTER STATUS").WillReturnError(errors.New("denied"))
		}, false, "could not be read"},
		{"replica state not readable", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("", ""))
			m.ExpectQuery("SHOW REPLICA STATUS").WillReturnError(errors.New("denied"))
			m.ExpectQuery("SHOW SLAVE STATUS").WillReturnError(errors.New("denied"))
		}, false, "is a replica could not be read"},
		{"replica with log_replica_updates on", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("", ""))
			m.ExpectQuery("SHOW REPLICA STATUS").WillReturnRows(replicaRow())
			m.ExpectQuery("SELECT @@GLOBAL.log_replica_updates").WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow(1))
		}, true, ""},
		{"replica with log_replica_updates off", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("", ""))
			m.ExpectQuery("SHOW REPLICA STATUS").WillReturnRows(replicaRow())
			m.ExpectQuery("SELECT @@GLOBAL.log_replica_updates").WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow(0))
		}, false, "log_replica_updates=OFF"},
		{"older replica: log_slave_updates on", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnError(errors.New("syntax"))
			m.ExpectQuery("SHOW MASTER STATUS").WillReturnRows(status("", ""))
			m.ExpectQuery("SHOW REPLICA STATUS").WillReturnError(errors.New("syntax"))
			m.ExpectQuery("SHOW SLAVE STATUS").WillReturnRows(replicaRow())
			m.ExpectQuery("SELECT @@GLOBAL.log_replica_updates").WillReturnError(errors.New("unknown variable"))
			m.ExpectQuery("SELECT @@GLOBAL.log_slave_updates").WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow(1))
		}, true, ""},
		{"replica whose updates setting cannot be read", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(status("", ""))
			m.ExpectQuery("SHOW REPLICA STATUS").WillReturnRows(replicaRow())
			m.ExpectQuery("SELECT @@GLOBAL.log_replica_updates").WillReturnError(errors.New("denied"))
			m.ExpectQuery("SELECT @@GLOBAL.log_slave_updates").WillReturnError(errors.New("denied"))
		}, false, "could not be read"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c.expect(mock)
			ok, why := sourceLogScopeOf(context.Background(), db)
			t.Logf("ok=%v why=%q", ok, why)
			if ok != c.ok || (c.want != "" && !strings.Contains(why, c.want)) || (c.ok && why != "") {
				t.Errorf("got ok=%v why=%q, want ok=%v saying %q", ok, why, c.ok, c.want)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

// The reader keeps an answer per server for sourceLogScopeTTL, reads again
// after it or when the server's source changes, reads one at a time per
// server, never reads a MariaDB or PostgreSQL source or one with no DSN, and
// keeps nothing from a read the statement's end cut short.
func TestSourceLogScopes_3547(t *testing.T) {
	var reads atomic.Int32
	answer := struct {
		ok  bool
		why string
	}{true, ""}
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	p := newSourceLogScopes(nil)
	p.now = func() time.Time { return now }
	p.read = func(ctx context.Context, dsn string, _ config.SSL) (bool, string) {
		reads.Add(1)
		return answer.ok, answer.why
	}
	e := console.ServerEntry{ID: "s1", SourceDSN: "u:p@tcp(src:3306)/"}
	ask := func(e console.ServerEntry) (bool, string) { return p.SourceLogsEverything(context.Background(), e) }

	if ok, why := ask(e); !ok || why != "" || reads.Load() != 1 {
		t.Fatalf("first ask: %v %q, %d reads", ok, why, reads.Load())
	}
	answer.ok, answer.why = false, "the source writes only some databases to its binary log (binlog-do-db)"
	now = now.Add(sourceLogScopeTTL - time.Second)
	if ok, _ := ask(e); !ok || reads.Load() != 1 {
		t.Errorf("within the TTL: ok=%v after %d reads, want the kept answer and no read", ok, reads.Load())
	}
	now = now.Add(2 * time.Second)
	if ok, why := ask(e); ok || !strings.Contains(why, "binlog-do-db") || reads.Load() != 2 {
		t.Errorf("past the TTL: %v %q after %d reads, want a new read", ok, why, reads.Load())
	}
	answer.ok, answer.why = true, ""
	e2 := e
	e2.SourceDSN = "u:p@tcp(other:3306)/"
	if ok, _ := ask(e2); !ok || reads.Load() != 3 {
		t.Errorf("source edited: ok=%v after %d reads, want a new read", ok, reads.Load())
	}

	for _, c := range []struct {
		name string
		e    console.ServerEntry
		want string
	}{
		{"no source", console.ServerEntry{ID: "s2"}, "no source"},
		{"MariaDB", console.ServerEntry{ID: "s3", SourceDSN: "u:p@tcp(m:3306)/", Flavor: console.FlavorMariaDB}, "MariaDB"},
		{"PostgreSQL", console.ServerEntry{ID: "s4", SourceDSN: "postgres://u@pg/db", Flavor: console.FlavorPostgres}, "not a MySQL source"},
	} {
		before := reads.Load()
		if ok, why := ask(c.e); ok || !strings.Contains(why, c.want) || reads.Load() != before {
			t.Errorf("%s: %v %q (%d reads), want not known, saying %q, with no read", c.name, ok, why, reads.Load()-before, c.want)
		}
	}

	// The statement ended during the read: not kept.
	ctx, cancel := context.WithCancel(context.Background())
	p.read = func(context.Context, string, config.SSL) (bool, string) {
		reads.Add(1)
		cancel()
		return true, ""
	}
	e5 := console.ServerEntry{ID: "s5", SourceDSN: "u:p@tcp(s5:3306)/"}
	if ok, _ := p.SourceLogsEverything(ctx, e5); ok {
		t.Error("a read cut short by the statement's end answered ok")
	}
	p.read = func(context.Context, string, config.SSL) (bool, string) { reads.Add(1); return true, "" }
	before := reads.Load()
	if ok, _ := ask(e5); !ok || reads.Load() != before+1 {
		t.Errorf("after a cut-short read: ok=%v, %d reads, want a fresh read", ok, reads.Load()-before)
	}

	// One read per server at a time: twenty statements at once, one read.
	release := make(chan struct{})
	var started atomic.Int32
	p.read = func(context.Context, string, config.SSL) (bool, string) {
		started.Add(1)
		<-release
		return true, ""
	}
	e6 := console.ServerEntry{ID: "s6", SourceDSN: "u:p@tcp(s6:3306)/"}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); ask(e6) }()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if started.Load() != 1 {
		t.Errorf("%d reads for twenty statements at once, want 1", started.Load())
	}
}
