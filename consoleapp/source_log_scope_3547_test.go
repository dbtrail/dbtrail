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

// waitRead waits until no read is in flight for id.
func waitRead(t *testing.T, p *sourceLogScopes, id string) {
	t.Helper()
	limit := time.Now().Add(5 * time.Second)
	for time.Now().Before(limit) {
		p.mu.Lock()
		s := p.by[id]
		idle := s != nil && s.flight == nil
		p.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the read for %s never ended", id)
}

// The reader keeps an answer per server for sourceLogScopeTTL, reads again
// after it or when the server's source (its DSN or its TLS) changes, never
// reads a MariaDB or PostgreSQL source or one with no DSN.
func TestSourceLogScopes_3547(t *testing.T) {
	var reads atomic.Int32
	answer := struct {
		ok  bool
		why string
	}{true, ""}
	var mu sync.Mutex
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	p := newSourceLogScopes(nil)
	p.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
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
	advance(sourceLogScopeTTL - time.Second)
	if ok, _ := ask(e); !ok || reads.Load() != 1 {
		t.Errorf("within the TTL: ok=%v after %d reads, want the kept answer and no read", ok, reads.Load())
	}
	advance(2 * time.Second)
	if ok, why := ask(e); ok || !strings.Contains(why, "binlog-do-db") || reads.Load() != 2 {
		t.Errorf("past the TTL: %v %q after %d reads, want a new read", ok, why, reads.Load())
	}
	answer.ok, answer.why = true, ""
	e2 := e
	e2.SourceDSN = "u:p@tcp(other:3306)/"
	if ok, _ := ask(e2); !ok || reads.Load() != 3 {
		t.Errorf("source DSN edited: ok=%v after %d reads, want a new read", ok, reads.Load())
	}
	// Only the TLS edited: another connection, read again.
	answer.ok, answer.why = false, "the source could not be reached to read its binary log filters"
	e3 := e2
	e3.SSLMode = "verify-ca"
	if ok, _ := ask(e3); ok || reads.Load() != 4 {
		t.Errorf("source TLS edited: ok=%v after %d reads, want a new read", ok, reads.Load())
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
}

// A source that does not answer: a statement waits at most until its own
// context ends, then goes on with the warning (not known); the read goes on
// on a context of its own, one per server however many statements ask, and
// keeps its answer, a failure too, for the statements after.
func TestSourceLogScopesNeverHoldAStatement_3547(t *testing.T) {
	release := make(chan struct{})
	var reads atomic.Int32
	var readCtxErr atomic.Value
	p := newSourceLogScopes(nil)
	p.read = func(ctx context.Context, _ string, _ config.SSL) (bool, string) {
		reads.Add(1)
		<-release
		if err := ctx.Err(); err != nil {
			readCtxErr.Store(err.Error())
		}
		return false, "the source could not be reached to read its binary log filters"
	}
	e := console.ServerEntry{ID: "s", SourceDSN: "u:p@tcp(gone:3306)/"}
	const n = 20
	const deadline = 100 * time.Millisecond
	var wg sync.WaitGroup
	var worst atomic.Int64
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			began := time.Now()
			ok, why := p.SourceLogsEverything(ctx, e)
			took := time.Since(began)
			for {
				w := worst.Load()
				if int64(took) <= w || worst.CompareAndSwap(w, int64(took)) {
					break
				}
			}
			if ok || why == "" {
				t.Errorf("a statement whose time ran out got ok=%v %q, want the warning kept", ok, why)
			}
		}()
	}
	wg.Wait()
	t.Logf("first wave: worst wait %v for a deadline of %v, %d reads", time.Duration(worst.Load()), deadline, reads.Load())
	if w := time.Duration(worst.Load()); w > deadline+50*time.Millisecond {
		t.Errorf("a statement waited %v, past its deadline of %v", w, deadline)
	}
	if reads.Load() != 1 {
		t.Errorf("%d reads for %d statements at once, want 1", reads.Load(), n)
	}
	close(release) // the read ends after every statement left
	waitRead(t, p, e.ID)
	if v, _ := readCtxErr.Load().(string); v != "" {
		t.Errorf("the read's context ended with the statements that asked (%s): it must be its own", v)
	}
	began := time.Now()
	for range n {
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		ok, why := p.SourceLogsEverything(ctx, e)
		cancel()
		if ok || !strings.Contains(why, "could not be reached") {
			t.Errorf("second wave: %v %q, want the kept failure", ok, why)
		}
	}
	t.Logf("second wave: %d statements in %v, %d reads", n, time.Since(began), reads.Load())
	if reads.Load() != 1 {
		t.Errorf("second wave read the source again (%d reads): the failure was not kept", reads.Load())
	}
}

// Each program that serves the port wires the reader (#3547): without it an
// empty index's fresh-mode warning is never let off, with no error anywhere.
// The router reads each entry's own source. watch reads as its capture
// status does: its own capture's source for the boot entry.
func TestSourceLogScopeWired_3547(t *testing.T) {
	entry := console.ServerEntry{ID: "s1", SourceDSN: "u:p@tcp(entry-src:3306)/", SSLMode: "required"}

	t.Run("router", func(t *testing.T) {
		st := routerSettings{ServersFile: t.TempDir() + "/console-servers.yaml", Token: "t"}
		srv, runner, err := newRouterConsole(st, console.SQLPool{Workers: 2, Threads: 2, Why: "test"})
		if err != nil {
			t.Fatal(err)
		}
		defer runner.Close()
		p, ok := srv.SourceLogScope().(*sourceLogScopes)
		if !ok {
			t.Fatalf("the router's console reads no source log scope (%T)", srv.SourceLogScope())
		}
		dsn, _, ssl := p.sourceOf(entry)
		if dsn != entry.SourceDSN || ssl.Mode != "required" {
			t.Errorf("the router reads %q %+v, want the entry's own source and TLS", dsn, ssl)
		}
	})

	t.Run("watch", func(t *testing.T) {
		old := upSourceDSN
		t.Cleanup(func() { upSourceDSN = old })
		upSourceDSN = "u:p@tcp(boot-src:3306)/"
		cfg, err := upConsoleConfigFor(nil, "user:pass@tcp(127.0.0.1:3306)/binlog_index", consoleOpts{Listen: "127.0.0.1:8090", Token: "tok"}, nil, newSourceFlavorCell(""))
		if err != nil {
			t.Fatal(err)
		}
		p, ok := cfg.SourceLogScope.(*sourceLogScopes)
		if !ok {
			t.Fatalf("watch's console reads no source log scope (%T)", cfg.SourceLogScope)
		}
		if dsn, _, _ := p.sourceOf(console.ServerEntry{ID: bootCaptureServerID}); dsn != upSourceDSN {
			t.Errorf("watch reads %q for its own capture, want its --source-dsn %q", dsn, upSourceDSN)
		}
		if dsn, _, _ := p.sourceOf(entry); dsn != entry.SourceDSN {
			t.Errorf("watch reads %q for a saved server, want its own source", dsn)
		}
	})
}
