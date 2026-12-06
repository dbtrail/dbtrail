//go:build integration

package consoleapp

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3547: a real MySQL started with --binlog-do-db leaves every other
// database's writes out of its binary log while its heartbeats keep
// capture's caught-up stamp fresh. Read the way the router reads it (the
// entry's source account, through newSourceLogScopes), it is not a source
// that logs every change, so an empty index's fresh-mode warning is kept.
// The plain test server, which filters nothing and replicates from no one,
// is.
//
// The filtered server comes from BINTRAIL_TEST_BINLOG_DO_DB_DSN (a full DSN,
// with its trailing slash). Without it the test skips, unless
// BINTRAIL_REQUIRE_BINLOG_DO_DB=1, where a missing server is a failure.
func TestIntegrationSourceLogScopeBinlogDoDB_3547(t *testing.T) {
	filtered := os.Getenv("BINTRAIL_TEST_BINLOG_DO_DB_DSN")
	if filtered == "" {
		if os.Getenv("BINTRAIL_REQUIRE_BINLOG_DO_DB") == "1" {
			t.Fatal("BINTRAIL_REQUIRE_BINLOG_DO_DB=1 but BINTRAIL_TEST_BINLOG_DO_DB_DSN is not set")
		}
		t.Skip("BINTRAIL_TEST_BINLOG_DO_DB_DSN not set: no MySQL started with --binlog-do-db")
	}
	ctx := context.Background()
	p := newSourceLogScopes(nil)
	ok, why := p.SourceLogsEverything(ctx, console.ServerEntry{ID: "filtered", SourceDSN: filtered})
	t.Logf("binlog-do-db server: ok=%v why=%q", ok, why)
	if ok || !strings.Contains(why, "binlog-do-db") {
		t.Errorf("a source started with --binlog-do-db: ok=%v %q, want not ok, saying binlog-do-db", ok, why)
	}

	plain := os.Getenv("BINTRAIL_TEST_DSN")
	if plain == "" {
		t.Skip("BINTRAIL_TEST_DSN not set")
	}
	if !strings.HasSuffix(plain, "/") {
		plain += "/"
	}
	ok, why = p.SourceLogsEverything(ctx, console.ServerEntry{ID: "plain", SourceDSN: plain})
	t.Logf("plain server: ok=%v why=%q", ok, why)
	if !ok {
		t.Errorf("the plain test server: not ok (%q), want ok", why)
	}
}

// A source address that drops every packet (10.255.255.1, routed nowhere):
// twenty statements with a deadline of one second each, at once. None waits
// past its deadline, each keeps the warning, and once the one read has
// given up (its connect bounded by windowProbeTimeout), the next twenty are
// answered from what it kept, without waiting on the source again.
func TestIntegrationSourceLogScopeDroppingSource_3547(t *testing.T) {
	p := newSourceLogScopes(nil)
	e := console.ServerEntry{ID: "dropping", SourceDSN: "u:p@tcp(10.255.255.1:3306)/"}
	wave := func(name string) (worst time.Duration) {
		var mu sync.Mutex
		var wg sync.WaitGroup
		var lat []time.Duration
		for range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				began := time.Now()
				ok, why := p.SourceLogsEverything(ctx, e)
				took := time.Since(began).Round(time.Millisecond)
				mu.Lock()
				lat = append(lat, took)
				if took > worst {
					worst = took
				}
				mu.Unlock()
				if ok || why == "" {
					t.Errorf("%s: ok=%v %q, want the warning kept", name, ok, why)
				}
			}()
		}
		wg.Wait()
		t.Logf("%s: latencies=%v", name, lat)
		return worst
	}
	began := time.Now()
	if w := wave("first wave"); w > time.Second+200*time.Millisecond {
		t.Errorf("first wave: a statement waited %v with a deadline of 1s", w)
	}
	waitRead(t, p, e.ID)
	t.Logf("the read gave up %v after the first wave began", time.Since(began).Round(time.Millisecond))
	if w := wave("second wave"); w > 100*time.Millisecond {
		t.Errorf("second wave: a statement waited %v: not answered from the kept failure", w)
	}
	_, why := p.SourceLogsEverything(context.Background(), e)
	t.Logf("kept answer: %q", why)
}
