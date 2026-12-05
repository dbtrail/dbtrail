//go:build integration

package consoleapp

import (
	"context"
	"os"
	"strings"
	"testing"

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
