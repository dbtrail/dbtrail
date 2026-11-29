//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationOneLooksShareOneCeiling runs the real One on a resume: the
// look before the checkpoint read sees an earlier statement for most of the
// ceiling, then none; the look before the cleanup then sees one that never
// ends. The second look may only use what is left of the ceiling. A pass that
// gave each look its own budget would wait the whole ceiling again there.
func TestIntegrationOneLooksShareOneCeiling(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY, amount INT NOT NULL)`)
	cfg := Config{
		IndexDSN:   testutil.IntegrationDSN(indexName),
		SourceDSN:  testutil.IntegrationDSN(sourceName),
		Flavor:     gomysql.MySQLFlavor,
		ServerID:   99981,
		BatchSize:  1,
		Schemas:    sourceName,
		Checkpoint: 1,
		GapTimeout: 30,
		Format:     "text",
		SSLMode:    "preferred",
		Deps:       testStreamDeps(),
	}
	// A clean first run leaves a position-mode checkpoint, so the next run
	// takes the resume path with both looks.
	if err := runOneUntil(t, cfg, true, nil, func() bool { return true }); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if st, err := loadStreamState(indexDB); err != nil || st == nil || st.mode != "position" {
		t.Fatalf("first run checkpoint: %+v %v", st, err)
	}

	const ceiling = 1200 * time.Millisecond
	oldWait, oldPoll, oldProbe := ResumeCleanupWait, resumeCleanupPoll, lookProbe
	t.Cleanup(func() { ResumeCleanupWait, resumeCleanupPoll, lookProbe = oldWait, oldPoll, oldProbe })
	ResumeCleanupWait, resumeCleanupPoll = ceiling, 10*time.Millisecond

	_, busy, idle := waitFixture()
	var mu sync.Mutex
	var firstLook, idleAt time.Time
	lookProbe = func(*sql.DB) cleanupProbe {
		return func(context.Context) ([]processRow, error) {
			mu.Lock()
			defer mu.Unlock()
			now := time.Now()
			if firstLook.IsZero() {
				firstLook = now
			}
			switch {
			case idleAt.IsZero() && now.Sub(firstLook) < 900*time.Millisecond:
				return busy() // the first look waits most of the ceiling
			case idleAt.IsZero():
				idleAt = now // the first look sees it end
				return idle()
			default:
				return busy() // the second look meets one that never ends
			}
		}
	}

	cfg.ServerID++
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := One(ctx, cfg)
	end := time.Now()
	var ec *EarlierCleanupError
	if !errors.As(err, &ec) {
		t.Fatalf("One returned %v, want the ceiling failure of the second look", err)
	}
	mu.Lock()
	second := end.Sub(idleAt)
	mu.Unlock()
	if idleAt.IsZero() {
		t.Fatal("the first look never saw the earlier statement end")
	}
	// About 300ms were left; a fresh budget would wait the full 1.2s.
	if second > 800*time.Millisecond {
		t.Errorf("the look before the cleanup waited %s; only about %s of the %s ceiling was left",
			second, ceiling-900*time.Millisecond, ceiling)
	}
	if ec.Waited < ceiling || ec.Waited > ceiling+600*time.Millisecond {
		t.Errorf("reported wait %s, want the whole wait of the start, about %s", ec.Waited, ceiling)
	}
	t.Logf("second look %s, reported %s: %v", second.Round(time.Millisecond), ec.Waited.Round(time.Millisecond), err)
}
