//go:build integration

package pgstreamrun

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// #3538: the loop's health poll is what writes the warning. The readings go
// extended, a failed reading, extended again, then reserved: one warning (the
// failed reading in between is not a recovery, so the second extended is
// inside the window) and one line saying the slot is back.
func TestStreamLoopPG_SlotWALWarning_3538(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	indexDB, _ := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, indexDB, 4, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	extended := pgcapture.HealthSnapshot{Slot: slotAt("extended", 12*gib, 3*gib)}
	readings := []func() (pgcapture.HealthSnapshot, error){
		func() (pgcapture.HealthSnapshot, error) { return extended, nil },
		func() (pgcapture.HealthSnapshot, error) {
			return pgcapture.HealthSnapshot{}, errors.New("connection refused")
		},
		func() (pgcapture.HealthSnapshot, error) { return extended, nil },
		func() (pgcapture.HealthSnapshot, error) {
			return pgcapture.HealthSnapshot{Slot: slotAt("reserved", gib, 40*gib)}, nil
		},
	}
	var calls atomic.Int32
	probe := func(context.Context) (pgcapture.HealthSnapshot, error) {
		i := int(calls.Add(1)) - 1
		return readings[min(i, len(readings)-1)]()
	}
	var out lockedBuffer
	logger := slog.New(slog.NewTextHandler(&out, nil))
	state := &pgStreamState{serverID: 88, slotName: "bintrail_a"}
	done := make(chan error, 1)
	go func() {
		done <- streamLoopPG(ctx, make(chan event.Event), indexer.New(indexDB, 100), indexDB, nil, time.Hour, probe, 15*time.Millisecond, state, logger, nil)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < int32(len(readings)+2) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	log := out.String()
	warn, back := 0, 0
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "wal_status=extended") {
			warn++
			for _, want := range []string{"slot=bintrail_a", `retained_wal="12.0 GiB"`, `left_before_limit="3.0 GiB"`} {
				if !strings.Contains(line, want) {
					t.Errorf("%q missing from %s", want, line)
				}
			}
		}
		if strings.Contains(line, "level=INFO") && strings.Contains(line, "wal_status=reserved") {
			back++
		}
	}
	if warn != 1 || back != 1 {
		t.Errorf("%d warnings and %d lines back to reserved, want 1 and 1:\n%s", warn, back, log)
	}
}
