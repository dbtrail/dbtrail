//go:build integration

package consoleapp

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

func dirSize(dir string) int64 {
	var n int64
	filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			n += info.Size()
		}
		return nil
	})
	return n
}

func TestMeasureFullRead_3822(t *testing.T) {
	schema := os.Getenv("MEASURE_SCHEMA")
	if schema == "" {
		t.Skip("MEASURE_SCHEMA not set")
	}
	oldOn, oldRun := upConsoleBaselineEarlyConvert, runMydumperFunc
	t.Cleanup(func() { upConsoleBaselineEarlyConvert, runMydumperFunc = oldOn, oldRun })
	upConsoleBaselineEarlyConvert = os.Getenv("MEASURE_EARLY") == "1"
	var dump time.Duration
	runMydumperFunc = func(ctx context.Context, dsn string, ssl config.SSL, schemas []string, dir string, lm baseline.LockMode, src lockModeSource) error {
		s := time.Now()
		err := oldRun(ctx, dsn, ssl, schemas, dir, lm, src)
		dump = time.Since(s)
		return err
	}
	staging, local := t.TempDir(), t.TempDir()
	var peakDump, peakSnap, peakBoth atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
			d, s := dirSize(staging), dirSize(local)
			if d > peakDump.Load() {
				peakDump.Store(d)
			}
			if s > peakSnap.Load() {
				peakSnap.Store(s)
			}
			if d+s > peakBoth.Load() {
				peakBoth.Store(d + s)
			}
		}
	}()
	s := newBaselineSupervisor(context.Background(), staging, baseline.LockModeFTWRL)
	s.jobs["s1"] = &console.BaselineStatus{State: "running"}
	req := console.BaselineRequest{ServerID: "s1", ServerName: "m", SourceDSN: testutil.BaseDSN() + "/", Schemas: []string{schema}, LocalDir: local}
	start := time.Now()
	out, err := s.execute(req)
	total := time.Since(start)
	close(stop)
	<-done
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	const mb = 1 << 20
	t.Logf("RESULT early=%v total=%.1fs dump=%.1fs rows=%d tables=%d peak_dump=%dMB peak_snapshot=%dMB peak_both=%dMB final_snapshot=%dMB",
		upConsoleBaselineEarlyConvert, total.Seconds(), dump.Seconds(), out.stats.RowsWritten, out.stats.TablesProcessed,
		peakDump.Load()/mb, peakSnap.Load()/mb, peakBoth.Load()/mb, dirSize(local)/mb)
}
