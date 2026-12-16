package consoleapp

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A measure, not a check: run with BINTRAIL_MEASURE_RESOLVE=1 under
// /usr/bin/time -v to read the peak memory of one merge with the router's
// budget (feedResolveTuning). Rows: BINTRAIL_MEASURE_ROWS (2,000,000), a
// tenth of them changed in each of two pairs.
func TestResolveCopy_measure_3659(t *testing.T) {
	if os.Getenv("BINTRAIL_MEASURE_RESOLVE") != "1" {
		t.Skip("a measure; set BINTRAIL_MEASURE_RESOLVE=1")
	}
	n := 2_000_000
	if v, err := strconv.Atoi(os.Getenv("BINTRAIL_MEASURE_ROWS")); err == nil && v > 0 {
		n = v
	}
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	snap := filepath.Join(dir, reconstruct.SnapshotDirName(feedT0))
	base := filepath.Join(snap, "shop", "orders.parquet")
	cols, _ := baseline.ParseSchemaText(ordersDDL)
	w, err := baseline.NewWriter(base, cols, baseline.WriterConfig{Compression: "zstd", RowGroupSize: 100_000})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if err := w.WriteRow([]string{strconv.Itoa(i), "status-" + strconv.Itoa(i%97)}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeyBinlogFile: "b.1", baseline.MetaKeyBinlogPos: "9",
		baseline.MetaKeyDeltaChainStart: "2026-04-30T03:00:00Z",
		baseline.MetaKeyDeltaBaseAnchor: "b.1:1", baseline.MetaKeyDeltaBaseSize: "1",
	}
	for seq := range 2 {
		var dead []int64
		for i := seq; i < n; i += 10 {
			dead = append(dead, int64(i))
		}
		err := baseline.WriteTableDeltaPair(base, seq, cols, md, dead, func(emit func([]string, []bool) error) error {
			for i := seq; i < n; i += 10 {
				k := strconv.Itoa(i)
				if err := emit([]string{k, "changed-" + strconv.Itoa(seq), k, "u"}, []bool{false, false, false, false}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	baselineintegrity.WriteManifest(snap)
	baseline.WriteSuccessMarker(snap)
	var chainBytes int64
	c, _ := baseline.ListTableDelta(context.Background(), base)
	for _, p := range c.Paths() {
		fi, _ := os.Stat(p)
		chainBytes += fi.Size()
	}
	start := time.Now()
	ft.f.resolveCopy(context.Background(), "a1", dir)
	if _, ok := baseline.FindResolvedTableDelta(base, c.Files); !ok {
		t.Fatal("no pair")
	}
	t.Logf("MEASURE rows=%d chain_bytes=%d merge_took=%s budget=%+v", n, chainBytes, time.Since(start).Round(time.Millisecond), feedResolveTuning)
}
