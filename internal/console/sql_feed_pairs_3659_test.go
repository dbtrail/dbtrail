package console

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3659: on a router that reads its copies from the port feed, a statement
// over two tables with changes waiting is weighed by their whole chains
// until their resolved pairs are there, and by nothing once they are, as on
// the router that reads the state folder. The pairs are written with the
// same function the router's pass calls (reconstruct.ResolveTableDelta).

// realChain puts a chain of two real pairs beside table in schemaDir.
func realChain(t *testing.T, schemaDir, table string) string {
	t.Helper()
	base := filepath.Join(schemaDir, table+".parquet")
	cols, err := baseline.ParseSchemaText("CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n")
	if err != nil {
		t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeyBinlogFile: "b.1", baseline.MetaKeyBinlogPos: "9",
		baseline.MetaKeyDeltaChainStart: "2026-04-30T03:00:00Z",
		baseline.MetaKeyDeltaBaseAnchor: "b.1:1", baseline.MetaKeyDeltaBaseSize: "1",
	}
	for seq, rows := range [][][3]string{{{"1", "shipped", "u"}, {"4", "new", "u"}}, {{"1", "returned", "u"}, {"5", "new", "u"}}} {
		err := baseline.WriteTableDeltaPair(base, seq, cols, md, nil, func(emit func([]string, []bool) error) error {
			for _, r := range rows {
				if err := emit([]string{r[0], r[1], r[0], r[2]}, []bool{false, false, false, false}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return base
}

func TestFeedCopyPairs_bringTheStatementBackToTheNewestCopy_3659(t *testing.T) {
	mirror := t.TempDir()
	schemaDir := writeTableSnapshot(t, mirror, sqlSnapshotDirName, "orders", "a", "b", "c")
	writeTableSnapshot(t, mirror, sqlSnapshotDirName, "items", "a", "b", "c")
	bases := []string{realChain(t, schemaDir, "orders"), realChain(t, schemaDir, "items")}
	if err := baseline.WriteSuccessMarker(filepath.Dir(schemaDir)); err != nil {
		t.Fatal(err)
	}
	f := newFeedOnlyFixture(t, &fakeSQLRunner{}, mirror)
	weigh := func() sqlHeavyChain {
		t.Helper()
		in, err := f.s.buildViewsInput(t.Context(), f.s.cm.boot, viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true})
		if err != nil || in.BaselineSource != mirror {
			t.Fatalf("views input: %q %v", in.BaselineSource, err)
		}
		views.MarkResolvedTableDeltas(in.Baselines)
		var total int64
		for _, b := range in.Baselines {
			n, _ := sqlTableUnmergedBytes(b, sqlFileSize)
			total += n
		}
		// The line just under the two chains together, over each alone.
		return sqlChainTooHeavy(in.Baselines, total-1, sqlFileSize)
	}
	without := weigh()
	t.Logf("without pairs: the two tables weigh %d bytes of changes, over the line: answered from an earlier copy or by the source", without.Total)
	if without.Total == 0 || without.WithChanges != 2 {
		t.Fatalf("without pairs: %+v, want both tables weighed", without)
	}
	for _, base := range bases {
		chain, err := baseline.ListTableDelta(context.Background(), base)
		if err != nil || chain == nil {
			t.Fatal(err)
		}
		if done, _, err := reconstruct.ResolveTableDelta(context.Background(), base, chain, ""); err != nil || !done {
			t.Fatalf("resolve %s: %v %v", base, done, err)
		}
	}
	if with := weigh(); with.Total != 0 {
		t.Fatalf("with the pairs: %+v, want nothing weighed: the newest copy answers", with)
	}
	t.Logf("with pairs: 0 bytes weighed: the newest copy answers")
	// A pair of the wrong snapshot is not used: the same pairs under another
	// snapshot's name weigh as no pairs.
	moved := filepath.Join(mirror, baseline.ResolvedDirName, "2026-04-30T02-00-00Z")
	if err := os.Rename(filepath.Join(mirror, baseline.ResolvedDirName, sqlSnapshotDirName), moved); err != nil {
		t.Fatal(err)
	}
	if again := weigh(); again.Total != without.Total {
		t.Fatalf("pairs under another snapshot's name were used: %+v", again)
	}
}
