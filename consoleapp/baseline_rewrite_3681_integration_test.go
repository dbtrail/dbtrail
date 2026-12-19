//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3681, step 4b, end to end over a real index and the real fold: with the
// flag on, the job stages a table whose chain is due, a refresh that runs
// while it stages is neither refused nor held, and the refresh after takes
// the stage (TableReport.DeltaStagedAdopted), publishing the same table an
// in-line rewrite publishes.

const rewriteOrdersCreateSQL = "CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `status` varchar(32) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB;\n"

func rewriteSeedBaseline(t *testing.T, root string, at time.Time) {
	t.Helper()
	snapDir := filepath.Join(root, reconstruct.SnapshotDirName(at))
	cols, err := baseline.ParseSchemaText(rewriteOrdersCreateSQL)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, "shop", "orders.parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL: rewriteOrdersCreateSQL,
			baseline.MetaKeyBinlogFile:     "binlog.000001",
			baseline.MetaKeyBinlogPos:      "4",
			"bintrail.snapshot_timestamp":  at.UTC().Format(time.RFC3339),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "new"}, {"2", "paid"}, {"3", "shipped"}} {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(snapDir); err != nil {
		t.Fatal(err)
	}
}

// rewriteOrdersState reads the table at its newest snapshot the way the views
// do: the file with its chain applied.
func rewriteOrdersState(t *testing.T, root string, at time.Time) []string {
	t.Helper()
	base, _, _, err := reconstruct.FindBaseline(context.Background(), root, "shop", "orders", at)
	if err != nil {
		t.Fatal(err)
	}
	posdel, upserts := baseline.TableDeltaGlobs(base)
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer ddb.Close()
	rows, err := ddb.Query("SELECT id, status FROM (" + baseline.TableDeltaStateSQL("'"+base+"'", "'"+posdel+"'", "'"+upserts+"'", base, "") + ")")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id int32
		var status sql.NullString
		if err := rows.Scan(&id, &status); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%d=%s", id, status.String))
	}
	sort.Strings(out)
	return out
}

func TestIntegrationRewriteJob_stagesAndTheNextRefreshAdopts_3681(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	db, dbName := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	dsn := testutil.BaseDSN() + "/" + dbName
	h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	at := func(m int) time.Time { return h0.Add(time.Duration(m) * time.Minute) }
	ts := h0.Format("2006-01-02 15:04:05")
	testutil.InsertSnapshot(t, db, 1, ts, "shop", "orders", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, ts, "shop", "orders", "status", 2, "", "varchar", "YES")
	ev := func(start uint64, a time.Time, evType uint8, pk, after string) {
		var afterJSON, before []byte
		if after != "" {
			afterJSON = []byte(after)
		}
		if evType == 3 {
			before = []byte(`{"id":` + pk + `,"status":"gone"}`)
		}
		testutil.InsertEvent(t, db, "binlog.000001", start, start+100, a.Format("2006-01-02 15:04:05"),
			nil, "shop", "orders", evType, pk, nil, before, afterJSON)
	}
	// root is the daemon's folder; ref folds the same events with no job and
	// rewrites the table in line at the end.
	root, ref := t.TempDir(), t.TempDir()
	rewriteSeedBaseline(t, root, h0)
	rewriteSeedBaseline(t, ref, h0)

	prevMin, prevFold, prevStage := reconstruct.RewriteMinBase, foldTables, stageRewrite
	t.Cleanup(func() { reconstruct.RewriteMinBase, foldTables, stageRewrite = prevMin, prevFold, prevStage })
	reconstruct.RewriteMinBase = 1
	var repMu sync.Mutex
	var lastReports []*reconstruct.TableReport
	foldTables = func(ctx context.Context, cfg reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		reps, failures, err := prevFold(ctx, cfg)
		repMu.Lock()
		lastReports = reps
		repMu.Unlock()
		return reps, failures, err
	}

	sup := newBaselineSupervisor(ctx, t.TempDir(), baseline.DefaultLockMode)
	sup.gate = newHeavyGate()
	sup.tableDeltas, sup.rewriteJob = true, true
	// The job's line: any upserts make the chain due. The refresh folds with
	// no upserts line, so its own size rules never end the chain here.
	line := func() int64 { return 2 }
	sup.sqlChainLine.Store(&line)
	const interval = 15 * time.Minute
	req := refreshRequest{ServerID: "s", ServerName: "s", IndexDSN: dsn, BaselineDir: root, TableDeltas: true}
	refresh := func(dir string, a time.Time, staged bool, maxUpserts int64) *reconstruct.TableReport {
		t.Helper()
		r := req
		r.BaselineDir, r.MaxChainUpserts = dir, maxUpserts
		if staged {
			r.StagedRoot, r.RewriteMaxLag = sup.rewriteStaging(r, interval)
			if r.StagedRoot == "" {
				t.Fatal("no staged root with the flag on")
			}
		}
		tables, refused, _, err := sup.foldSnapshot(r, a, []string{"shop.orders"})
		if err != nil || tables != 1 || refused != 0 {
			t.Fatalf("refresh of %s at %s: %d tables, %d refused, %v", dir, a.Format(time.RFC3339), tables, refused, err)
		}
		repMu.Lock()
		defer repMu.Unlock()
		if len(lastReports) != 1 {
			t.Fatalf("%d reports", len(lastReports))
		}
		return lastReports[0]
	}
	both := func(a time.Time) {
		refresh(root, a, true, 0)
		refresh(ref, a, false, 0)
	}

	ev(100, at(5), 2, "1", `{"id":1,"status":"A"}`)
	both(at(10))
	ev(200, at(15), 3, "2", "")
	both(at(20))

	// The job, with its stage held until the refresh below has run.
	entered, release := make(chan struct{}, 1), make(chan struct{})
	stageRewrite = func(ctx context.Context, plan *reconstruct.RewritePlan, cfg reconstruct.StageConfig) (string, error) {
		entered <- struct{}{}
		<-release
		return prevStage(ctx, plan, cfg)
	}
	// The bound a cycle at this interval records for the job (the folds
	// above are driven without runRefresh, which records it).
	lag, _ := rewriteMaxLagFor(interval)
	jobReq := req
	jobReq.rewriteOut = &rewriteCycle{lag: lag}
	sup.maybeRewrite(jobReq)
	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		t.Fatal("the job did not start a stage")
	}
	// A refresh while the job holds the check lane: it folds, it is not
	// refused, and there is no stage yet to take.
	ev(300, at(25), 1, "4", `{"id":4,"status":"D"}`)
	done := make(chan *reconstruct.TableReport, 1)
	go func() { done <- refresh(root, at(30), true, 0) }()
	select {
	case rep := <-done:
		if rep.DeltaStagedAdopted != "" {
			t.Fatalf("adopted %s before the stage was finished", rep.DeltaStagedAdopted)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("a refresh was held while the job staged")
	}
	refresh(ref, at(30), false, 0)
	close(release)
	sup.postRefresh.Wait()

	stages, err := os.ReadDir(filepath.Join(rewriteDirFor(root), "shop", "orders"))
	if err != nil || len(stages) != 1 {
		t.Fatalf("staging directory: %v, %v", stages, err)
	}
	stage := filepath.Join(rewriteDirFor(root), "shop", "orders", stages[0].Name())
	if _, err := os.Stat(filepath.Join(stage, baseline.SuccessMarker)); err != nil {
		t.Fatalf("the stage is not finished: %v", err)
	}

	ev(400, at(31), 2, "1", `{"id":1,"status":"A2"}`)
	// The adopting refresh is the daemon's own cycle (runRefresh): its sweep
	// keeps the finished stage, it hands the fold the staged root, and its
	// published line says what it took. Its own size line is set out of reach,
	// so only the stage can end the chain.
	big := func() int64 { return 1 << 40 }
	sup.sqlChainLine.Store(&big)
	stubLiveFloor(t, h0.Add(-48*time.Hour), true)
	logs := captureSlogFor(t)
	sup.mu.Lock()
	sup.refreshes["s"] = &console.BaselineStatus{State: "running"}
	sup.mu.Unlock()
	sup.runRefresh(req, at(32), interval)
	if st := sup.RefreshStatus("s"); st.State != "succeeded" {
		t.Fatalf("the adopting refresh: %+v", st)
	}
	repMu.Lock()
	rep := lastReports[0]
	repMu.Unlock()
	if rep.DeltaStagedAdopted != stage {
		t.Fatalf("the refresh after the job took %q, want the stage %s", rep.DeltaStagedAdopted, stage)
	}
	var published string
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "baseline refresh: published") {
			published = l
		}
	}
	t.Logf("published line: %s", published)
	if !strings.Contains(published, "staged_rewrites_taken=1") {
		t.Errorf("the published line does not say the stage was taken: %q", published)
	}
	// The reference rewrites the table in line (an upserts line of one
	// byte), as a refresh without the job does.
	refresh(ref, at(32), false, 1)
	want := []string{"1=A2", "3=shipped", "4=D"}
	got, gotRef := rewriteOrdersState(t, root, at(32)), rewriteOrdersState(t, ref, at(32))
	if strings.Join(got, ",") != strings.Join(want, ",") || strings.Join(gotRef, ",") != strings.Join(want, ",") {
		t.Fatalf("after the adoption the table holds %v, the in-line rewrite %v, want %v", got, gotRef, want)
	}
}
