//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A manual measurement, not a check: one PostgreSQL snapshot update of a
// table shaped like TPC-C's order_line, with ROWS rows in its file and
// EVENTS changes in the index, under the daemon's fold budgets, with a CPU
// and an allocation profile written to BINTRAIL_PGFOLD_PROFILE_DIR. Runs
// only when BINTRAIL_PGFOLD_PROFILE_ROWS is set.
func TestPGFoldProfile(t *testing.T) {
	rowsEnv := os.Getenv("BINTRAIL_PGFOLD_PROFILE_ROWS")
	if rowsEnv == "" {
		t.Skip("set BINTRAIL_PGFOLD_PROFILE_ROWS to run")
	}
	num := func(name string, def int64) int64 {
		if v := os.Getenv(name); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			return n
		}
		return def
	}
	nRows := num("BINTRAIL_PGFOLD_PROFILE_ROWS", 0)
	nEvents := num("BINTRAIL_PGFOLD_PROFILE_EVENTS", 1_000_000)
	maxTouched := num("BINTRAIL_PGFOLD_PROFILE_MAX_TOUCHED", 1_000_000)
	maxBytes := num("BINTRAIL_PGFOLD_PROFILE_MAX_BYTES", 1<<30)
	outDir := os.Getenv("BINTRAIL_PGFOLD_PROFILE_DIR")
	if outDir == "" {
		outDir = t.TempDir()
	}

	testutil.SkipIfNoMySQL(t)
	reconstruct.SetPGTableDeltas(t, true)
	ctx := context.Background()
	f := newPGFixture(t)
	db := f.db

	// order_line's shape, as HammerDB creates it on PostgreSQL.
	numericMod := int32((6<<16)|2) + 4
	rel := baseline.PGRelation{OID: 17000, Columns: []baseline.PGColumn{
		{Name: "ol_w_id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
		{Name: "ol_d_id", TypeOID: 21, TypeMod: -1, Type: "smallint", NotNull: true, Ordinal: 2},
		{Name: "ol_o_id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 3},
		{Name: "ol_number", TypeOID: 21, TypeMod: -1, Type: "smallint", NotNull: true, Ordinal: 4},
		{Name: "ol_i_id", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 5},
		{Name: "ol_delivery_d", TypeOID: 1114, TypeMod: -1, Type: "timestamp without time zone", Ordinal: 6},
		{Name: "ol_amount", TypeOID: 1700, TypeMod: numericMod, Type: "numeric(6,2)", Ordinal: 7},
		{Name: "ol_supply_w_id", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 8},
		{Name: "ol_quantity", TypeOID: 21, TypeMod: -1, Type: "smallint", Ordinal: 9},
		{Name: "ol_dist_info", TypeOID: 1042, TypeMod: 24 + 4, Type: "character(24)", Ordinal: 10},
	}, PrimaryKey: []string{"ol_w_id", "ol_d_id", "ol_o_id", "ol_number"}}
	names := make([]string, len(rel.Columns))
	for i, c := range rel.Columns {
		names[i] = c.Name
	}
	shape := &metadata.PGRelationSchema{OID: rel.OID, Schema: "public", Table: "order_line", SeenLSN: 0x300, SeenAt: f.base}
	for i, c := range rel.Columns {
		shape.Columns = append(shape.Columns, metadata.PGRelationColumn{Name: c.Name, Ordinal: i + 1,
			IsPK: i < 4, TypeOID: c.TypeOID, TypeMod: c.TypeMod})
	}
	if _, err := metadata.WritePGSnapshot(ctx, db, shape); err != nil {
		t.Fatal(err)
	}

	// The keys: w (1..), d 1..10, o 1..3000, n 1..10, in that order, the
	// file's rows; new orders take o past 3000.
	const perW = 10 * 3000 * 10
	key := func(i int64) (w, d, o, n int64) {
		w = i/perW + 1
		r := i % perW
		d = r/(3000*10) + 1
		r %= 3000 * 10
		o = r/10 + 1
		n = r%10 + 1
		return
	}
	row := func(w, d, o, n int64, delivered string) []string {
		return []string{
			strconv.FormatInt(w, 10), strconv.FormatInt(d, 10), strconv.FormatInt(o, 10), strconv.FormatInt(n, 10),
			strconv.FormatInt((o*7+n*13)%100000+1, 10), delivered,
			fmt.Sprintf("%d.%02d", (o*31+n)%9999, (o+n)%100), strconv.FormatInt(w, 10), "5",
			fmt.Sprintf("%-24s", fmt.Sprintf("dist-%d-%d-%d", w, d, o)),
		}
	}

	// The file, as a full read writes it: typed columns, its footer.
	root := t.TempDir()
	taken := f.at(10 * time.Minute)
	relEnc, err := rel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	typed := baseline.PGTypedColumns(rel)
	typedEnc, err := baseline.EncodePGTypedFor(rel.PrimaryKey, typed)
	if err != nil {
		t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeySnapshotTimestamp: taken.Format(time.RFC3339),
		baseline.MetaKeyLSN:               fmt.Sprint(0x500),
		baseline.MetaKeyPGRelation:        relEnc,
		baseline.MetaKeyRenderGUCs:        baseline.RenderGUCsPinned,
		baseline.MetaKeyLockMode:          baseline.LockStampPGRepeatableRead,
		baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
		baseline.MetaKeyPGDeltaSince:      taken.Add(-time.Minute).Format(time.RFC3339),
		baseline.MetaKeyPGTypedColumns:    typedEnc,
	}
	src := filepath.Join(root, reconstruct.SnapshotDirName(taken), "public", "order_line.parquet")
	t0 := time.Now()
	w, err := baseline.NewPGWriter(src, names, typed, baseline.WriterConfig{Compression: "zstd", RowGroupSize: 122880, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	nulls := make([]bool, len(names))
	for i := range nRows {
		a, b, c, d := key(i)
		if err := w.WriteRow(row(a, b, c, d, "2026-11-01 10:00:00"), nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	_ = os.Chtimes(src, old, old)
	t.Logf("file: %d rows in %s", nRows, time.Since(t0).Round(time.Millisecond))

	// The changes: half update a row of the file (a delivery), half insert
	// a new one (a new order), ten rows a transaction, each a key of its
	// own, spread over 40 minutes of the hour.
	t0 = time.Now()
	type ev struct {
		lsn         uint64
		ts          string
		typ         uint8
		pk          string
		changed     []byte
		before, aft []byte
	}
	mk := func(i int64) ev {
		lsn := uint64(0x1000 + i/10)
		ts := f.at(12*time.Minute + time.Duration(i)*40*time.Minute/time.Duration(max(nEvents, 1))).Format("2006-01-02 15:04:05")
		var a, b, c, d int64
		var typ uint8
		if i%2 == 0 {
			// an update of a row of the file, spread across it
			j := (i / 2 * 7919) % max(nRows, 1)
			a, b, c, d = key(j)
			typ = 2
		} else {
			j := i / 2
			a, b, c, d = j/(10*1_000_000)+1, (j/1_000_000)%10+1, 3001+(j%1_000_000)/10, j%10+1
			typ = 1
		}
		img := func(delivered string) []byte {
			vals := row(a, b, c, d, delivered)
			m := make(map[string]any, len(names))
			for k, n := range names {
				m[n] = vals[k]
			}
			if delivered == "" {
				m["ol_delivery_d"] = nil
			}
			out, _ := json.Marshal(m)
			return out
		}
		e := ev{lsn: lsn, ts: ts, typ: typ, pk: fmt.Sprintf("%d|%d|%d|%d", a, b, c, d)}
		if typ == 2 {
			e.before, e.aft = img("2026-11-01 10:00:00"), img("2026-12-01 11:22:33.123456")
			e.changed = []byte(`["ol_delivery_d"]`)
		} else {
			e.aft = img("")
		}
		return e
	}
	const batch = 1000
	workers := 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for wk := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for start := int64(wk) * batch; start < nEvents; start += int64(workers) * batch {
				end := min(start+batch, nEvents)
				var sb strings.Builder
				sb.WriteString(`INSERT INTO binlog_events (binlog_file, start_pos, end_pos, event_timestamp, gtid, schema_name, table_name, event_type, pk_values, changed_columns, row_before, row_after) VALUES `)
				args := make([]any, 0, (end-start)*11)
				for i := start; i < end; i++ {
					e := mk(i)
					if i > start {
						sb.WriteString(",")
					}
					sb.WriteString("(?,?,?,?,NULL,'public','order_line',?,?,?,?,?)")
					var ch, bf any
					if e.changed != nil {
						ch = e.changed
					}
					if e.before != nil {
						bf = e.before
					}
					args = append(args, lsnString(e.lsn), e.lsn, e.lsn, e.ts, e.typ, e.pk, ch, bf, e.aft)
				}
				if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	last := uint64(0x1000 + (nEvents-1)/10)
	f.checkpoint(last)
	t.Logf("index: %d events in %s", nEvents, time.Since(t0).Round(time.Millisecond))

	// The update, profiled.
	logPath := filepath.Join(outDir, "update.log")
	lf, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	prevLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(lf, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLog) })

	cpu, err := os.Create(filepath.Join(outDir, "cpu.pprof"))
	if err != nil {
		t.Fatal(err)
	}
	runtime.MemProfileRate = 64 * 1024
	runtime.GC()
	if err := pprof.StartCPUProfile(cpu); err != nil {
		t.Fatal(err)
	}
	// The update's peak memory: the Go heap in use, and the process's
	// resident memory, which counts the engine's too.
	var peakHeap, peakRSS uint64
	stopSample := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			peakHeap = max(peakHeap, m.HeapInuse)
			if b, err := os.ReadFile("/proc/self/status"); err == nil {
				for _, l := range strings.Split(string(b), "\n") {
					if v, ok := strings.CutPrefix(l, "VmRSS:"); ok {
						kb, _ := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
						peakRSS = max(peakRSS, kb<<10)
					}
				}
			}
			select {
			case <-stopSample:
				return
			case <-tick.C:
			}
		}
	}()
	at := f.at(55 * time.Minute)
	t0 = time.Now()
	reps, err := reconstruct.ReconstructTables(ctx, reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: root, Tables: []string{"public.order_line"}, At: at, OutputDir: root,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1,
		ChainStartFloor: f.base, MaxTouchedRows: maxTouched, MaxChangeBytes: maxBytes,
	})
	took := time.Since(t0)
	close(stopSample)
	<-sampled
	t.Logf("peak during the update: Go heap in use %d MiB, process resident %d MiB, GOMAXPROCS %d", peakHeap>>20, peakRSS>>20, runtime.GOMAXPROCS(0))
	pprof.StopCPUProfile()
	cpu.Close()
	if hf, herr := os.Create(filepath.Join(outDir, "allocs.pprof")); herr == nil {
		_ = pprof.Lookup("allocs").WriteTo(hf, 0)
		hf.Close()
	}
	if err != nil {
		t.Fatalf("the update: %v", err)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("update: %s; heap in use after %d MiB, total allocated %d MiB, GC runs %d", took.Round(time.Millisecond),
		ms.HeapInuse>>20, ms.TotalAlloc>>20, ms.NumGC)
	for _, r := range reps {
		t.Logf("report: %s.%s files=%v fetch=%s fold=%s rows=%d", r.Schema, r.Table, r.Files, r.FetchDuration, r.FoldDuration, r.RowsWritten)
	}

	// What the copy holds, as one digest every way of writing it must give.
	dst := filepath.Join(root, reconstruct.SnapshotDirName(at), "public", "order_line.parquet")
	var dead, rowsF []string
	for seq := 0; ; seq++ {
		d, r, _ := pgdelta.Paths(dst, seq)
		if _, err := os.Stat(r); err != nil {
			break
		}
		dead, rowsF = append(dead, d), append(rowsF, r)
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	cols := make([]string, len(names))
	for i, n := range names {
		cols[i] = "coalesce(CAST(" + n + " AS VARCHAR), '<null>')"
	}
	var count int64
	var digest string
	q := "SELECT count(*), md5(string_agg(" + strings.Join(cols, " || '|' || ") + ", ',' ORDER BY ol_w_id::BIGINT, ol_d_id::BIGINT, ol_o_id::BIGINT, ol_number::BIGINT)) FROM (" +
		pgdelta.TextStateSQL(dst, dead, rowsF) + ")"
	if err := duck.QueryRow(q).Scan(&count, &digest); err != nil {
		t.Fatalf("digest: %v", err)
	}
	t.Logf("copy: %d rows, %d pairs, digest %s", count, len(rowsF), digest)
}
