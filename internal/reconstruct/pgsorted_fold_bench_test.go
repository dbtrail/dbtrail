//go:build unix

package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// TestPGSortedCopyCostBench measures writing a table again in full with the
// rows of its file mixed up (#3392): the fold of a pair by the engine, or
// the merge's last step, with PGSortedCopyEnv as the environment has it. It
// makes the base once in BINTRAIL_PG_SORT_BENCH_DIR (20,000,000 rows by
// default) and prints the time, the peak resident memory of the process, the
// file's size and the most its temporary folder held. Run once per way: the
// peak is the process's.
func TestPGSortedCopyCostBench(t *testing.T) {
	dir := os.Getenv("BINTRAIL_PG_SORT_BENCH_DIR")
	if dir == "" {
		t.Skip("set BINTRAIL_PG_SORT_BENCH_DIR to measure")
	}
	env := func(name, def string) string {
		if v := os.Getenv(name); v != "" {
			return v
		}
		return def
	}
	rowsN, _ := strconv.Atoi(env("BINTRAIL_PG_SORT_BENCH_ROWS", "20000000"))
	threads, _ := strconv.Atoi(env("BINTRAIL_PG_SORT_BENCH_THREADS", "2"))
	way := env("BINTRAIL_PG_SORT_BENCH_WAY", "fold")
	tuning := duckdbutil.Tuning{Threads: threads, MemoryLimit: env("BINTRAIL_PG_SORT_BENCH_MEMORY", "4GB")}
	rel := baseline.PGRelation{OID: 33925, PrimaryKey: []string{"ol_w_id", "ol_d_id", "ol_o_id", "ol_number"}, Columns: []baseline.PGColumn{
		{Name: "ol_o_id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
		{Name: "ol_d_id", TypeOID: 21, TypeMod: -1, Type: "smallint", NotNull: true, Ordinal: 2},
		{Name: "ol_w_id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 3},
		{Name: "ol_number", TypeOID: 21, TypeMod: -1, Type: "smallint", NotNull: true, Ordinal: 4},
		{Name: "ol_i_id", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 5},
		{Name: "ol_delivery_d", TypeOID: 1114, TypeMod: -1, Type: "timestamp without time zone", Ordinal: 6},
		{Name: "ol_amount", TypeOID: 1700, TypeMod: (6<<16 | 2) + 4, Type: "numeric(6,2)", Ordinal: 7},
		{Name: "ol_supply_w_id", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 8},
		{Name: "ol_quantity", TypeOID: 21, TypeMod: -1, Type: "smallint", Ordinal: 9},
		{Name: "ol_dist_info", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 10},
	}}
	ctx := context.Background()
	typed := filepath.Join(dir, fmt.Sprintf("base-%d.parquet", rowsN))
	text := filepath.Join(dir, fmt.Sprintf("text-%d.parquet", rowsN))
	if _, err := os.Stat(typed); err != nil {
		duck, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		applyDuckDBTuning(ctx, duck, duckdbutil.Tuning{Threads: 4, MemoryLimit: "5GB"})
		md := relFooter(t, rel)
		state := fmt.Sprintf(`SELECT o::VARCHAR ol_o_id, d::VARCHAR ol_d_id, w::VARCHAR ol_w_id, n::VARCHAR ol_number, (hash(w,d,o,n)%%100000+1)::VARCHAR ol_i_id,
 (TIMESTAMP '2026-11-18 00:00:00' + to_seconds(hash(w,d,o)%%600000))::VARCHAR ol_delivery_d, ((hash(o,w,n)%%999999)/100.0)::DECIMAL(6,2)::VARCHAR ol_amount,
 w::VARCHAR ol_supply_w_id, '5' ol_quantity, substr(md5((w*1000003+d*10007+o*13+n)::VARCHAR),1,24) ol_dist_info
 FROM (SELECT i//100000+1 w, i//10000%%10+1 d, i//10%%1000+1 o, i%%10+1 n FROM range(%d) r(i)) ORDER BY hash(w,d,o,n)`, rowsN)
		for path, sel := range map[string]string{typed: pgTypedFoldSQL(state, baseline.PGTypedColumns(rel)), text: state} {
			m, opts := md, ""
			if path == typed {
				if m, err = withPGTyped(md, baseline.PGTypedColumns(rel)); err != nil {
					t.Fatal(err)
				}
				opts = pgTypedParquetOptions
			}
			if _, err := duck.ExecContext(ctx, fmt.Sprintf("COPY (SELECT * FROM (%s)) TO %s (FORMAT PARQUET, COMPRESSION 'zstd'%s%s)", sel, pgSQLLit(path), opts, pgKVMetadata(m))); err != nil {
				t.Fatal(err)
			}
		}
		duck.Close()
		fmt.Println("bench: bases made; run again to measure")
		return
	}
	work, err := os.MkdirTemp(dir, "work-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(work)
	stop, peak := make(chan struct{}), make(chan int64)
	go func() {
		var most int64
		for {
			var n int64
			filepath.WalkDir(duckdbutil.ScratchDir(), func(_ string, e fs.DirEntry, err error) error {
				if err == nil && !e.IsDir() {
					if fi, err := e.Info(); err == nil {
						if st, ok := fi.Sys().(*syscall.Stat_t); ok {
							n += st.Blocks * 512
						}
					}
				}
				return nil
			})
			most = max(most, n)
			select {
			case <-stop:
				peak <- most
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	out := filepath.Join(work, "public", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		t.Fatal(err)
	}
	var took time.Duration
	var why string
	switch way {
	case "fold":
		duck, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		applyDuckDBTuning(ctx, duck, tuning)
		key := keyInTable(rel)
		got, err := duck.Query("SELECT " + strings.Join(key, ", ") + " FROM read_parquet(" + pgSQLLit(typed) + ") LIMIT 20000")
		if err != nil {
			t.Fatal(err)
		}
		var put [][]string
		for got.Next() {
			r := make([]string, len(rel.Columns))
			if err := got.Scan(&r[0], &r[1], &r[2], &r[3]); err != nil {
				t.Fatal(err)
			}
			copy(r[4:], []string{"7", "2026-12-01 00:00:00", "1.50", "1", "5", "changed"})
			put = append(put, r)
		}
		got.Close()
		base := filepath.Join(work, "base.parquet")
		if err := os.Link(typed, base); err != nil {
			t.Fatal(err)
		}
		dead, news := writeRelPair(t, duck, base, rel, 0, put, nil)
		fctx, note := withPGTypedFallbackNote(ctx)
		at := time.Now()
		folded, n, err := pgFoldPairIntoFile(fctx, duck, base, []string{dead}, []string{news}, pgKeyCheck{"public", "orders", key}, out, relFooter(t, rel))
		took = time.Since(at)
		if err != nil || n != int64(rowsN) {
			t.Fatal(n, err)
		}
		out, why = folded, note.unsorted()+note.String()
		duck.Close()
	case "merge":
		// A link: the file written again takes the name, and the base stays.
		if err := os.Link(text, out); err != nil {
			t.Fatal(err)
		}
		at := time.Now()
		ok, unsorted, err := pgRetypeFile(ctx, out, relFooter(t, rel)[baseline.MetaKeyPGRelation], tuning)
		took = time.Since(at)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		why = unsorted
	}
	close(stop)
	spilled := <-peak
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatal(err)
	}
	duck := openDuck(t)
	may, all := groupsHolding(t, duck, out, "ol_w_id", rowsN/200000)
	fmt.Printf("bench: %s sorted=%q threads=%d memory=%s rows=%d: %.1f s, peak rss %d MiB, file %d MB (from %d), spill %d MB, row groups that may hold one warehouse %d of %d %s\n",
		way, os.Getenv(PGSortedCopyEnv), threads, tuning.MemoryLimit, rowsN, took.Seconds(), ru.Maxrss/1024, pgFilesSize(out)/1e6, pgFilesSize(typed)/1e6, spilled/1e6, may, all, why)
}
