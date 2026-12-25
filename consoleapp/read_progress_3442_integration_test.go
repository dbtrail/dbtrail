//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// recordProgress measures every millisecond and keeps every line written.
func recordProgress(t *testing.T) func() []console.ReadProgress {
	t.Helper()
	oldEvery := readProgressEvery
	readProgressEvery = time.Millisecond
	var mu sync.Mutex
	var seen []console.ReadProgress
	testHookReadProgressWrite = func(p *console.ReadProgress) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, *p)
	}
	t.Cleanup(func() { readProgressEvery, testHookReadProgressWrite = oldEvery, nil })
	return func() []console.ReadProgress {
		mu.Lock()
		defer mu.Unlock()
		return append([]console.ReadProgress(nil), seen...)
	}
}

// logSteps logs the last line of each step, as the commands print it.
func logSteps(t *testing.T, seen []console.ReadProgress) map[string][]console.ReadProgress {
	t.Helper()
	by := map[string][]console.ReadProgress{}
	for _, p := range seen {
		by[p.Step] = append(by[p.Step], p)
	}
	for _, step := range []string{console.ReadStepDump, console.ReadStepWrite, console.ReadStepCopy} {
		if n := len(by[step]); n > 0 {
			t.Logf("%s: %d measurements, the last: still reading: %s", step, n, by[step][n-1].Line)
		}
	}
	return by
}

// #3442 through the real full read: the disk check's estimate, mydumper's
// folder, and the copy written from it, each wired to the progress line.
func TestIntegrationReadProgressMySQL_3442(t *testing.T) {
	if _, err := exec.LookPath("mydumper"); err != nil {
		if os.Getenv(requireMydumperEnv) == "1" {
			t.Fatalf("%s=1 and mydumper is not on PATH", requireMydumperEnv)
		}
		t.Skip("mydumper is not on PATH")
	}
	db, name := testutil.CreateTestDB(t)
	stmts := []string{"CREATE TABLE big (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(255))",
		"INSERT INTO big (v) SELECT REPEAT('x', 200) FROM information_schema.COLUMNS a, information_schema.COLUMNS b LIMIT 300000"}
	for _, n := range []string{"a", "b", "c", "d"} {
		stmts = append(stmts, "CREATE TABLE small_"+n+" (id INT PRIMARY KEY, v VARCHAR(20))",
			"INSERT INTO small_"+n+" VALUES (1,'one'),(2,'two')")
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	oldCompress := upConsoleBaselineDumpCompress
	t.Cleanup(func() { upConsoleBaselineDumpCompress = oldCompress })
	for _, compress := range []bool{false, true} {
		t.Run(fmt.Sprintf("compress=%v", compress), func(t *testing.T) {
			if _, err := exec.LookPath("zstd"); compress && err != nil {
				if os.Getenv(requireMydumperEnv) == "1" {
					t.Fatalf("%s=1 and zstd is not on PATH: the compressed dump (#3821) would go untested", requireMydumperEnv)
				}
				t.Skip("zstd is not on PATH")
			}
			upConsoleBaselineDumpCompress = compress
			seen := recordProgress(t)
			s := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.LockModeFTWRL)
			s.jobs["s1"] = &console.BaselineStatus{State: "running"}
			req := console.BaselineRequest{ServerID: "s1", ServerName: "shop-db", SourceDSN: testutil.BaseDSN() + "/", Schemas: []string{name}, LocalDir: t.TempDir()}
			tr := s.startReadProgress(req)
			out, err := s.execute(req)
			tr.stop()
			if err != nil {
				t.Fatalf("first copy: %v", err)
			}
			if out.stats.TablesProcessed != 5 {
				t.Fatalf("tables written %d, want 5", out.stats.TablesProcessed)
			}
			by := logSteps(t, seen())
			if len(by[console.ReadStepDump]) == 0 || len(by[console.ReadStepWrite]) == 0 {
				t.Fatalf("steps seen: dump %d, write %d: want both", len(by[console.ReadStepDump]), len(by[console.ReadStepWrite]))
			}
			if first, last := by[console.ReadStepDump][0], by[console.ReadStepWrite][len(by[console.ReadStepWrite])-1]; first.Line == "" || last.Line == "" {
				t.Fatal("a line with no words")
			}
			// The dump step comes before the write step, never after it.
			lastDump, firstWrite := -1, -1
			for i, p := range seen() {
				switch p.Step {
				case console.ReadStepDump:
					lastDump = i
				case console.ReadStepWrite:
					if firstWrite < 0 {
						firstWrite = i
					}
				}
			}
			if lastDump > firstWrite {
				t.Errorf("a dump measurement after the copy started being written")
			}
			grew, counted, sawCompressed := false, false, false
			for _, p := range seen() {
				if p.Tables != 5 || p.TablesDone > p.Tables {
					t.Fatalf("tables %d done %d, want 5 from the estimate and never more done: %+v", p.Tables, p.TablesDone, p)
				}
				switch p.Step {
				case console.ReadStepDump:
					if p.TablesDone != 0 {
						t.Fatalf("dump step: %+v", p)
					}
					// #3821: a compressed dump is not measured against the
					// estimate of the plain one. Until mydumper's first file is
					// there, the folder does not say which it is.
					if isCompressed := strings.Contains(p.Line, "compressed"); isCompressed != (p.Bytes == 0) || (isCompressed && !compress) {
						t.Fatalf("dump step (compress=%v): %+v", compress, p)
					}
					sawCompressed = sawCompressed || p.Bytes == 0
					grew = grew || p.BytesDone > 0
				case console.ReadStepWrite:
					counted = counted || p.TablesDone >= 1
					if !strings.HasPrefix(p.Line, "the tables are read; writing the copy: ") {
						t.Fatalf("write step line: %q", p.Line)
					}
				}
			}
			if !grew {
				t.Error("no dump measurement saw a byte written")
			}
			if sawCompressed != compress {
				t.Errorf("compress=%v and a dump measurement of a compressed dump was seen: %v", compress, sawCompressed)
			}
			if !counted {
				t.Error("no write measurement counted a table written")
			}
			if p := s.Status("s1").Progress; p != nil {
				t.Errorf("progress left after stop: %+v", p)
			}
		})
	}
}

// #3442 through a real PostgreSQL snapshot: the estimate's per-table sizes
// and each table closed, nothing said before the snapshot's folder exists.
func TestIntegrationReadProgressPostgres_3442(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	const table, slot, pub = "prog3442_orders", "prog3442_slot", "prog3442_pub"
	baseDSN, source, exec1 := pgTestSource(t, ctx, table, slot, pub, "id int PRIMARY KEY, v text")
	exec1("INSERT INTO " + table + " SELECT g, md5(g::text) FROM generate_series(1, 200000) g")
	others := []string{"prog3442_a", "prog3442_b", "prog3442_c"}
	t.Cleanup(func() {
		for _, o := range others {
			_, _, _ = pgText(t, source, "DROP TABLE IF EXISTS "+o)
		}
	})
	for _, o := range others {
		exec1("DROP TABLE IF EXISTS " + o)
		exec1("CREATE TABLE " + o + " (id int PRIMARY KEY, v text)")
		exec1("INSERT INTO " + o + " SELECT g, 'x' FROM generate_series(1, 100) g")
		exec1("ALTER PUBLICATION " + pub + " ADD TABLE " + o)
	}
	_, rows, err := pgText(t, source, "SELECT sum(pg_table_size(c))::text FROM unnest(ARRAY['"+table+"','"+strings.Join(others, "','")+"']::regclass[]) c")
	if err != nil || len(rows) != 1 {
		t.Fatalf("sizes: %v %v", rows, err)
	}
	seen := recordProgress(t)
	sup := newBaselineSupervisor(ctx, t.TempDir(), baseline.DefaultLockMode)
	sup.jobs["pg1"] = &console.BaselineStatus{State: "running"}
	req := console.BaselineRequest{ServerID: "pg1", ServerName: "pg", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, Slot: slot, Publication: pub, Schemas: []string{"public"}, LocalDir: t.TempDir()}
	tr := sup.startReadProgress(req)
	out, err := sup.executePG(req)
	tr.stop()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if out.stats.TablesProcessed != 4 {
		t.Fatalf("tables %d, want 4", out.stats.TablesProcessed)
	}
	by := logSteps(t, seen())
	if len(by[console.ReadStepCopy]) == 0 || len(by) != 1 {
		t.Fatalf("steps seen: %v, want copy alone", by)
	}
	counted := false
	for _, p := range by[console.ReadStepCopy] {
		if p.Tables != 4 || strings.TrimSpace(rows[0][0]) != itoa64(p.Bytes) || p.TablesDone > 4 || p.BytesDone > p.Bytes {
			t.Fatalf("copy step: %+v, want 4 tables and %s bytes from the estimate", p, rows[0][0])
		}
		for _, w := range []string{"MySQL", "mydumper", "dump"} {
			if strings.Contains(p.Line, w) {
				t.Fatalf("a PostgreSQL line says %q: %s", w, p.Line)
			}
		}
		counted = counted || (p.TablesDone >= 1 && p.BytesDone > 0)
	}
	if !counted {
		t.Error("no measurement counted a table copied and its size")
	}
}

func itoa64(n int64) string { return strconv.FormatInt(n, 10) }
