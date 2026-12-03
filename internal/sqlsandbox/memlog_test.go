package sqlsandbox

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// A worker's memory samples (#3443): off unless BINTRAIL_SQL_WORKER_MEMORY_LOG
// names a directory.

func TestMemLogDir_3443(t *testing.T) {
	dir := t.TempDir()
	// A relative path that names a directory that exists: refused for
	// being relative, not for being missing.
	t.Chdir(dir)
	if err := os.Mkdir("logs", 0o755); err != nil {
		t.Fatal(err)
	}
	spaced := filepath.Join(t.TempDir(), "a b")
	if err := os.Mkdir(spaced, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, value, want string
		says              bool
	}{
		{"unset", "", "", false},
		{"spaces", "   ", "", false},
		{"a directory", dir, dir, false},
		{"spaces around it", "  " + dir + "\n", dir, false},
		{"a space inside", spaced, spaced, false},
		{"relative", "logs", "", true},
		{"missing", filepath.Join(dir, "nope"), "", true},
		{"a file", file, "", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, why := memLogDir(c.value)
			if got != c.want {
				t.Errorf("memLogDir(%q) = %q, want %q", c.value, got, c.want)
			}
			if (why != "") != c.says {
				t.Errorf("memLogDir(%q) says %q; want a reason: %v", c.value, why, c.says)
			}
			if c.says && !strings.Contains(why, WorkerMemoryLogEnv) {
				t.Errorf("the reason does not name the setting: %q", why)
			}
		})
	}
}

// readSamples reads every sample file in dir.
func readSamples(t *testing.T, dir string) (files int, lines []memSample) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, "sql-worker-*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		f, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var m memSample
			if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
				t.Errorf("%s: a line that is not JSON: %v: %q", name, err, sc.Text())
				continue
			}
			lines = append(lines, m)
		}
		f.Close()
	}
	return len(names), lines
}

// Two statements, each sampled: a line per second while it runs and one as
// it ends, from the second DuckDB connection, with the statement's own
// memory limit, while the statements answer as they always do.
func TestRun_workerWritesMemorySamples_3443(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(WorkerMemoryLogEnv, dir)
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	for _, q := range []string{
		"SELECT id, status FROM shop.orders ORDER BY id",
		// Long enough for a sample taken while it runs, with a hash table.
		"SELECT count(*) FROM (SELECT i % 2000000 AS k, count(*) FROM range(100000000) t(i) GROUP BY k)",
	} {
		if _, err := r.Run(context.Background(), f.job(q)); err != nil {
			t.Fatalf("Run(%q) with samples on: %v", q, err)
		}
	}
	files, lines := readSamples(t, dir)
	if files == 0 || len(lines) < 2 {
		t.Fatalf("%d files, %d samples: want a file and a sample per statement at least", files, len(lines))
	}
	pids := map[int]bool{}
	held := false
	for _, m := range lines {
		pids[m.PID] = true
		if m.DuckDBError != "" {
			t.Errorf("a sample could not read duckdb_memory(): %s", m.DuckDBError)
		}
		// The job's 2048MiB, as DuckDB prints it.
		if m.MemoryLimit != "2.0 GiB" {
			t.Errorf("memory_limit = %q, want the job's 2.0 GiB", m.MemoryLimit)
		}
		if m.GoTotal == 0 {
			t.Error("a sample without the Go runtime's memory")
		}
		if runtime.GOOS == "linux" && m.RSSAnon == 0 {
			t.Error("a sample without the resident memory, on Linux")
		}
		held = held || m.DuckDBMemory > 0
	}
	if !held {
		t.Errorf("no sample saw DuckDB hold anything; samples: %+v", lines)
	}
	if len(pids) != files {
		t.Errorf("%d files but samples from %d processes", files, len(pids))
	}
}

// Off, or set to something that is not a directory: no file, no extra
// connection, and the statement answers.
func TestRun_workerWritesNoSamplesWhenOff_3443(t *testing.T) {
	f := newCopyFixture(t)
	// The worker starts in this directory, where the relative one exists.
	t.Chdir(t.TempDir())
	if err := os.Mkdir("relative-memlog-3443", 0o755); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", "relative-memlog-3443"} {
		t.Setenv(WorkerMemoryLogEnv, value)
		r := newTestRunner(t, testLimits())
		res, err := r.Run(context.Background(), f.job("SELECT count(*) AS n FROM shop.orders"))
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("%s=%q: Run: %v (rows %v)", WorkerMemoryLogEnv, value, err, res.Rows)
		}
	}
	for _, pattern := range []string{"relative-memlog-3443/sql-worker-*.jsonl", "sql-worker-*.jsonl"} {
		if names, _ := filepath.Glob(pattern); len(names) > 0 {
			t.Errorf("samples written under the working directory: %v", names)
		}
	}
}
