package sqlsandbox

import (
	"bufio"
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"time"
)

// A worker's memory, sampled while its statement runs (#3443). Off unless
// WorkerMemoryLogEnv names a directory.
//
// The kernel stops a worker at its cgroup's ceiling (fence.go): its memory
// limit plus a quarter. What the worker held at that moment is gone with it,
// and the kernel's own report says only how much, not what. With this on,
// each worker writes one line a second to <dir>/sql-worker-<pid>.jsonl: what
// DuckDB's buffer manager holds, by tag (duckdb_memory()), the session's
// memory_limit, the process's resident memory (anonymous and file-backed),
// its cgroup's memory.current, and the Go heap. The last line of a killed
// worker is what it held at most a second before the kill.
//
// The samples are read on a second DuckDB connection to the same database,
// so they are taken while the statement runs; the statement's own
// connection is never touched. A line is written with one write, so a
// worker killed mid-sample leaves at most one cut line at the end.

// WorkerMemoryLogEnv names the directory worker memory samples go to; unset,
// none are taken. It reaches the worker through the scrubbed environment
// (childEnv): it is a path, not a credential.
const WorkerMemoryLogEnv = "BINTRAIL_SQL_WORKER_MEMORY_LOG"

// memSampleEvery is how often a worker samples its memory.
const memSampleEvery = time.Second

// memLogDir is the directory from the environment, or "" with why when the
// samples are off. An empty value is off and says nothing; a value that is
// not an absolute path to a directory is off and says why, since it was set
// on purpose.
func memLogDir(value string) (dir, why string) {
	v := strings.TrimSpace(value)
	if v == "" {
		return "", ""
	}
	if !filepath.IsAbs(v) {
		return "", fmt.Sprintf("%s=%q is not an absolute path; no memory samples are written", WorkerMemoryLogEnv, value)
	}
	st, err := os.Stat(v)
	if err != nil {
		return "", fmt.Sprintf("%s: %v; no memory samples are written", WorkerMemoryLogEnv, err)
	}
	if !st.IsDir() {
		return "", fmt.Sprintf("%s=%q is not a directory; no memory samples are written", WorkerMemoryLogEnv, value)
	}
	return v, ""
}

// sayMemLog says in the service's log, once per process, whether the
// workers it starts write memory samples: the worker's own stderr reaches
// the log only with a failed statement.
var sayMemLog = sync.OnceFunc(func() {
	v := os.Getenv(WorkerMemoryLogEnv)
	switch dir, why := memLogDir(v); {
	case why != "":
		slog.Warn("sql on the copy: memory samples stay off", "reason", why, "setting", WorkerMemoryLogEnv)
	case dir != "":
		slog.Info("sql on the copy: each statement's process writes its memory once a second", "dir", dir, "setting", WorkerMemoryLogEnv)
	}
})

// memSample is one line of the file.
type memSample struct {
	Time string `json:"time"`
	PID  int    `json:"pid"`
	// Session counts the DuckDB sessions this process has opened, from 1: a
	// worker that serves several statements opens one per statement.
	Session     int    `json:"session"`
	MemoryLimit string `json:"memory_limit,omitempty"`
	// DuckDB is duckdb_memory(): bytes held in memory and spilled, by tag.
	// Only tags that hold something.
	DuckDB       map[string]duckTag `json:"duckdb,omitempty"`
	DuckDBMemory int64              `json:"duckdb_memory_bytes"`
	DuckDBError  string             `json:"duckdb_error,omitempty"`
	// From /proc/self/status.
	RSSAnon int64 `json:"rss_anon_bytes"`
	RSSFile int64 `json:"rss_file_bytes"`
	// The process's cgroup memory.current: the ceiling the kernel enforces
	// counts this, page cache included. 0 when there is none to read.
	CgroupCurrent int64 `json:"cgroup_current_bytes"`
	// The Go heap, from runtime/metrics.
	GoHeapLive     uint64 `json:"go_heap_live_bytes"`
	GoHeapFree     uint64 `json:"go_heap_free_bytes"`
	GoHeapReleased uint64 `json:"go_heap_released_bytes"`
	GoTotal        uint64 `json:"go_total_bytes"`
}

type duckTag struct {
	Memory    int64 `json:"memory"`
	Temporary int64 `json:"temporary"`
}

// memSampler samples one DuckDB session until stop.
type memSampler struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// memLogState is the process's file and session count. Only the sampler
// goroutines write to the file, one session at a time (a worker runs one
// statement at a time, and a session's sampler is stopped before the next
// session opens), but the mutex keeps a line whole if that ever changes.
var memLogState struct {
	mu       sync.Mutex
	file     *os.File
	sessions int
}

// startMemSampler starts sampling the database behind connect, when dir is
// set. A failure to open the file or the connection is said once on stderr
// and leaves the statement as it is: nil is returned, and stop on nil does
// nothing.
func startMemSampler(dir string, connect func(context.Context) (driver.Conn, error), stderr io.Writer) *memSampler {
	if dir == "" {
		return nil
	}
	memLogState.mu.Lock()
	if memLogState.file == nil {
		f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("sql-worker-%d.jsonl", os.Getpid())), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			memLogState.mu.Unlock()
			fmt.Fprintf(stderr, "sql worker: %s: %v; no memory samples are written\n", WorkerMemoryLogEnv, err)
			return nil
		}
		memLogState.file = f
	}
	memLogState.sessions++
	session := memLogState.sessions
	memLogState.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	conn, err := connect(ctx)
	if err != nil {
		cancel()
		fmt.Fprintf(stderr, "sql worker: %s: a second DuckDB connection for the samples: %v\n", WorkerMemoryLogEnv, err)
		return nil
	}
	s := &memSampler{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		defer conn.Close()
		tick := time.NewTicker(memSampleEvery)
		defer tick.Stop()
		for {
			writeMemSample(takeMemSample(conn, session))
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return s
}

// stop ends the sampling, after one last sample, and returns once the
// sampler's connection is closed: the database can be closed after it.
func (s *memSampler) stop() {
	if s == nil {
		return
	}
	s.cancel()
	<-s.done
}

func writeMemSample(m memSample) {
	line, err := json.Marshal(m)
	if err != nil {
		return
	}
	line = append(line, '\n')
	memLogState.mu.Lock()
	defer memLogState.mu.Unlock()
	if memLogState.file != nil {
		_, _ = memLogState.file.Write(line)
	}
}

// takeMemSample reads everything one line holds. The DuckDB part is read
// with a context of its own, so the last sample, taken as the sampler
// stops, still reads it.
func takeMemSample(conn driver.Conn, session int) memSample {
	m := memSample{Time: time.Now().UTC().Format(time.RFC3339Nano), PID: os.Getpid(), Session: session}
	qctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := readDuckDBMemory(qctx, conn, &m); err != nil {
		m.DuckDBError = err.Error()
	}
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		m.RSSAnon, m.RSSFile = procStatusKB(b, "RssAnon")<<10, procStatusKB(b, "RssFile")<<10
	}
	m.CgroupCurrent = cgroupMemoryCurrent()
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/total:bytes"},
	}
	metrics.Read(samples)
	val := func(i int) uint64 {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			return samples[i].Value.Uint64()
		}
		return 0
	}
	m.GoHeapLive, m.GoHeapFree, m.GoHeapReleased, m.GoTotal = val(0), val(1), val(2), val(3)
	return m
}

// readDuckDBMemory reads duckdb_memory() and the memory_limit on conn.
func readDuckDBMemory(ctx context.Context, conn driver.Conn, m *memSample) error {
	q, ok := conn.(driver.QueryerContext)
	if !ok {
		return errors.New("the DuckDB connection cannot run a query")
	}
	rows, err := q.QueryContext(ctx, "SELECT tag, memory_usage_bytes, temporary_storage_bytes, current_setting('memory_limit') FROM duckdb_memory()", nil)
	if err != nil {
		return err
	}
	defer rows.Close()
	dest := make([]driver.Value, 4)
	for {
		if err := rows.Next(dest); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		tag := fmt.Sprint(dest[0])
		mem, tmp := driverInt(dest[1]), driverInt(dest[2])
		if lim, ok := dest[3].(string); ok {
			m.MemoryLimit = lim
		}
		m.DuckDBMemory += mem
		if mem == 0 && tmp == 0 {
			continue
		}
		if m.DuckDB == nil {
			m.DuckDB = map[string]duckTag{}
		}
		m.DuckDB[tag] = duckTag{Memory: mem, Temporary: tmp}
	}
}

func driverInt(v driver.Value) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int32:
		return int64(n)
	case uint64:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

// procStatusKB is a "Name:   123 kB" line of /proc/<pid>/status, in kB; 0
// when it is absent.
func procStatusKB(status []byte, name string) int64 {
	sc := bufio.NewScanner(bytes.NewReader(status))
	for sc.Scan() {
		rest, ok := strings.CutPrefix(sc.Text(), name+":")
		if !ok {
			continue
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			return 0
		}
		n, _ := strconv.ParseInt(f[0], 10, 64)
		return n
	}
	return 0
}

// cgroupMemoryCurrent is this process's cgroup v2 memory.current, 0 when
// there is none to read.
func cgroupMemoryCurrent() int64 {
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0
	}
	p, ok := selfCgroupPath(b)
	if !ok {
		return 0
	}
	cur, err := os.ReadFile(filepath.Join(cgroupMount, filepath.FromSlash(p), "memory.current"))
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(cur)), 10, 64)
	return n
}
