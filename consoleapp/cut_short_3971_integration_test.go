//go:build integration

package consoleapp

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/mydumperlock"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// SIGTERM to the real mydumper while it reads a table (#3971): it exits with
// 0 and leaves a dump that looks whole. The read is refused, nothing of it is
// published, and the snapshot before it stays. If a newer mydumper changes
// what it logs about the signal, this is the test that fails.
func TestIntegrationFullReadCutShortBySigterm_3971(t *testing.T) {
	if _, err := exec.LookPath("mydumper"); err != nil {
		if os.Getenv(requireMydumperEnv) == "1" {
			t.Fatalf("%s=1 and mydumper is not on PATH", requireMydumperEnv)
		}
		t.Skip("mydumper is not on PATH")
	}
	db, name := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE big (id INT PRIMARY KEY AUTO_INCREMENT, body VARCHAR(400))",
		"INSERT INTO big (body) VALUES (REPEAT('x', 300))",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for range 18 { // 262,144 rows, about 80 MB of dump
		if _, err := db.Exec("INSERT INTO big (body) SELECT body FROM big"); err != nil {
			t.Fatal(err)
		}
	}
	staging, local := t.TempDir(), t.TempDir()
	s := newBaselineSupervisor(context.Background(), staging, baseline.LockModeFTWRL)
	req := console.BaselineRequest{
		ServerID: "s1", ServerName: "shop-db",
		SourceDSN: testutil.BaseDSN() + "/", Schemas: []string{name}, LocalDir: local,
	}
	first, err := s.execute(req)
	if err != nil {
		t.Fatalf("first read: %v", err)
	}
	if first.stats.RowsWritten != 1<<18 {
		t.Fatalf("first read wrote %d rows, want %d", first.stats.RowsWritten, 1<<18)
	}
	time.Sleep(1100 * time.Millisecond) // snapshot folders are named by the second

	signaled := make(chan error, 1)
	go func() { signaled <- termMydumperReading(staging, name+".big.") }()
	_, err = s.execute(req)
	if serr := <-signaled; serr != nil {
		t.Fatal(serr)
	}
	if !errors.Is(err, mydumperlock.ErrCutShort) {
		t.Fatalf("a read whose mydumper got SIGTERM ended with %v, want ErrCutShort", err)
	}
	// "2*": the folders named by their time, not the "current" link.
	done, err := filepath.Glob(filepath.Join(local, "2*", baseline.SuccessMarker))
	if err != nil {
		t.Fatal(err)
	}
	if len(done) != 1 || filepath.Dir(done[0]) != first.snapDir {
		t.Errorf("complete snapshots = %v, want only %s", done, first.snapDir)
	}
	if left, _ := filepath.Glob(filepath.Join(local, "*", "_INCOMPLETE")); len(left) != 0 {
		t.Errorf("the refused read left %v", left)
	}
}

// termMydumperReading sends SIGTERM to the mydumper that dumps under staging
// once it has started the data file named with prefix.
func termMydumperReading(staging, prefix string) error {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		started := false
		_ = filepath.WalkDir(staging, func(_ string, d os.DirEntry, err error) error {
			if err == nil && strings.HasPrefix(d.Name(), prefix) && strings.Contains(d.Name(), ".sql") {
				started = true
			}
			return nil
		})
		if !started {
			continue
		}
		procs, _ := filepath.Glob("/proc/[0-9]*/cmdline")
		for _, p := range procs {
			b, err := os.ReadFile(p)
			if err != nil || !strings.Contains(string(b), "--outputdir\x00"+staging) {
				continue
			}
			pid, err := strconv.Atoi(filepath.Base(filepath.Dir(p)))
			if err != nil {
				return err
			}
			return syscall.Kill(pid, syscall.SIGTERM)
		}
	}
	return errors.New("no mydumper was seen reading the table")
}
