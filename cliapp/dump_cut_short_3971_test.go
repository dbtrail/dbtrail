package cliapp

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/mydumperlock"
)

// setupCutShortDump is setupQuietDump with a mydumper that writes a dump that
// looks whole and then runs tail before it exits with 0.
func setupCutShortDump(t *testing.T, tail string) (out, ranFile, bin string) {
	t.Helper()
	out, ranFile, bin = setupQuietDump(t, func(baseline.LockMode) error { return nil })
	b, err := os.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	script := strings.Replace(string(b), "touch "+ranFile+"\n", "", 1)
	script = strings.TrimSuffix(script, "exit 0\n") + "touch " + ranFile + "\n" + tail + "\nexit 0\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return out, ranFile, bin
}

func writePriorDump(t *testing.T, out string) {
	t.Helper()
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "metadata"), []byte("the previous dump"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func assertPriorDumpBack(t *testing.T, out string) {
	t.Helper()
	if b, err := os.ReadFile(filepath.Join(out, "metadata")); err != nil || string(b) != "the previous dump" {
		t.Errorf("the previous dump is not back: %q, %v", b, err)
	}
	if left, _ := filepath.Glob(out + ".old-*"); len(left) != 0 {
		t.Errorf("the previous dump was left aside: %v", left)
	}
}

func assertRefusedDumpMarked(t *testing.T, out string) {
	t.Helper()
	if _, refused := baseline.ReadRefusedDumpMarker(out); !refused {
		t.Error("the refused dump is not marked, so bintrail baseline would convert it")
	}
}

// #3971: mydumper says a signal stopped it, and exits with 0.
func TestRunDump_refusesADumpCutShortBySigterm_3971(t *testing.T) {
	const tail = `echo '** Message: 18:03:44.945: Shutting down gracefully' >&2`
	for name, prior := range map[string]bool{"with a previous dump": true, "with none": false} {
		t.Run(name, func(t *testing.T) {
			out, _, bin := setupCutShortDump(t, tail)
			if prior {
				writePriorDump(t, out)
			}
			cmd := newDumpCmdForTest(t)
			if err := cmd.Flags().Set("mydumper-path", bin); err != nil {
				t.Fatal(err)
			}
			if err := runDump(cmd, nil); !errors.Is(err, mydumperlock.ErrCutShort) {
				t.Fatalf("runDump = %v, want ErrCutShort", err)
			}
			if prior {
				assertPriorDumpBack(t, out)
			} else {
				assertRefusedDumpMarked(t, out)
			}
		})
	}
}

// A SIGTERM to bintrail dump itself, as systemctl stop or Ctrl-C send it,
// ends mydumper and leaves no dump that looks whole.
func TestRunDump_stoppedBySignal_3971(t *testing.T) {
	for name, prior := range map[string]bool{"with a previous dump": true, "with none": false} {
		t.Run(name, func(t *testing.T) {
			out, ranFile, bin := setupCutShortDump(t, "exec sleep 60")
			if prior {
				writePriorDump(t, out)
			}
			cmd := newDumpCmdForTest(t)
			if err := cmd.Flags().Set("mydumper-path", bin); err != nil {
				t.Fatal(err)
			}
			go func() {
				for range 2000 {
					if _, err := os.Stat(ranFile); err == nil {
						_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
						return
					}
					time.Sleep(5 * time.Millisecond)
				}
			}()
			start := time.Now()
			err := runDump(cmd, nil)
			if err == nil || !strings.Contains(err.Error(), "stopped by a signal") {
				t.Fatalf("runDump = %v, want it stopped by a signal", err)
			}
			if d := time.Since(start); d > 20*time.Second {
				t.Errorf("it took %s to stop", d)
			}
			if prior {
				assertPriorDumpBack(t, out)
			} else {
				assertRefusedDumpMarked(t, out)
			}
		})
	}
}
