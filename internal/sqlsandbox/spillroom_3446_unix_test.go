//go:build unix

package sqlsandbox

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// The room for what is spilled and not written yet goes on the ceiling a
// worker starts with and on the one its statement gives it; without it (the
// MySQL router, the console) the ceiling is what it was.
func TestSpillRoom_onTheCeiling_3446(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ room, want int64 }{{0, 0}, {512 << 20, 512 << 20}, {-5, 0}} {
		startedIn = nil
		fakeFence(t, "oom_kill 0\n")
		f := newCopyFixture(t)
		r := New(Config{Exe: exe, Args: []string{}, Limits: testLimits(), MaxWait: -1, SpillRoom: tc.room})
		if r.SpillRoom() != tc.want {
			t.Errorf("%d: SpillRoom %d", tc.room, r.SpillRoom())
		}
		w, err := r.startWorker(r.limits.MemoryLimit)
		if err != nil {
			t.Fatal(err)
		}
		base, _ := fenceBytes(r.limits.MemoryLimit)
		if len(startedIn) != 1 || startedIn[0].ceiling != fmt.Sprint(base+tc.want) {
			t.Fatalf("%d: started under %+v, want %d", tc.room, startedIn, base+tc.want)
		}
		limits := testLimits()
		limits.MemoryLimit = "512MiB"
		var at string
		r.onStart = func(int) {
			b, _ := os.ReadFile(filepath.Join(startedIn[0].dir, "memory.max"))
			at = string(b)
		}
		if _, err := handover(t, r, w, f.job("SELECT 1"), limits); err != nil {
			t.Fatal(err)
		}
		if small, _ := fenceBytes("512MiB"); at != fmt.Sprint(small+tc.want) {
			t.Errorf("%d: handed over under %s, want %d", tc.room, at, small+tc.want)
		}
	}
}
