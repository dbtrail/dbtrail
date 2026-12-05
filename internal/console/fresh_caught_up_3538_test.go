package console

import (
	"testing"
	"time"
)

// #3538: the caught-up stamp lets an empty index's answer off its warning
// only while it is known to be recent: read within captureReadEvery before
// now and not after it, and within caughtUpWindow of now on either side.
func TestCaughtUpWatermark_3538(t *testing.T) {
	now := time.Date(2026, 12, 5, 16, 0, 0, 0, time.UTC)
	fresh := captureSample{caughtUp: now.Add(-5 * time.Second), readAt: now.Add(-time.Second)}
	cases := []struct {
		name   string
		sample captureSample
		have   bool
		known  bool
	}{
		{"a stamp of 5 s, read 1 s ago", fresh, true, true},
		{"no sample could be read", fresh, false, false},
		{"no stamp (never caught up, an older capture)", captureSample{readAt: now.Add(-time.Second)}, true, false},
		{"stamp exactly one window old", captureSample{caughtUp: now.Add(-caughtUpWindow), readAt: now}, true, true},
		{"stamp past the window", captureSample{caughtUp: now.Add(-caughtUpWindow - time.Second), readAt: now}, true, false},
		{"stamp a window ahead (the index's clock ahead)", captureSample{caughtUp: now.Add(caughtUpWindow), readAt: now}, true, true},
		{"stamp past a window ahead", captureSample{caughtUp: now.Add(caughtUpWindow + time.Second), readAt: now}, true, false},
		{"sample read exactly captureReadEvery ago", captureSample{caughtUp: now.Add(-captureReadEvery), readAt: now.Add(-captureReadEvery)}, true, true},
		{"sample read longer ago than captureReadEvery", captureSample{caughtUp: now.Add(-captureReadEvery - time.Second), readAt: now.Add(-captureReadEvery - time.Second)}, true, false},
		{"sample read after now", captureSample{caughtUp: now, readAt: now.Add(time.Second)}, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			wm := caughtUpWatermark(now, c.sample, c.have)
			if got := !wm.Through.IsZero(); got != c.known {
				t.Fatalf("caught up known = %v (through %v), want %v", got, wm.Through, c.known)
			}
			if c.known && !wm.Through.Equal(c.sample.caughtUp) {
				t.Errorf("through %v, want the stamp %v", wm.Through, c.sample.caughtUp)
			}
			if wm.Captures != nil || wm.StillHolds != nil {
				t.Error("the stamp's watermark says nothing of capture's filters or GTID set")
			}
		})
	}
}
