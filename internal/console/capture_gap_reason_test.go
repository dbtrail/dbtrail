package console

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The console words a capture-loss finding itself. A record this account may
// not read is not an old index: telling the operator to run a capture would
// send them to a fix that does not fix it.
func TestCaptureGapReason(t *testing.T) {
	since := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name string
		gap  reconstruct.CaptureGap
		want []string
		not  []string
	}{
		{"a record the account may not read names the grant",
			reconstruct.CaptureGap{Unevaluable: true, UnevaluableWhy: "this account may not read capture_losses (grant SELECT on capture_losses)", Since: since, Until: until},
			[]string{"cannot be ruled out", "grant SELECT on capture_losses"}, []string{"too old", "capture or indexing command"}},
		{"an old index says to update it",
			reconstruct.CaptureGap{Unevaluable: true, Since: since, Until: until},
			[]string{"too old", "capture or indexing command"}, nil},
		{"a loss with both ends names the stretch",
			reconstruct.CaptureGap{From: since.Add(time.Hour), At: since.Add(5 * time.Hour), Detail: "purged", Since: since, Until: until},
			[]string{"between 2026-06-01 01:00:00 UTC and 2026-06-01 05:00:00 UTC", "purged"}, []string{"at some point"}},
		{"a loss with no known start says so",
			reconstruct.CaptureGap{At: since.Add(5 * time.Hour), Since: since, Until: until},
			[]string{"at some point before 2026-06-01 05:00:00 UTC", "no detail recorded"}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := captureGapReason(&c.gap)
			t.Logf("%s", got)
			for _, w := range c.want {
				if !strings.Contains(got, w) {
					t.Errorf("%q should contain %q", got, w)
				}
			}
			for _, w := range c.not {
				if strings.Contains(got, w) {
					t.Errorf("%q should not contain %q", got, w)
				}
			}
		})
	}
}
