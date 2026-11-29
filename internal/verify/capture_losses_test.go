package verify

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/status"
)

// The register keeps one moment, the newest detection. Each case here is a
// loss the register alone would let through: verify must read every recorded
// loss as the stretch of time its events can lie in.
func TestClassifyCaptureGap_RecordedLossWindows(t *testing.T) {
	since := riBase
	until := riBase.Add(2 * time.Hour)
	at := func(d time.Duration) time.Time { return riBase.Add(d) }
	known := func(t time.Time) sql.NullTime { return sql.NullTime{Time: t, Valid: true} }
	migrated := func(gapAt time.Time, detail string) *status.StreamStateInfo {
		return &status.StreamStateInfo{
			GapColumnsPresent: true,
			GapLostAt:         known(gapAt),
			GapLostDetail:     sql.NullString{String: detail, Valid: true},
		}
	}
	tests := []struct {
		name    string
		ss      *status.StreamStateInfo
		losses  []status.CaptureLoss
		want    captureGapVerdict
		wantWhy []string
	}{
		{
			// (a): a second loss overwrote the register; the first is inside
			// the window and only its row remembers it.
			name: "an earlier loss overwritten in the register still refuses",
			ss:   migrated(at(10*time.Hour), "second loss"),
			losses: []status.CaptureLoss{
				{From: known(at(30 * time.Minute)), At: at(time.Hour), Detail: "first loss"},
				{From: known(at(9 * time.Hour)), At: at(10 * time.Hour), Detail: "second loss"},
			},
			want: captureGapStamped, wantWhy: []string{"first loss", "between"},
		},
		{
			// (c): detected after the window ended, lost inside it.
			name:   "a loss detected after the window, lost inside it, refuses",
			ss:     migrated(at(5*time.Hour), "late"),
			losses: []status.CaptureLoss{{From: known(at(time.Hour)), At: at(5 * time.Hour), Detail: "late"}},
			want:   captureGapStamped, wantWhy: []string{"late"},
		},
		{
			name:   "a loss with no known start reaches back over the whole window",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{At: at(5 * time.Hour), Detail: "first run"}},
			want:   captureGapStamped, wantWhy: []string{"at some point before"},
		},
		{
			name:   "a loss that starts after the window is out of scope",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(until.Add(time.Second)), At: at(5 * time.Hour)}},
			want:   captureGapNoneStamped,
		},
		{
			name:   "a loss that starts exactly at Until is in scope",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(until), At: at(5 * time.Hour), Detail: "edge"}},
			want:   captureGapStamped, wantWhy: []string{"edge"},
		},
		{
			name:   "a loss detected before the window is out of scope",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(since.Add(-time.Hour)), At: since.Add(-time.Second)}},
			want:   captureGapNoneStamped,
		},
		{
			name:   "a loss detected exactly at Since is in scope (closed window)",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(since.Add(-time.Hour)), At: since, Detail: "at since"}},
			want:   captureGapStamped, wantWhy: []string{"at since"},
		},
		{
			// A loss row with an empty stream_state: the MySQL stream writes
			// the row before it seeds a missing stream_state row.
			name:   "a loss row with no stream_state row is still a loss",
			ss:     nil,
			losses: []status.CaptureLoss{{From: known(at(time.Hour)), At: at(90 * time.Minute), Detail: "orphan"}},
			want:   captureGapStamped, wantWhy: []string{"orphan"},
		},
		{
			name:   "a legacy index stays unknown whatever the rows say",
			ss:     &status.StreamStateInfo{GapColumnsPresent: false},
			losses: []status.CaptureLoss{{From: known(at(time.Hour)), At: at(90 * time.Minute)}},
			want:   captureGapUnknown, wantWhy: []string{"predates"},
		},
		{
			name: "the register that a row already covers is named once",
			ss:   migrated(at(time.Hour).Add(time.Second), "same loss"),
			losses: []status.CaptureLoss{
				{From: known(at(30 * time.Minute)), At: at(time.Hour), Detail: "same loss"},
			},
			want: captureGapStamped, wantWhy: []string{"same loss"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, why := classifyCaptureGap(tc.ss, tc.losses, since, until)
			if got != tc.want {
				t.Fatalf("verdict = %d, want %d (why=%q)", got, tc.want, why)
			}
			for _, w := range tc.wantWhy {
				if !strings.Contains(why, w) {
					t.Errorf("reason %q should contain %q", why, w)
				}
			}
			if tc.want == captureGapNoneStamped && why != "" {
				t.Errorf("a no-gap verdict must carry no reason, got %q", why)
			}
			if strings.Count(why, "same loss") > 1 {
				t.Errorf("one loss named twice: %q", why)
			}
		})
	}
}
