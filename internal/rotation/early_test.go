package rotation

import (
	"slices"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

func TestEarlyCandidates(t *testing.T) {
	h0 := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	var parts []partitionInfo
	for i := range 6 {
		parts = append(parts, partitionInfo{Name: indexer.PartitionName(h0.Add(time.Duration(i) * time.Hour))})
	}
	parts = append(parts, partitionInfo{Name: "p_future"})
	name := func(i int) string { return indexer.PartitionName(h0.Add(time.Duration(i) * time.Hour)) }
	margin := 10 * time.Minute

	// Capture is 9 minutes into hour 4: hour 3 ended 9 minutes ago, inside
	// the margin, so hours 0 to 2 are passed. Newest first.
	passed := h0.Add(4*time.Hour + 9*time.Minute)
	if got, want := earlyCandidates(parts, time.Time{}, passed, margin), []string{name(2), name(1), name(0)}; !slices.Equal(got, want) {
		t.Errorf("inside the margin: got %v, want %v", got, want)
	}
	// At the margin exactly, hour 3 is passed.
	passed = h0.Add(4*time.Hour + 10*time.Minute)
	if got, want := earlyCandidates(parts, time.Time{}, passed, margin), []string{name(3), name(2), name(1), name(0)}; !slices.Equal(got, want) {
		t.Errorf("at the margin: got %v, want %v", got, want)
	}
	// Hours before the cutoff belong to the drop.
	if got, want := earlyCandidates(parts, h0.Add(2*time.Hour), passed, margin), []string{name(3), name(2)}; !slices.Equal(got, want) {
		t.Errorf("with a cutoff: got %v, want %v", got, want)
	}
	// No capture position: nothing says an hour is finished.
	if got := earlyCandidates(parts, time.Time{}, time.Time{}, margin); len(got) != 0 {
		t.Errorf("with no capture position: got %v, want none", got)
	}
}

func TestEarlyCopyCurrent(t *testing.T) {
	rec := earlyRecord{Found: true, Bucket: "b", Key: "k", Rows: 5, MaxEventID: 90}
	live := partitionShape{Rows: 5, MaxEventID: 90}
	if !earlyCopyCurrent(rec, live, "b", "k") {
		t.Error("an unchanged partition's copy read as stale")
	}
	for name, c := range map[string]struct {
		rec         earlyRecord
		live        partitionShape
		bucket, key string
	}{
		"no record":         {earlyRecord{}, live, "b", "k"},
		"a row more":        {rec, partitionShape{Rows: 6, MaxEventID: 91}, "b", "k"},
		"same count, newer": {rec, partitionShape{Rows: 5, MaxEventID: 95}, "b", "k"},
		"a row less":        {rec, partitionShape{Rows: 4, MaxEventID: 90}, "b", "k"},
		"another bucket":    {rec, live, "other", "k"},
		"another prefix":    {rec, live, "b", "p/k"},
	} {
		if earlyCopyCurrent(c.rec, c.live, c.bucket, c.key) {
			t.Errorf("%s: the copy read as current", name)
		}
	}
}

// The built-in loop passes a target's choice on, and only with a destination.
func TestLoopOptionsEarlyArchive(t *testing.T) {
	s := Settings{Enabled: true, Retain: 48 * time.Hour, RetainRaw: "48h", Interval: time.Hour, AddFuture: 3}
	with := RotateTarget{DSN: "x", ArchiveS3: "s3://b/p", ArchiveDir: "/stage", BintrailID: "id", EarlyArchive: true}
	if o := loopOptions(s.Retain, s.RetainRaw, s, with, false); !o.EarlyArchive {
		t.Error("a target with a destination and early copies on: Options.EarlyArchive is false")
	}
	off := with
	off.EarlyArchive = false
	if o := loopOptions(s.Retain, s.RetainRaw, s, off, false); o.EarlyArchive {
		t.Error("early copies off on the target: Options.EarlyArchive is true")
	}
	if o := loopOptions(s.Retain, s.RetainRaw, s, RotateTarget{DSN: "x", EarlyArchive: true}, false); o.EarlyArchive {
		t.Error("a target with no destination: Options.EarlyArchive is true")
	}
}
