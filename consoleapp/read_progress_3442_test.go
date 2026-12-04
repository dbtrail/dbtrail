package consoleapp

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

const gib3442 = int64(1) << 30

const mib3442 = int64(1) << 20

// The progress line of a running full read (#3442), every case written out
// so the words are read, not assumed.
func TestReadProgressLine(t *testing.T) {
	for _, c := range []struct {
		name string
		in   progressSample
		want string
	}{
		{"mysql dump, estimate known, pace known",
			progressSample{step: console.ReadStepDump, tables: 167, bytes: 180 * gib3442, bytesDone: 52 * gib3442, elapsed: 47 * time.Minute},
			"reading the tables: 52.0 GiB of about 180.0 GiB read (about 1.1 GiB/min), about 2 hours left for this part; the copy is written from them next"},
		{"mysql dump, the first seconds: no pace yet",
			progressSample{step: console.ReadStepDump, tables: 167, bytes: 180 * gib3442, bytesDone: 52 << 20, elapsed: 10 * time.Second},
			"reading the tables: 52.0 MiB of about 180.0 GiB read; the copy is written from them next"},
		{"mysql dump, nothing written yet",
			progressSample{step: console.ReadStepDump, tables: 3, bytes: gib3442, elapsed: 5 * time.Minute},
			"reading the tables: 0 B of about 1.0 GiB read; the copy is written from them next"},
		{"mysql dump, past the estimate: no 'of', no time left",
			progressSample{step: console.ReadStepDump, tables: 3, bytes: gib3442, bytesDone: 2 * gib3442, elapsed: 10 * time.Minute},
			"reading the tables: 2.0 GiB read (about 204.8 MiB/min); the copy is written from them next"},
		{"mysql dump, no estimate",
			progressSample{step: console.ReadStepDump, bytesDone: 3 * gib3442, elapsed: 3 * time.Minute},
			"reading the tables: 3.0 GiB read (about 1.0 GiB/min); the copy is written from them next"},
		{"mysql dump, an estimate of no tables is no estimate",
			progressSample{step: console.ReadStepDump, bytesDone: 400, elapsed: time.Minute},
			"reading the tables: 400 B read (about 400 B/min); the copy is written from them next"},
		{"mysql write, tables and time left",
			progressSample{step: console.ReadStepWrite, tables: 167, tablesDone: 40, bytesDone: 30 * gib3442, bytesLeft: 60 * gib3442, elapsed: 10 * time.Minute},
			"the tables are read; writing the copy: 40 of 167 tables, about 20 minutes left"},
		{"mysql write, nothing written into the copy yet",
			progressSample{step: console.ReadStepWrite, tables: 167, bytesLeft: 60 * gib3442, elapsed: 2 * time.Minute},
			"the tables are read; writing the copy: 0 of 167 tables"},
		{"mysql write, more tables than counted (created since)",
			progressSample{step: console.ReadStepWrite, tables: 2, tablesDone: 3, bytesDone: gib3442, bytesLeft: 10, elapsed: time.Minute},
			"the tables are read; writing the copy: 3 tables written, almost done"},
		// The last stretch says no time at all (Dani, 2026-12-04): a time
		// left under a minute is "almost done", in each step.
		{"mysql dump, under a minute left for this part",
			progressSample{step: console.ReadStepDump, tables: 3, bytes: 1000 * mib3442, bytesDone: 990 * mib3442, elapsed: 10 * time.Minute},
			"reading the tables: 990.0 MiB of about 1000.0 MiB read (about 99.0 MiB/min), almost done with this part; the copy is written from them next"},
		{"mysql write, exactly a minute left",
			progressSample{step: console.ReadStepWrite, tables: 2, tablesDone: 1, bytesDone: 600, bytesLeft: 60, elapsed: 10 * time.Minute},
			"the tables are read; writing the copy: 1 of 2 tables, about 1 minute left"},
		{"mysql write, nothing left to write",
			progressSample{step: console.ReadStepWrite, tables: 2, tablesDone: 2, bytesDone: 600, elapsed: 10 * time.Minute},
			"the tables are read; writing the copy: 2 of 2 tables, almost done"},
		{"postgres copy, under a minute left",
			progressSample{step: console.ReadStepCopy, tables: 2, tablesDone: 1, bytes: 1000, bytesDone: 990, elapsed: 10 * time.Minute},
			"1 of 2 tables, 990 B of about 1000 B (about 99 B/min), almost done"},
		{"mysql write, no estimate",
			progressSample{step: console.ReadStepWrite, tablesDone: 1, elapsed: time.Minute},
			"the tables are read; writing the copy: 1 table written"},
		{"postgres copy, all of it",
			progressSample{step: console.ReadStepCopy, tables: 167, tablesDone: 40, bytes: 180 * gib3442, bytesDone: 52 * gib3442, elapsed: 47 * time.Minute},
			"40 of 167 tables, 52.0 GiB of about 180.0 GiB (about 1.1 GiB/min), about 2 hours left"},
		{"postgres copy, sizes not known",
			progressSample{step: console.ReadStepCopy, tables: 167, tablesDone: 40, elapsed: 47 * time.Minute},
			"40 of 167 tables"},
		{"postgres copy, no estimate at all",
			progressSample{step: console.ReadStepCopy, tablesDone: 4, elapsed: time.Minute},
			"4 tables copied"},
		// A table counts once it is closed, so the pace over the tables done
		// leaves out the ones being copied: with the big one not done it
		// would say years. Under a tenth of the read, no pace and no time.
		{"postgres copy, the big table not done yet",
			progressSample{step: console.ReadStepCopy, tables: 2, tablesDone: 1, bytes: 100 * gib3442, bytesDone: 1 << 20, elapsed: 20 * time.Minute},
			"1 of 2 tables, 1.0 MiB of about 100.0 GiB"},
		{"postgres copy, a tenth done",
			progressSample{step: console.ReadStepCopy, tables: 2, tablesDone: 1, bytes: 100 * gib3442, bytesDone: 10 * gib3442, elapsed: 20 * time.Minute},
			"1 of 2 tables, 10.0 GiB of about 100.0 GiB (about 512.0 MiB/min), about 3 hours left"},
		{"mysql write, the big table not written yet",
			progressSample{step: console.ReadStepWrite, tables: 2, tablesDone: 1, bytesDone: 1 << 20, bytesLeft: 100 * gib3442, elapsed: 20 * time.Minute},
			"the tables are read; writing the copy: 1 of 2 tables"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := progressLine(c.in)
			t.Log(got)
			if got != c.want {
				t.Errorf("\n got %q\nwant %q", got, c.want)
			}
			if strings.Contains(got, "almost done left") || strings.Count(got, "almost done") > 1 || strings.Contains(got, "less than a minute") {
				t.Errorf("the last stretch said wrong: %s", got)
			}
			if c.in.step == console.ReadStepCopy {
				for _, w := range []string{"MySQL", "mydumper", "dump"} {
					if strings.Contains(got, w) {
						t.Errorf("a PostgreSQL line says %q: %s", w, got)
					}
				}
			}
		})
	}
}

func TestTimeLeft(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want string
	}{
		{0, "almost done"},
		{30 * time.Second, "almost done"},
		{59 * time.Second, "almost done"},
		{-time.Minute, "almost done"},
		{time.Minute, "about 1 minute left"},
		{89 * time.Second, "about 1 minute left"},
		{20 * time.Minute, "about 20 minutes left"},
		{2 * time.Hour, "about 2 hours left"},
	} {
		if got := timeLeft(c.d, " left"); got != c.want {
			t.Errorf("timeLeft(%v) = %q, want %q", c.d, got, c.want)
		}
	}
	if got := timeLeft(30*time.Second, " left for this part"); got != "almost done with this part" {
		t.Errorf("a part under a minute: %q", got)
	}
	if got := timeLeft(5*time.Minute, " left for this part"); got != "about 5 minutes left for this part" {
		t.Errorf("a part of five minutes: %q", got)
	}
}

func TestAboutDuration(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want string
	}{
		{0, "less than a minute"},
		{59 * time.Second, "less than a minute"},
		{90 * time.Second, "about 2 minutes"},
		{61 * time.Second, "about 1 minute"},
		{59 * time.Minute, "about 59 minutes"},
		{60 * time.Minute, "about 1 hour"},
		{100 * time.Minute, "about 1.5 hours"},
		{125 * time.Minute, "about 2 hours"},
		{47 * time.Hour, "about 47 hours"},
		{48 * time.Hour, "about 2 days"},
		{-time.Minute, "less than a minute"},
	} {
		if got := aboutDuration(c.d); got != c.want {
			t.Errorf("aboutDuration(%v) = %q, want %q", c.d, got, c.want)
		}
	}
}

// What `server add` says before the first snapshot (#3442).
func TestFirstSnapshotEstimateLine(t *testing.T) {
	for _, c := range []struct {
		name string
		est  console.ReadEstimate
		want string
	}{
		{"the issue's server", console.ReadEstimate{Tables: 167, Bytes: 180 * gib3442},
			"shop: 167 tables, about 180.0 GiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at about 100 MiB/s that is about 31 minutes, longer on a busy server."},
		{"no tables", console.ReadEstimate{},
			"shop: DBTrail sees no tables to copy yet."},
		{"no size for any table", console.ReadEstimate{Tables: 2, Unsized: 2},
			"shop: 2 tables. The source gave no size for them, so how long the first snapshot takes is not known."},
		// A table with no size can be of any size: no short read promised.
		{"a size missing", console.ReadEstimate{Tables: 3, Bytes: 10 << 20, Unsized: 1},
			"shop: 3 tables, about 10.0 MiB by the sizes the source reports, an estimate. The first snapshot reads all of it once. The source gave no size for 1 of them, so there is more."},
		{"a size missing on a long read", console.ReadEstimate{Tables: 3, Bytes: 180 * gib3442, Unsized: 1},
			"shop: 3 tables, about 180.0 GiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at about 100 MiB/s that is about 31 minutes, longer on a busy server. The source gave no size for 1 of them, so there is more."},
		{"one byte", console.ReadEstimate{Tables: 1, Bytes: 1},
			"shop: 1 table, about 1 B by the sizes the source reports, an estimate. The first snapshot reads all of it once; at this size that is a short read, longer on a busy server."},
		// The two reads of the 0.162.0 recording: 34 s and 16.6 s, where
		// 100 MiB/s said 5 and 6 seconds.
		{"the recorded MySQL read", console.ReadEstimate{Tables: 8, Bytes: 503 << 20},
			"shop: 8 tables, about 503.0 MiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at this size that is a short read, longer on a busy server."},
		{"the recorded PostgreSQL read", console.ReadEstimate{Tables: 8, Bytes: 638 << 20},
			"shop: 8 tables, about 638.0 MiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at this size that is a short read, longer on a busy server."},
		{"a byte under a minute", console.ReadEstimate{Tables: 1, Bytes: shortReadBelow - 1},
			"shop: 1 table, about 5.9 GiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at this size that is a short read, longer on a busy server."},
		{"one table, exactly a minute", console.ReadEstimate{Tables: 1, Bytes: shortReadBelow},
			"shop: 1 table, about 5.9 GiB by the sizes the source reports, an estimate. The first snapshot reads all of it once; at about 100 MiB/s that is about 1 minute, longer on a busy server."},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := firstSnapshotEstimateLine("shop", c.est); got != c.want {
				t.Errorf("\n got %q\nwant %q", got, c.want)
			}
		})
	}
}

// No size gets a time in seconds or "less than a minute" (#3442's 5 s took
// 34 s): a time starts at a minute, and every size under that is a short read.
func TestFirstSnapshotEstimateLine_noSeconds(t *testing.T) {
	sizes := []int64{1, 1 << 10, 1 << 20, 503 << 20, 638 << 20, 3 << 30, shortReadBelow - 1, shortReadBelow, shortReadBelow + 1, 7 << 30, 100 * gib3442}
	for _, b := range sizes {
		for _, unsized := range []int{0, 1} {
			line := firstSnapshotEstimateLine("shop", console.ReadEstimate{Tables: 2, Bytes: b, Unsized: unsized})
			for _, bad := range []string{"second", "less than a minute"} {
				if strings.Contains(line, bad) {
					t.Errorf("%d bytes, %d unsized: says %q:\n%s", b, unsized, bad, line)
				}
			}
			short := strings.Contains(line, "a short read")
			timed := strings.Contains(line, "100 MiB/s")
			if want := b < shortReadBelow && unsized == 0; short != want {
				t.Errorf("%d bytes, %d unsized: short read %v, want %v:\n%s", b, unsized, short, want, line)
			}
			if want := b >= shortReadBelow; timed != want {
				t.Errorf("%d bytes, %d unsized: a time %v, want %v:\n%s", b, unsized, timed, want, line)
			}
		}
	}
}
