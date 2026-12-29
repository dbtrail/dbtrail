package consoleapp

import (
	"strings"
	"testing"
)

// A host of 16 CPUs or more that writes the copy while mydumper dumps is
// checked against the tables' own size, not 1.8x of it (#3820): the two real
// tables read that way used 0.10x and at most 0.77x.

func stubEarlyHost(t *testing.T, on bool, cpus int, names bool) {
	t.Helper()
	prevOn, prevCPUs, prevNames := upConsoleBaselineEarlyConvert, hostCPUsFn, mydumperNamesFilesFn
	upConsoleBaselineEarlyConvert = on
	hostCPUsFn = func() int { return cpus }
	mydumperNamesFilesFn = func() bool { return names }
	t.Cleanup(func() {
		upConsoleBaselineEarlyConvert, hostCPUsFn, mydumperNamesFilesFn = prevOn, prevCPUs, prevNames
	})
}

func TestFullReadPeakTenths_3820(t *testing.T) {
	for _, tc := range []struct {
		name  string
		on    bool
		cpus  int
		names bool
		local string
		want  uint64
	}{
		{"16 CPUs, early conversion", true, 16, true, "/snap", earlyPeakTenths},
		{"more than 16", true, 64, true, "/snap", earlyPeakTenths},
		{"15 CPUs were not measured", true, 15, true, "/snap", dumpPeakTenths},
		{"8 CPUs were not measured", true, 8, true, "/snap", dumpPeakTenths},
		{"the setting is off", false, 16, true, "/snap", dumpPeakTenths},
		{"this mydumper does not name its files", true, 16, false, "/snap", dumpPeakTenths},
		{"no local folder, no early conversion", true, 16, true, "", dumpPeakTenths},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubEarlyHost(t, tc.on, tc.cpus, tc.names)
			if got := fullReadPeakTenths(tc.local); got != tc.want {
				t.Fatalf("peak = %d tenths, want %d", got, tc.want)
			}
		})
	}
}

func TestDumpDiskVerdictAt_earlyPeak_3820(t *testing.T) {
	stage, local := t.TempDir(), t.TempDir()
	est := dumpEstimate{Bytes: int64(10 * gib), DataBytes: int64(9 * gib), Tables: 1}
	stubSameFS(t, true, nil)

	// 12 GiB free for a 10 GiB estimate: a warning at 1.8x, room at 1.0x.
	t.Run("between the size and 1.8x of it", func(t *testing.T) {
		diskByPath(t, map[string]uint64{stage: 12 * gib})
		if check, note, err := dumpDiskVerdictAt(stage, local, est, nil, dumpPeakTenths); err != nil || check != dumpDiskLow {
			t.Fatalf("at 1.8x: check = %q, note = %q, err = %v, want low", check, note, err)
		}
		check, note, err := dumpDiskVerdictAt(stage, local, est, nil, earlyPeakTenths)
		if err != nil || check != dumpDiskOK {
			t.Fatalf("at 1.0x: check = %q, note = %q, err = %v, want ok", check, note, err)
		}
		// One number, and no "up to 10.0 GiB with the Parquet copy" beside
		// "needs about 10.0 GiB".
		if !strings.HasPrefix(note, "Disk check: a full read can need up to about 10.0 GiB free at "+stage) ||
			strings.Contains(note, "with the Parquet copy") || !strings.Contains(note, "12.0 GiB free") {
			t.Fatalf("note = %q", note)
		}
	})
	// Below the dump's own size the warning is the one it always was.
	t.Run("below the size", func(t *testing.T) {
		diskByPath(t, map[string]uint64{stage: 8 * gib})
		check, note, err := dumpDiskVerdictAt(stage, local, est, nil, earlyPeakTenths)
		if err != nil || check != dumpDiskLow || !strings.Contains(note, diskRiskDump) {
			t.Fatalf("check = %q, note = %q, err = %v, want the low-disk warning about the dump", check, note, err)
		}
	})
	// The refusal does not move.
	t.Run("below half the data", func(t *testing.T) {
		diskByPath(t, map[string]uint64{stage: 4 * gib})
		if _, _, err := dumpDiskVerdictAt(stage, local, est, nil, earlyPeakTenths); err == nil {
			t.Fatal("no refusal below half the data")
		}
	})
	// With tables stored compressed the sizes are not a bound, and the note
	// must not say there is room.
	t.Run("compressed tables", func(t *testing.T) {
		diskByPath(t, map[string]uint64{stage: 12 * gib})
		c := est
		c.Compressed = 1
		check, note, err := dumpDiskVerdictAt(stage, local, c, nil, earlyPeakTenths)
		if err != nil || check != dumpDiskUnchecked || !strings.HasPrefix(note, "Disk check cannot tell whether this read fits") {
			t.Fatalf("check = %q, note = %q, err = %v", check, note, err)
		}
	})
}
