package consoleapp

import (
	"slices"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// A snapshot read does not ask the source to compress (#3521): the source
// compresses on its own processors, which slowed the application by 27% for
// the whole read on a 4-vCPU source. BINTRAIL_CONSOLE_BASELINE_COMPRESS
// turns it back on, in the place it always had, for both the full read and
// the read of some tables.
func TestConsoleMydumperArgs_compressOnlyWhenAsked_3521(t *testing.T) {
	old := upConsoleBaselineCompress
	t.Cleanup(func() { upConsoleBaselineCompress = old })

	for _, on := range []bool{false, true} {
		upConsoleBaselineCompress = on
		want := []string{"--host", "h", "--port", "3306", "--user", "u", "--threads", "4", "--verbose", "3"}
		if on {
			want = append(want, "--compress-protocol")
		}
		want = append(want, "--complete-insert", "--sync-thread-lock-mode", "LOCK_ALL", "--trx-tables")
		full := buildConsoleMydumperArgs("h", 3306, "u", []string{"shop"}, "/out", baseline.LockModeLockAll, true, nil, false)
		if w := append(slices.Clone(want), "--database", "shop", "--outputdir", "/out"); !slices.Equal(full, w) {
			t.Errorf("compress=%v full read\n got %q\nwant %q", on, full, w)
		}
		some := consoleMydumperArgs("h", 3306, "u", []string{"--tables-list", "shop.a"}, "/out", baseline.LockModeLockAll, true, nil)
		if w := append(slices.Clone(want), "--tables-list", "shop.a", "--outputdir", "/out"); !slices.Equal(some, w) {
			t.Errorf("compress=%v some tables\n got %q\nwant %q", on, some, w)
		}
	}
}

func TestBaselineCompressFromEnv_3521(t *testing.T) {
	for v, want := range map[string]bool{
		"":        false,
		"   ":     false,
		"0":       false,
		"false":   false,
		"FALSE":   false,
		"1":       true,
		"true":    true,
		"True":    true,
		" 1 ":     true,
		"yes":     false, // not a value it takes: logged, off
		"on":      false,
		"2":       false,
		"tru":     false,
		"1,true":  false,
		"enabled": false,
	} {
		t.Setenv("BINTRAIL_CONSOLE_BASELINE_COMPRESS", v)
		if got := baselineCompressFromEnv(); got != want {
			t.Errorf("%q: got %v, want %v", v, got, want)
		}
	}
}
