package console

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A PostgreSQL server's tails take a higher count of keys by default, and
// only when their memory is bounded: what that memory would hold at the
// smallest a key counts, and never less than pgTailDefaultMaxKeys. What is
// set is what is used, and the other families keep their own default.
func TestPGTailBudgetFor(t *testing.T) {
	const host = 8 << 30
	share := int64(host / tailBytesShare)
	// A fifth of 8 GiB at the floor is above the ceiling.
	derived := pgTailCeilingKeys
	stands := fmt.Sprintf("the default of %d keys per table stands", derived)
	oneGiB := int((1 << 30) / reconstruct.PGTailKeyBytesFloor)
	for name, c := range map[string]struct {
		keys, bytes string
		host        uint64
		wantKeys    int
		wantBytes   int64
		warns       string
	}{
		"nothing set":                         {"", "", host, derived, share, ""},
		"only spaces":                         {"  ", "", host, derived, share, ""},
		"the keys set":                        {"1000", "", host, 1000, share, ""},
		"the keys set to the common default":  {"500000", "", host, 500000, share, ""},
		"the keys set above PostgreSQL's":     {"3000000", "", host, 3000000, share, ""},
		"keys that are not a number":          {"abc", "", host, derived, share, stands},
		"keys of zero":                        {"0", "", host, derived, share, stands},
		"negative keys":                       {"-5", "", host, derived, share, stands},
		"the memory set":                      {"", "512MiB", host, int((512 << 20) / reconstruct.PGTailKeyBytesFloor), 512 << 20, ""},
		"little memory set":                   {"", "64MiB", host, pgTailDefaultMaxKeys, 64 << 20, ""},
		"1 GiB set":                           {"", "1GiB", host, oneGiB, 1 << 30, ""},
		"1 GiB set, keys not a number":        {"abc", "1GiB", host, oneGiB, 1 << 30, fmt.Sprintf("the default of %d keys per table stands", oneGiB)},
		"much memory set":                     {"", "64GiB", host, pgTailCeilingKeys, 64 << 30, ""},
		"the keys set above the ceiling":      {"20000000", "64GiB", host, 20000000, 64 << 30, ""},
		"little memory, keys not a number":    {"abc", "64MiB", host, pgTailDefaultMaxKeys, 64 << 20, "the default of 2000000 keys per table stands"},
		"no bound on the memory":              {"", "off", host, tailDefaultMaxKeys, 0, ""},
		"no bound on the memory, as zero":     {"", "0", host, tailDefaultMaxKeys, 0, ""},
		"memory not known":                    {"", "", 0, tailDefaultMaxKeys, 0, ""},
		"memory not known, keys not a number": {"abc", "", 0, tailDefaultMaxKeys, 0, "the default of 500000 keys per table stands"},
		"memory that is not a size":           {"", "lots", host, derived, share, "is not a size"},
	} {
		b, warnings := pgTailBudgetFor(c.keys, c.bytes, c.host)
		if b.Keys != c.wantKeys || b.Bytes != c.wantBytes {
			t.Errorf("%s: %d keys and %d bytes, want %d and %d", name, b.Keys, b.Bytes, c.wantKeys, c.wantBytes)
		}
		all := strings.Join(warnings, " | ")
		if (c.warns == "") != (len(warnings) == 0) || !strings.Contains(all, c.warns) {
			t.Errorf("%s: warnings %q, want %q", name, all, c.warns)
		}
		// The other families: as they were.
		if common, _ := tailBudgetFor(c.keys, c.bytes, c.host); common.Bytes != b.Bytes || (common.Keys != b.Keys && common.Keys != tailDefaultMaxKeys) {
			t.Errorf("%s: the common budget is %d keys and %d bytes", name, common.Keys, common.Bytes)
		}
	}
	if oneGiB <= pgTailDefaultMaxKeys || oneGiB >= pgTailCeilingKeys || pgTailCeilingKeys != 8_000_000 {
		t.Fatalf("1 GiB gives %d keys, not between the least %d and the ceiling %d: the raise is not tested", oneGiB, pgTailDefaultMaxKeys, pgTailCeilingKeys)
	}
	// The MySQL and MariaDB budget does not move, whatever the memory.
	for _, h := range []uint64{0, 1 << 30, 8 << 30, 256 << 30} {
		if common, _ := tailBudgetFor("", "", h); common.Keys != tailDefaultMaxKeys || tailDefaultMaxKeys != 500_000 {
			t.Fatalf("host %d: the common default is %d keys, want 500000", h, common.Keys)
		}
	}
}

// countedTail is a tail that holds keys and counts bytes, for the judge.
type countedTail struct {
	keys  int
	bytes int64
}

func (c countedTail) Apply([]query.ResultRow) error                     { return nil }
func (c countedTail) PruneThrough(query.BinlogPos, uint64) (int, error) { return 0, nil }
func (c countedTail) Keys() int                                         { return c.keys }
func (c countedTail) Bytes() int64                                      { return c.bytes }
func (c countedTail) WriteFile(string) (int64, error)                   { return 0, nil }
func (c countedTail) WriteDelta(string) (int64, error)                  { return 0, nil }
func (c countedTail) PKColumns() []string                               { return nil }

// The keys bound of a PostgreSQL table, by default, refuses no tail the
// memory bound takes: past it, a tail counts more than the memory bound even
// were every key the smallest a tail counts. Where the memory is small the
// least count stands, as before.
func TestPGTailKeysBound_neverBeforeTheMemoryBound(t *testing.T) {
	for _, bytes := range []string{"512MiB", "1GiB", "1200MiB", "1300MiB"} {
		b, _ := pgTailBudgetFor("", bytes, 8<<30)
		k := &tailKeeper{budget: b}
		if b.Keys >= pgTailCeilingKeys {
			t.Fatalf("%q: %d keys, at the ceiling: not a case of this test", bytes, b.Keys)
		}
		over := countedTail{keys: b.Keys + 1, bytes: int64(b.Keys+1) * reconstruct.PGTailKeyBytesFloor}
		if over.bytes <= b.Bytes {
			t.Errorf("%q: a tail past %d keys counts %d bytes at the least, within the memory bound of %d", bytes, b.Keys, over.bytes, b.Bytes)
		}
		if why := k.judge(over, 0); why == "" {
			t.Errorf("%q: a tail past both bounds is not refused", bytes)
		}
	}
	// Above about 1342 MiB the ceiling holds: a tail of more keys is refused
	// for its count, though the memory bound would take it, so no whole file
	// written under the keeper's lock passes 8,000,000 rows.
	for _, bytes := range []string{"1400MiB", "4GiB", "64GiB"} {
		b, _ := pgTailBudgetFor("", bytes, 8<<30)
		if b.Keys != pgTailCeilingKeys {
			t.Fatalf("%q: %d keys, want the ceiling %d", bytes, b.Keys, pgTailCeilingKeys)
		}
		over := countedTail{keys: pgTailCeilingKeys + 1, bytes: int64(pgTailCeilingKeys+1) * reconstruct.PGTailKeyBytesFloor}
		if over.bytes > b.Bytes {
			t.Fatalf("%q: the case is not one the memory bound takes", bytes)
		}
		if why := (&tailKeeper{budget: b}).judge(over, 0); !strings.Contains(why, "BINTRAIL_SQL_TAIL_MAX_KEYS") {
			t.Errorf("%q: a tail past the ceiling: %q, want the keys bound's refusal", bytes, why)
		}
	}
}

// The case this was made for: two DELETEs of about a million rows of a
// TPROC-C order_line, 2,002,107 keys in one table's tail. Each such key
// counts about 500 bytes (reconstruct's TestPGGone_deletedKeyHeap logs the
// count): within a memory bound of 1200 MiB the table keeps its tail, which
// the count of 2,000,000 refused. Under a memory bound of 64 MiB a million
// such keys are refused, for the memory, not for the count.
func TestPGTailKeysBound_aMillionDeletes(t *testing.T) {
	const perKey = 500
	roomy, _ := pgTailBudgetFor("", "1200MiB", 8<<30)
	deletes := countedTail{keys: 2_002_107, bytes: 2_002_107 * perKey}
	if why := (&tailKeeper{budget: roomy}).judge(deletes, 0); why != "" {
		t.Fatalf("2,002,107 deleted keys within a memory bound of 1200 MiB refused: %s", why)
	}
	if was := (&tailKeeper{budget: tailBudget{Keys: pgTailDefaultMaxKeys, Bytes: roomy.Bytes}}).judge(deletes, 0); !strings.Contains(was, "BINTRAIL_SQL_TAIL_MAX_KEYS") {
		t.Fatalf("the count as it was, %d, takes 2,002,107 keys: %q", pgTailDefaultMaxKeys, was)
	}
	small, _ := pgTailBudgetFor("", "64MiB", 8<<30)
	million := countedTail{keys: 1_000_000, bytes: 1_000_000 * perKey}
	why := (&tailKeeper{budget: small}).judge(million, 0)
	if !strings.Contains(why, "BINTRAIL_SQL_TAIL_MAX_BYTES") {
		t.Fatalf("a million deleted keys under a memory bound of 64 MiB: %q, want the memory bound's refusal", why)
	}
	t.Logf("64 MiB: %s", why)
}
