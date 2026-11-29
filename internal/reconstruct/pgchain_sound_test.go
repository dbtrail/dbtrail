package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// The memory of chains found sound is per table. Two tables of the same
// shape, empty in the snapshot, can have files whose base IDs are alike; the
// run that names a pair carries 8 random bytes, so two real writes do not
// share it, but nothing in the memory may rest on that: a footer alike on two
// tables (the same base, the same run) still has the second table checked.
func TestPGChainSoundIsRememberedPerTable(t *testing.T) {
	pgCheckedChains.Clear()
	t.Cleanup(func() { pgCheckedChains.Clear() })
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	cols := []string{"id", "status"}
	footer := map[string]string{pgdelta.MetaKeyBase: "base-alike", pgdelta.MetaKeyRun: "20261129T120000Z-0000000000000000"}
	chain := func(table string, lose bool) (string, []string, []string) {
		base := filepath.Join(t.TempDir(), "public", table+".parquet")
		writeDupBase(t, base, cols, dupRow{sp("1"), sp("a")})
		at := int64(0)
		if lose {
			at = -1
		}
		d, r := writeDupPair(t, base, 0, cols, []string{"id"}, dupChange{row: dupRow{sp("1"), sp("b")}, at: at})
		return base, []string{d}, []string{r}
	}
	base, dead, rows := chain("a", false)
	if fault := pgChainSound(ctx, duck, pgKeyCheck{"public", "a", []string{"id"}}, base, dead, rows, footer); fault != nil {
		t.Fatalf("the sound chain: %v", fault)
	}
	base, dead, rows = chain("b", true)
	if fault := pgChainSound(ctx, duck, pgKeyCheck{"public", "b", []string{"id"}}, base, dead, rows, footer); fault == nil || fault.twice != 1 {
		t.Fatalf("the bad chain of another table with the same footer: %v; want it checked and found", fault)
	}
	// A marked chain is not checked.
	marked := map[string]string{pgPairMetaKeyChecked: "1"}
	if fault := pgChainSound(ctx, duck, pgKeyCheck{"public", "b", nil}, base, dead, rows, marked); fault != nil {
		t.Fatalf("a marked chain: %v", fault)
	}
}

// The refusals are named and say what they found and what to do: a bad
// chain gives its counts, the daily full read the schedule takes and the
// command; one that could not be checked gives its cause, says the next
// update tries again, and claims no fault and asks for no snapshot.
func TestPGChainRefusalWords(t *testing.T) {
	bad := &pgChainRefusal{schema: "public", table: "orders", why: "the index holds no change since its file to write the table from",
		fault: &pgChainKeysError{twice: 2, extra: 3, gone: 1, goneRows: 1}}
	unverified := &pgChainRefusal{schema: "public", table: "orders", why: "the index holds no change since its file to write the table from",
		fault: &pgChainKeysError{err: errors.New("Out of Memory Error: could not allocate block")}}
	wrapped := fmt.Errorf("carry public.orders forward unchanged: %w", bad)
	if !errors.Is(wrapped, ErrPGBadChain) || errors.Is(wrapped, ErrPGChainUnverified) {
		t.Fatal("a bad chain's refusal is not ErrPGBadChain alone")
	}
	if !errors.Is(fmt.Errorf("x: %w", unverified), ErrPGChainUnverified) || errors.Is(unverified, ErrPGBadChain) {
		t.Fatal("an unverified chain's refusal is not ErrPGChainUnverified alone")
	}
	var keys *pgChainKeysError
	if !errors.As(wrapped, &keys) || keys.twice != 2 {
		t.Fatal("the counts do not travel with the refusal")
	}
	b := bad.Error()
	t.Logf("bad: %s", b)
	for _, want := range []string{"public.orders", "hold 2 keys more than once (3 rows too many)", "still hold 1 key the delta deletes (1 row)",
		"so it is not published", "at most once a day", "`bintrail-pg baseline`"} {
		if !strings.Contains(b, want) {
			t.Errorf("the bad chain's refusal lacks %q", want)
		}
	}
	u := unverified.Error()
	t.Logf("unverified: %s", u)
	for _, want := range []string{"public.orders", "could not verify", "Out of Memory Error", "the next update tries again"} {
		if !strings.Contains(u, want) {
			t.Errorf("the unverified refusal lacks %q", want)
		}
	}
	for _, claim := range []string{"more than once", "snapshot", "bintrail-pg baseline", "once a day"} {
		if strings.Contains(u, claim) {
			t.Errorf("the unverified refusal claims %q", claim)
		}
	}
	// The page keeps 300 characters of a reason: the counts are in them.
	if r := []rune(b); len(r) > 300 && !strings.Contains(string(r[:300]), "hold 2 keys more than once") {
		t.Errorf("the counts are past the first 300 characters: %s", b)
	}
}

// RefreshOutcomes names both refusals apart from the generic one, and says
// on a refreshed table that it was written row by row because of a fault.
func TestRefreshOutcomesPGChain(t *testing.T) {
	bad := fmt.Errorf("carry: %w", &pgChainRefusal{schema: "public", table: "a", why: "w", fault: &pgChainKeysError{twice: 1, extra: 1}})
	unv := fmt.Errorf("carry: %w", &pgChainRefusal{schema: "public", table: "b", why: "w", fault: &pgChainKeysError{err: errors.New("disk full")}})
	reports := []*TableReport{{Schema: "public", Table: "c", PG: true, PGChainFault: "the pair 3 was not published: the table file and its delta together hold 1 key more than once (1 row too many)"}}
	out := RefreshOutcomes([]string{"public.a", "public.b", "public.c"}, reports,
		[]TableFailure{{Schema: "public", Table: "a", Err: bad}, {Schema: "public", Table: "b", Err: unv}})
	want := []string{RefreshVerdictRefusedBadChain, RefreshVerdictRefusedUnverified, RefreshVerdictRefreshed}
	for i, o := range out {
		if o.Verdict != want[i] {
			t.Errorf("%s: %s, want %s", o.Table, o.Verdict, want[i])
		}
	}
	if !out[0].Refused() || !out[1].Refused() || out[2].Refused() {
		t.Error("the two refusals must stop the run, the rewrite must not")
	}
	if !strings.Contains(out[2].Detail, "written again in full, row by row") || !strings.Contains(out[2].Detail, "1 key more than once") {
		t.Errorf("the rewritten table's detail: %q", out[2].Detail)
	}
}
