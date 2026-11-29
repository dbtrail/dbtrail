package console

import (
	"strings"
	"testing"
)

// A PostgreSQL table refused for the delta beside its file is said in words
// of its own: one that holds keys wrongly needs a full read, one whose check
// could not run is tried again, and neither reads as a plain "refused".
func TestRefusedTableRows_pgChain(t *testing.T) {
	bad := RefusedTable{"public.orders", "refused-bad-chain",
		"carry public.orders forward unchanged: public.orders: the table file and its delta together hold 1 key more than once (1 row too many): a row the delta replaces or deletes was not taken away from the file; the table would be published as its file and that delta as they are (the index holds no change since its file to write it again from), so it is not published"}
	unv := RefusedTable{"public.items", "refused-unverified",
		"carry public.items forward unchanged: public.items: could not verify the delta beside its file: Out of Memory Error; the next update tries again"}
	got := wordsFor(t, []string{statusDoc(t, BaselineStatus{State: "failed", Tables: 3, Refused: 2, RefusedTables: []RefusedTable{bad, unv}})})
	if got[0] == nil || len(got[0].Rows) != 2 {
		t.Fatalf("rows: %+v", got[0])
	}
	for _, r := range got[0].Rows {
		t.Logf("%s | %s | %s | %s", r.Name, r.What, r.Fix, r.Reason)
	}
	b, u := got[0].Rows[0], got[0].Rows[1]
	if b.What != "delta holds keys wrongly" || !strings.Contains(b.Fix, "full read") {
		t.Errorf("the bad chain reads %q / %q", b.What, b.Fix)
	}
	if u.What != "delta could not be checked" || !strings.Contains(u.Fix, "next update") {
		t.Errorf("the unverified chain reads %q / %q", u.What, u.Fix)
	}
	if !strings.Contains(b.Reason, "1 key more than once") || !strings.Contains(u.Reason, "Out of Memory") {
		t.Errorf("the reasons: %q / %q", b.Reason, u.Reason)
	}
}
