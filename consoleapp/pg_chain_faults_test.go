package consoleapp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A PostgreSQL table written again row by row because the delta beside its
// file held keys wrongly (or could not be checked) is counted on the run's
// status and on its history record, so the run says it even when it
// published.
func TestChainFaultsReachStatusAndHistory(t *testing.T) {
	tally := countReuse([]*reconstruct.TableReport{
		{Schema: "public", Table: "a", PG: true, PGChainFault: "the delta was not folded into its file: the table file and its delta together hold 1 key more than once (1 row too many)"},
		{Schema: "public", Table: "b", PG: true},
		nil,
	})
	if tally.chainFaults != 1 {
		t.Fatalf("%d tables counted; want 1", tally.chainFaults)
	}
	rec := foldRunCounts(console.BaselineRunRecord{}, 2, 0, tally)
	var st console.BaselineStatus
	applyFoldStatus(&st, 2, 0, tally, nil)
	if rec.ChainFaults != 1 || st.ChainFaults != 1 {
		t.Fatalf("record %d, status %d; want 1 and 1", rec.ChainFaults, st.ChainFaults)
	}
	for _, v := range []any{rec, st} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"chain_faults":1`) {
			t.Fatalf("%s lacks chain_faults", raw)
		}
	}
}
