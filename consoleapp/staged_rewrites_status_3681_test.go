package consoleapp

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The tables a refresh took from a rewrite the background job prepared
// (#3681) reach the run's status, which the console's refresh note reads, and
// a later run that took none does not keep the count of the one before: the
// status slot is reused from run to run.
func TestStagedRewritesReachTheStatus_3681(t *testing.T) {
	tally := countReuse([]*reconstruct.TableReport{
		{Schema: "shop", Table: "big", DeltaStagedAdopted: "/snap/.rewrite/shop/big/x"},
		{Schema: "shop", Table: "small"},
		{Schema: "shop", Table: "same", CarriedForward: true, CarriedByLink: true},
		nil,
	})
	if tally.stagedAdopted != 1 || tally.reused != 1 {
		t.Fatalf("staged %d reused %d; want 1 and 1", tally.stagedAdopted, tally.reused)
	}
	var st console.BaselineStatus
	applyFoldStatus(&st, 3, 0, tally, nil)
	if st.StagedRewrites != 1 {
		t.Fatalf("status StagedRewrites %d; want 1", st.StagedRewrites)
	}
	applyFoldStatus(&st, 3, 0, countReuse([]*reconstruct.TableReport{{Schema: "shop", Table: "small"}}), nil)
	if st.StagedRewrites != 0 {
		t.Errorf("a run that took no prepared rewrite keeps %d from the run before", st.StagedRewrites)
	}
}
