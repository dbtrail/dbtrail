//go:build integration

package streamrun

import (
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/parser"
)

// GTID mode, an ALTER TABLE with nothing after it: its end is saved, by the
// early save and by the interval's, without waiting for the next transaction
// (#3749). No row follows an ALTER TABLE under its GTID, so the set that
// holds it names nothing the index lacks. Before, the save waited for the
// next transaction's start, and on a source doing nothing it never came.
func TestIntegrationAlterTableEndIsSaved_3749(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval time.Duration
	}{
		{"early save", time.Hour},
		{"interval", 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setCommitWithin(t, 20*time.Millisecond)
			setCheckpointSoonest(t, 10*time.Millisecond)
			idx, db := floorIndex(t, 1000)
			l := startLoop(t, idx, db, gtidState(t), tc.interval, "alter-saved-"+tc.name)
			l.send(t, parser.Event{EventType: parser.EventGTID, BinlogFile: "binlog.000007", EndPos: 150, GTID: atomicGTID})
			l.send(t, parser.Event{EventType: parser.EventDDL, DDLType: parser.DDLAlterTable, BinlogFile: "binlog.000007", EndPos: 250, GTID: atomicGTID,
				Schema: "testdb", Table: "orders"})
			waitSaved(t, db, 250, 5*time.Second)
			st, err := loadStreamState(db)
			if err != nil {
				t.Fatalf("loadStreamState: %v", err)
			}
			if st == nil || st.gtidSet != atomicGTID {
				t.Fatalf("the saved set after the ALTER TABLE is %+v, want %s", st, atomicGTID)
			}
			l.finish(t)
		})
	}
}
