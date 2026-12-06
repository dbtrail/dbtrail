package console

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/status"
)

// status3547Position is a clean capture in position mode.
var status3547Position = status.StreamStateInfo{Mode: "position", GapColumnsPresent: true,
	CaptureSkips: sql.NullString{String: "{}", Valid: true}}

var zeroTime3547 = time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)

// #3547: the router and fresh mode ask copyUnchangedAt, each with its own
// loss rule, log lines and limiter. The router's lines are what they were
// before fresh mode asked too, byte for byte; fresh mode's say the warning
// is kept; and a fault logged for fresh mode does not quiet the router's
// next one, which a shared limiter would do for a minute.
func TestUnchangedProofs_3547(t *testing.T) {
	s := &Server{}
	router, fresh := s.routerUnchangedProof(), s.freshNoteUnchangedProof()
	if router.footerFault != "Engine Routing: a snapshot file's footer could not be read; statements over its table are not vouched for and follow the age rule" ||
		router.indexFault != "Engine Routing: the index could not answer whether a statement's tables changed since their snapshot; such statements are not vouched for and follow the age rule" {
		t.Errorf("the router's log lines changed:\n%q\n%q", router.footerFault, router.indexFault)
	}
	for _, line := range []string{fresh.footerFault, fresh.indexFault} {
		if !strings.HasPrefix(line, "fresh mode: ") || !strings.Contains(line, "keeps the warning that no change was captured yet") || strings.Contains(line, "Engine Routing") {
			t.Errorf("a fresh-mode log line does not say where it comes from: %q", line)
		}
	}
	if router.faults != &s.copyFaults || fresh.faults != &s.freshNoteFaults || router.faults == fresh.faults {
		t.Fatal("the router and fresh mode must each log on their own limiter")
	}
	fresh.faults.warn("srv", fresh.indexFault)
	s.copyFaults.mu.Lock()
	_, quieted := s.copyFaults.last["srv"]
	s.copyFaults.mu.Unlock()
	if quieted {
		t.Error("a fresh-mode fault quieted the router's limiter")
	}
	if router.lossSince == nil || fresh.lossSince == nil {
		t.Fatal("no loss rule")
	}
	// The router compares GTID sets; fresh mode's stamp is written in
	// position mode too.
	if got := router.lossSince(&status3547Position, zeroTime3547); !strings.Contains(got, "GTID mode") {
		t.Errorf("router's loss rule on a position-mode capture: %q, want the GTID refusal", got)
	}
	if got := fresh.lossSince(&status3547Position, zeroTime3547); got != "" {
		t.Errorf("fresh mode's loss rule on a position-mode capture: %q, want none", got)
	}
}
