package shim

import (
	"strings"
	"testing"
	"time"
)

// #3215: on a connection that routes, a heavy statement the copy answers from
// the snapshot because a table cannot have its recent changes laid over it
// stays the copy's answer, and its warning reaches the client: one on the
// closing packet's count, and the port's own row for SHOW WARNINGS, which is
// not sent to MySQL.
func TestFreshSnapshotWarningOnARoutedConnection_3215(t *testing.T) {
	const note = "Answered from its snapshot of 2026-04-30 03:20:00 UTC without the newest captured changes: " +
		"the newest captured changes of the tables it reads (shop.t1) cannot all be laid over the snapshot now."
	r := &fakeRouter{toCopy: true, reason: "full scan"}
	res := oneCell("side", "VARCHAR", "copy")
	res.Note = note
	f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: res, updatedAt: time.Now()}}
	h, conn := notedRouting(t, r, f, false)
	out, err := h.HandleQuery(scanStmt)
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, out); got != "copy" {
		t.Fatalf("answered by %s, want the copy", got)
	}
	h.ReleaseResult()
	if conn.warnings != 1 {
		t.Errorf("warning count %d, want 1", conn.warnings)
	}
	sw, err := h.HandleQuery("SHOW WARNINGS")
	if err != nil {
		t.Fatal(err)
	}
	rows := warningRows(t, sw)
	if len(rows) != 1 || !strings.HasSuffix(rows[0], "|1105|"+note) {
		t.Errorf("SHOW WARNINGS %q, want the copy's warning", rows)
	}
	if len(r.forwarded) != 0 {
		t.Errorf("forwarded %q: the statement and its warnings are the copy's", r.forwarded)
	}
}
