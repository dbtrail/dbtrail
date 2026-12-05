package shim

import (
	"context"
	"testing"
	"time"
)

// The warning count of rows MySQL sent is on the connection until their
// answer is written and no longer: what the port answers next by itself does
// not carry it. With the note of who answered, and without.
func TestForwardedWarnings_notCarriedOver_3457(t *testing.T) {
	for _, note := range []bool{false, true} {
		r := &fakeRouter{reason: "cheap", answer: mysqlWarnings(2, false)}
		f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{updatedAt: time.Now()}}
		h, conn := notedRouting(t, r, f, note)
		h.BindRouter(r, RouterConfig{MaxCopyAge: noteTimeout, Status: func(context.Context) [][2]string { return [][2]string{{"server", "x"}} }})
		want := uint16(2)
		if note {
			want = 3
		}
		for range 2 {
			if _, err := h.HandleQuery(cheapStmt); err != nil {
				t.Fatal(err)
			}
			if conn.warnings != want {
				t.Errorf("note %v: the rows' count is %d, want %d", note, conn.warnings, want)
			}
			h.ReleaseResult()
			if conn.warnings != 0 {
				t.Errorf("note %v: once the answer is written the count is still %d", note, conn.warnings)
			}
			if _, err := h.HandleQuery("SHOW ROUTER STATUS"); err != nil || conn.warnings != 0 {
				t.Errorf("note %v: SHOW ROUTER STATUS carries %d warnings, %v", note, conn.warnings, err)
			}
		}
	}
}

// What the copy says of its own answer stays as it was, right after rows of
// MySQL's with warnings too: kept once the answer is written.
func TestForwardedWarnings_copyUnchanged_3457(t *testing.T) {
	r := &fakeRouter{reason: "cheap", answer: mysqlWarnings(2, false)}
	res := oneCell("side", "VARCHAR", "copy")
	res.Note = "from an earlier copy"
	f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: res, updatedAt: time.Now()}}
	h, conn := notedRouting(t, r, f, false)
	if _, err := h.HandleQuery(cheapStmt); err != nil || conn.warnings != 2 {
		t.Fatalf("MySQL's rows: count %d, %v", conn.warnings, err)
	}
	h.ReleaseResult()
	r.toCopy, r.reason = true, "full scan"
	out, err := h.HandleQuery(scanStmt)
	if err != nil || firstCell(t, out) != "copy" {
		t.Fatalf("not the copy's answer: %v", err)
	}
	h.ReleaseResult()
	if conn.warnings != 1 {
		t.Errorf("the copy's count is %d, want 1", conn.warnings)
	}
}
