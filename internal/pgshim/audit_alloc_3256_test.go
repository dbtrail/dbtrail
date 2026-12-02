package pgshim

import (
	"runtime"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/audittest"
)

// auditBind is a statement with one text argument of n bytes, as a
// portal bound on the source gets it.
func auditBind(n int) (*preparedStatement, *pgproto3.Bind) {
	const stmt = "SELECT n FROM t WHERE note = $1"
	tmpl, perr := splitParams(stmt)
	if perr != nil {
		panic(perr.msg)
	}
	st := &preparedStatement{query: stmt, tmpl: tmpl, paramOIDs: []uint32{oidText}}
	return st, &pgproto3.Bind{Parameters: [][]byte{[]byte(strings.Repeat("x", n))}}
}

// With no audit sink, binding a portal on the source does none of the work
// of its audit text: nothing is decoded, written in or listed (#3256).
func TestPortalAuditText_nothingWithAuditingOff(t *testing.T) {
	ext.SetAuditSink(nil)
	st, m := auditBind(1 << 20)
	allocs := testing.AllocsPerRun(20, func() {
		if text, params := portalAuditText(st, m); text != "" || params != "" {
			t.Fatalf("audit text with auditing off: %d bytes, params %q", len(text), params)
		}
	})
	if allocs != 0 {
		t.Errorf("%v allocations per Bind with auditing off, want 0", allocs)
	}
}

// With a sink, an argument too long to be written in is not: the record
// lists it cut, and the work does not grow with its size (#3256).
func TestPortalAuditText_aLongArgumentIsNotWrittenIn(t *testing.T) {
	audittest.Install(t)
	st, m := auditBind(32 << 20)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	text, params := portalAuditText(st, m)
	runtime.ReadMemStats(&after)
	if text != st.query || !strings.HasSuffix(params, "... (33554432 bytes)") {
		t.Errorf("a 32 MB argument: text %q, params ending %q", text, params[max(0, len(params)-40):])
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Errorf("%d bytes allocated for the audit text of a 32 MB argument, want under 1 MB", grew)
	}
	// One that fits is written in, as the copy's record names it.
	st, m = auditBind(10)
	if text, params := portalAuditText(st, m); strings.Contains(text, "$1") || !strings.Contains(text, "xxxxxxxxxx") || params != "" {
		t.Errorf("a short argument: text %q, params %q", text, params)
	}
}
