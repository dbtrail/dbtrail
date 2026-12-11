//go:build integration

package console

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3621 against a real index: events capture dropped of ANOTHER table (one it
// leaves out: no primary key, a column of an extension type) leave a table's
// tail standing, and its newest changes keep coming; a dropped event of the
// table itself, or one the ledger does not place, still ends it.
func TestIntegrationTailSource_droppedEventsOfAnotherTable(t *testing.T) {
	ctx := context.Background()
	r, k := newTailRig(t)
	hourAgo := time.Now().UTC().Add(-time.Hour)
	now := time.Now().UTC().Format(time.RFC3339)
	ledger := func(tables string) string {
		return `{"table_excluded_from_snapshot":{"count":2,"last_at":"` + now + `"` + tables + `}}`
	}
	setLedger := func(doc string) {
		t.Helper()
		testutil.MustExec(t, r.db, "UPDATE stream_state SET capture_skips = ? WHERE id = 1", doc)
	}
	defer setLedger("{}")

	tbl := r.table(nil) // one row: 1=new
	r.change(tbl.Table, event.EventUpdate, "1", "first", "binlog.000020", 100, hourAgo)
	got, err := settledRefresh(t, ctx, k, []views.BaselineTable{tbl})
	if _, ok := got[tailKey("shop", tbl.Table)]; err != nil || !ok {
		t.Fatalf("no tail to begin with: %v", err)
	}

	// A write to a table capture leaves out, then a change of this one.
	setLedger(ledger(`,"tables":["shop.nokey"]`))
	r.change(tbl.Table, event.EventUpdate, "1", "second", "binlog.000020", 200, time.Now().UTC())
	got, err = settledRefresh(t, ctx, k, []views.BaselineTable{tbl})
	v, ok := got[tailKey("shop", tbl.Table)]
	if err != nil || !ok {
		t.Fatalf("a dropped event of shop.nokey ended the tail of shop.%s (%v)", tbl.Table, err)
	}
	if s := strings.Join(merged(t, tbl, v), ","); s != "1=second" {
		t.Fatalf("the change after the other table's dropped event is not in the tail: merged %s", s)
	}

	// The same ledger entry once it names the table too, then one that names
	// no table (a ledger from before the list), then one cut short. Each on a
	// table of its own, whose tail stands over the other table's drop first.
	for name, tables := range map[string]func(table string) string{
		"this table named":   func(table string) string { return `,"tables":["shop.nokey","shop.` + table + `"]` },
		"no table named":     func(string) string { return "" },
		"the list cut short": func(string) string { return `,"tables":["shop.nokey"],"tables_truncated":true` },
	} {
		tbl := r.table(nil)
		r.change(tbl.Table, event.EventUpdate, "1", "x", "binlog.000021", 100, hourAgo)
		setLedger(ledger(`,"tables":["shop.nokey"]`))
		got, err := settledRefresh(t, ctx, k, []views.BaselineTable{tbl})
		if _, ok := got[tailKey("shop", tbl.Table)]; err != nil || !ok {
			t.Fatalf("%s: no tail to begin with: %v", name, err)
		}
		setLedger(ledger(tables(tbl.Table)))
		got, err = settledRefresh(t, ctx, k, []views.BaselineTable{tbl})
		if _, ok := got[tailKey("shop", tbl.Table)]; err != nil || ok {
			t.Fatalf("%s: still a tail (%v)", name, err)
		}
	}
}
