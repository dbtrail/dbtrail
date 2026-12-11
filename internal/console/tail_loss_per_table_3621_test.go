package console

import (
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/status"
)

// #3621: the tail of a table is refused over the events capture dropped of
// THAT table, not over those of any table of the server. A table capture
// leaves out (no primary key, a column of an extension type) has each of its
// writes counted in the ledger, and one such write used to take the newest
// changes away from every other table.
func TestTableTailCaptureLoss(t *testing.T) {
	read := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	after, before := read.Add(time.Minute), read.Add(-time.Minute)
	type entry struct {
		Count     int64     `json:"count"`
		LastAt    time.Time `json:"last_at"`
		Tables    []string  `json:"tables,omitempty"`
		Truncated bool      `json:"tables_truncated,omitempty"`
	}
	ledger := func(entries map[string]entry) sql.NullString {
		doc, err := json.Marshal(entries)
		if err != nil {
			t.Fatal(err)
		}
		return sql.NullString{String: string(doc), Valid: true}
	}
	one := func(e entry) sql.NullString {
		return ledger(map[string]entry{"table_excluded_from_snapshot": e})
	}
	for _, c := range []struct {
		name    string
		skips   sql.NullString
		refused bool
	}{
		{name: "an empty ledger", skips: sql.NullString{String: "{}", Valid: true}},
		{name: "a drop of this table since the read", skips: one(entry{1, after, []string{"shop.plain"}, false}), refused: true},
		{name: "a drop of this table at the read's own instant", skips: one(entry{1, read, []string{"shop.plain"}, false}), refused: true},
		{name: "a drop of this table before the read, which the read covers", skips: one(entry{1, before, []string{"shop.plain"}, false})},
		{name: "a drop of this table with no time", skips: one(entry{1, time.Time{}, []string{"shop.plain"}, false}), refused: true},
		{name: "a drop of another table of the schema", skips: one(entry{2, after, []string{"shop.nokey"}, false})},
		{name: "a drop of another table with no time", skips: one(entry{2, time.Time{}, []string{"shop.nokey"}, false})},
		{name: "a drop of a table of the same name in another schema", skips: one(entry{2, after, []string{"shop2.plain"}, false})},
		{name: "a drop of a table this one's name starts", skips: one(entry{2, after, []string{"shop.plain2"}, false})},
		{name: "a drop of a table whose name starts this one's", skips: one(entry{2, after, []string{"shop.plai"}, false})},
		{name: "a drop of a table in a schema this one's name starts", skips: one(entry{2, after, []string{"shop2.plain", "sho.plain"}, false})},
		{name: "this table in another case: names compare without case", skips: one(entry{1, after, []string{"Shop.PLAIN"}, false}), refused: true},
		{name: "several tables, this one among them", skips: one(entry{5, after, []string{"shop.nokey", "shop.plain", "shop.devices"}, false}), refused: true},
		{name: "several tables, this one not among them", skips: one(entry{5, after, []string{"shop.nokey", "shop.devices", "other.plain"}, false})},
		{name: "other tables, the list cut short", skips: one(entry{9, after, []string{"shop.nokey"}, true}), refused: true},
		{name: "a ledger from before the list of tables", skips: one(entry{3, after, nil, false}), refused: true},
		{name: "a ledger from before the list of tables, the drop before the read", skips: one(entry{3, before, nil, false})},
		{name: "a count of zero", skips: one(entry{0, after, []string{"shop.plain"}, false})},
		{name: "two reasons, one names this table", skips: ledger(map[string]entry{
			"table_excluded_from_snapshot": {4, after, []string{"shop.nokey"}, false},
			"row_map_failed":               {1, after, []string{"shop.plain"}, false}}), refused: true},
		{name: "two reasons, neither names this table", skips: ledger(map[string]entry{
			"table_excluded_from_snapshot": {4, after, []string{"shop.nokey"}, false},
			"table_not_in_snapshot":        {1, after, []string{"shop.new"}, false}})},
		{name: "another table's drop beside a reason that names no table", skips: ledger(map[string]entry{
			"table_excluded_from_snapshot": {4, after, []string{"shop.nokey"}, false},
			"statement_format_dml":         {1, after, nil, false}}), refused: true},
		{name: "a previous ledger that could not be read", skips: ledger(map[string]entry{
			"unreadable_previous_ledger": {1, after, nil, false}}), refused: true},
		{name: "this table's drop before the read, another's since: one entry dates only its newest", skips: one(entry{2, after, []string{"shop.plain", "shop.nokey"}, false}), refused: true},
		{name: "a ledger that does not parse", skips: sql.NullString{String: "{", Valid: true}, refused: true},
		{name: "no ledger", skips: sql.NullString{}, refused: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := &status.StreamStateInfo{Mode: "position", GapColumnsPresent: true, CaptureSkips: c.skips}
			why := tableTailCaptureLoss(st, read, "shop", "plain")
			if (why != "") != c.refused {
				t.Fatalf("tableTailCaptureLoss = %q, want refused=%v", why, c.refused)
			}
			// What refuses one table refuses the question asked of all of them.
			if all := tailCaptureLoss(st, read); c.refused && all == "" {
				t.Errorf("refused for the table and not for every table")
			}
		})
	}

	// A name with a dot in it: schema "a.b", table "c" and schema "a", table
	// "b.c" read alike in the ledger, so a drop of one refuses both.
	dotted := &status.StreamStateInfo{GapColumnsPresent: true, CaptureSkips: one(entry{1, after, []string{"a.b.c"}, false})}
	for _, n := range [][2]string{{"a.b", "c"}, {"a", "b.c"}} {
		if tableTailCaptureLoss(dotted, read, n[0], n[1]) == "" {
			t.Errorf("%q.%q: a drop the ledger may mean this table by must refuse", n[0], n[1])
		}
	}

	// Names as MySQL compares identifiers: the Turkish dotted İ, and the
	// dotless ı, are the same letter as i and I, which strings.EqualFold does
	// not know. A binary log and a copy that spell such a name differently
	// are still about one table; a name that differs by another letter, or
	// by an accent, is another table.
	for _, c := range []struct {
		ledger, schema, table string
		refused               bool
	}{
		{"shop.İx", "shop", "ix", true},
		{"shop.ix", "shop", "İx", true},
		{"shop.İx", "shop", "IX", true},
		{"shop.ıx", "shop", "Ix", true},
		{"shop.Ix", "shop", "ıx", true},
		{"İ.plain", "i", "plain", true},
		{"shop.İx", "shop", "iy", false},
		{"shop.ıx", "shop", "ax", false},
		{"shop.éx", "shop", "ex", false},
	} {
		st := &status.StreamStateInfo{GapColumnsPresent: true, CaptureSkips: one(entry{1, after, []string{c.ledger}, false})}
		if why := tableTailCaptureLoss(st, read, c.schema, c.table); (why != "") != c.refused {
			t.Errorf("a drop of %q, asked of %s.%s: %q, want refused=%v", c.ledger, c.schema, c.table, why, c.refused)
		}
	}

	// What is not in the ledger is of every table, whatever the ledger names.
	other := one(entry{2, before, []string{"shop.nokey"}, false})
	for name, c := range map[string]struct {
		st      *status.StreamStateInfo
		refused bool
	}{
		"no capture on record":                 {nil, true},
		"an index without the loss columns":    {&status.StreamStateInfo{CaptureSkips: other}, true},
		"a binlog gap since the read":          {&status.StreamStateInfo{GapColumnsPresent: true, CaptureSkips: other, GapLostAt: sql.NullTime{Time: after, Valid: true}}, true},
		"a binlog gap before the read":         {&status.StreamStateInfo{GapColumnsPresent: true, CaptureSkips: other, GapLostAt: sql.NullTime{Time: before, Valid: true}}, false},
		"another table's drop before the read": {&status.StreamStateInfo{GapColumnsPresent: true, CaptureSkips: other}, false},
	} {
		if why := tableTailCaptureLoss(c.st, read, "shop", "plain"); (why != "") != c.refused {
			t.Errorf("%s: %q, want refused=%v", name, why, c.refused)
		}
	}
}

// The question about every table is as it was: any drop since the read.
func TestTailCaptureLoss_everyTableStillRefusesOnAnyDrop(t *testing.T) {
	read := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	st := &status.StreamStateInfo{GapColumnsPresent: true, CaptureSkips: sql.NullString{Valid: true,
		String: `{"table_excluded_from_snapshot":{"count":2,"last_at":"2026-12-11T15:00:01Z","tables":["shop.nokey"]}}`}}
	if tailCaptureLoss(st, read) == "" {
		t.Error("a drop of any table since the read must refuse the question about all of them")
	}
	if why := tableTailCaptureLoss(st, read, "shop", "plain"); why != "" {
		t.Errorf("shop.plain is refused over a drop of shop.nokey: %q", why)
	}
	if tableTailCaptureLoss(st, read, "shop", "nokey") == "" {
		t.Error("shop.nokey's own drop must refuse its tail")
	}
}
