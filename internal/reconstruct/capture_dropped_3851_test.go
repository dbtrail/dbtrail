package reconstruct

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
)

func TestCaptureDroppedSince_3851(t *testing.T) {
	anchor := &query.BinlogPos{File: "binlog.000005", Pos: 1000}
	since := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	ledger := func(body string) sql.NullString {
		return sql.NullString{Valid: true, String: `{"column_count_mismatch":` + body + `}`}
	}
	for _, c := range []struct {
		name   string
		skips  sql.NullString
		anchor *query.BinlogPos
		want   string // a part of the reason, "" for no refusal
	}{
		{"no ledger", sql.NullString{}, anchor, ""},
		{"an empty ledger", sql.NullString{Valid: true, String: "{}"}, anchor, ""},
		{"a ledger that does not parse", sql.NullString{Valid: true, String: "{not json"}, anchor, ""},
		{"another reason", sql.NullString{Valid: true, String: `{"row_map_failed":{"count":3,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.t"]}}`}, anchor, ""},
		{"a count of zero", ledger(`{"count":0,"last_at":"2026-12-01T13:00:00Z","tables":["s.t"]}`), anchor, ""},
		{"its own drop past the previous copy",
			ledger(`{"count":1,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":2000}}}`),
			anchor, "of this table after the previous copy (the newest at binlog.000005:2000)"},
		{"its own drop in a later file",
			ledger(`{"count":1,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000006","last_pos":4,"tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T13:00:00Z","file":"binlog.000006","pos":4}}}`),
			anchor, "binlog.000006:4"},
		{"its own drop at the previous copy's position",
			ledger(`{"count":1,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":1000,"tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":1000}}}`),
			anchor, ""},
		{"its own drop before, another table's after",
			ledger(`{"count":2,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.t","s.other"],"table_last":{"s.t":{"at":"2026-12-01T11:00:00Z","file":"binlog.000005","pos":500},"s.other":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":2000}}}`),
			anchor, ""},
		{"named with another case",
			ledger(`{"count":1,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["S.T"],"table_last":{"S.T":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":2000}}}`),
			anchor, "of this table"},
		{"only another table is named",
			ledger(`{"count":1,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.other"],"table_last":{"s.other":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":2000}}}`),
			anchor, ""},
		{"a list cut short, the unnamed drop after",
			ledger(`{"count":9,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.other"],"tables_truncated":true,"unnamed_last":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":2000}}`),
			anchor, "may be of this table"},
		{"a list cut short, the unnamed drop before",
			ledger(`{"count":9,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.other"],"tables_truncated":true,"unnamed_last":{"at":"2026-12-01T11:00:00Z","file":"binlog.000005","pos":500}}`),
			anchor, ""},
		{"an older ledger that names the table: the reason's newest drop",
			ledger(`{"count":2,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000,"tables":["s.t","s.other"]}`),
			anchor, "of this table"},
		{"an older ledger that names no table",
			ledger(`{"count":2,"last_at":"2026-12-01T13:00:00Z","last_file":"binlog.000005","last_pos":2000}`),
			anchor, "may be of this table"},
		{"no position to compare: the clock, after",
			ledger(`{"count":1,"last_at":"2026-12-01T12:30:00Z","tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T12:30:00Z"}}}`),
			anchor, "the newest at 2026-12-01T12:30:00Z"},
		{"no position to compare: the clock, within the margin before",
			ledger(`{"count":1,"last_at":"2026-12-01T11:58:00Z","tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T11:58:00Z"}}}`),
			anchor, "of this table"},
		{"no position to compare: the clock, well before",
			ledger(`{"count":1,"last_at":"2026-12-01T11:00:00Z","tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T11:00:00Z"}}}`),
			anchor, ""},
		{"another sequence of files: the clock",
			ledger(`{"count":1,"last_at":"2026-12-01T11:00:00Z","tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T11:00:00Z","file":"mysql-bin.000009","pos":2000}}}`),
			anchor, ""},
		{"a copy with no position: the clock",
			ledger(`{"count":1,"last_at":"2026-12-01T13:00:00Z","tables":["s.t"],"table_last":{"s.t":{"at":"2026-12-01T13:00:00Z","file":"binlog.000005","pos":2000}}}`),
			nil, "of this table"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := captureDroppedSince(c.skips, c.anchor, since, "s", "t")
			if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
				t.Errorf("captureDroppedSince = %q, want it to hold %q", got, c.want)
			}
		})
	}
}
