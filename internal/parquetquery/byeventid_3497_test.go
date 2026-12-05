package parquetquery

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
)

// #3497: the archives are read by the same window as the live index. A
// window by id compares ids, never the binlog positions of two servers.
func TestBuildFilters_byEventID_3497(t *testing.T) {
	since := time.Date(2026, 12, 4, 14, 10, 0, 0, time.UTC)
	opts := query.Options{
		Schema: "shop", Table: "writes", Since: &since,
		SincePos: &query.BinlogPos{File: "binlog.000007", Pos: 200}, UntilPos: &query.BinlogPos{File: "binlog.000005", Pos: 1100},
		ByEventID: true, SinceEventID: 10, UntilEventID: 30,
	}
	where, args := buildFilters(opts, nil)
	all := strings.Join(where, " AND ")
	if strings.Contains(all, "binlog_file") || strings.Contains(all, "start_pos") || strings.Contains(all, "end_pos") {
		t.Errorf("an archive read by id still compares positions: %s", all)
	}
	if !slices.Contains(where, "event_id > ?") || !slices.Contains(where, "event_id <= ?") {
		t.Errorf("an archive read by id lacks its id bounds: %v", where)
	}
	if i, j := slices.Index(args, any(int64(10))), slices.Index(args, any(int64(30))); i < 0 || j < i {
		t.Errorf("binds %v: want the floor 10 before the cut 30", args)
	}
	if !slices.Contains(where, "event_timestamp >= ?") {
		t.Errorf("an archive read by id lost its coarse time floor: %v", where)
	}

	opts.ByEventID = false
	where, _ = buildFilters(opts, nil)
	all = strings.Join(where, " AND ")
	if !strings.Contains(all, "binlog_file > ?") || !strings.Contains(all, "end_pos <= ?") || strings.Contains(all, "event_id") {
		t.Errorf("control: an archive read by position: %s", all)
	}
}
