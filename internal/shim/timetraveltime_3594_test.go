package shim

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// The declarations a schema snapshot records (COLUMN_TYPE, as MySQL
// reports it) read as how a DATE, DATETIME, TIMESTAMP or TIME column of a
// time-travel answer prints (#3594). A declaration this cannot read counts
// as not recorded (-1), never as "no digits": read as 0 it would drop a
// fraction.
func TestTimePrintOf(t *testing.T) {
	for _, c := range []struct {
		dataType, columnType string
		want                 timePrint
		isTime               bool
	}{
		{"datetime", "datetime", timePrint{kind: kindDatetime, digits: 0}, true},
		{"datetime", "datetime(0)", timePrint{kind: kindDatetime, digits: 0}, true},
		{"datetime", "datetime(3)", timePrint{kind: kindDatetime, digits: 3}, true},
		{"DATETIME", "DATETIME(6)", timePrint{kind: kindDatetime, digits: 6}, true},
		{"timestamp", "  timestamp(2)  ", timePrint{kind: kindDatetime, digits: 2}, true},
		{"timestamp", "timestamp", timePrint{kind: kindDatetime, digits: 0}, true},
		{"time", "time(4)", timePrint{kind: kindTime, digits: 4}, true},
		{"time", "time", timePrint{kind: kindTime, digits: 0}, true},
		{"date", "date", timePrint{kind: kindDate}, true},
		// Not recorded, or not a shape this reads.
		{"datetime", "", timePrint{kind: kindDatetime, digits: -1}, true},
		{"datetime", "datetime(7)", timePrint{kind: kindDatetime, digits: -1}, true},
		{"datetime", "datetime(x)", timePrint{kind: kindDatetime, digits: -1}, true},
		{"datetime", "datetime(", timePrint{kind: kindDatetime, digits: -1}, true},
		{"datetime", "datetime(-1)", timePrint{kind: kindDatetime, digits: -1}, true},
		{"datetime", "int", timePrint{kind: kindDatetime, digits: -1}, true},
		{"datetime", "timestamp(6)", timePrint{kind: kindDatetime, digits: -1}, true},
		{"time", "datetime(6)", timePrint{kind: kindTime, digits: -1}, true},
		// Not a date or a time.
		{"int", "int", timePrint{}, false},
		{"year", "year", timePrint{}, false},
		{"varchar", "varchar(6)", timePrint{}, false},
		{"", "", timePrint{}, false},
	} {
		got, ok := timePrintOf(metadata.ColumnMeta{Name: "c", DataType: c.dataType, ColumnType: c.columnType})
		if ok != c.isTime || got != c.want {
			t.Errorf("timePrintOf(%q, %q) = %+v, %v; want %+v, %v", c.dataType, c.columnType, got, ok, c.want, c.isTime)
		}
	}
}

// A baseline DATETIME, TIMESTAMP or DATE (a time.Time out of DuckDB) prints
// as MySQL prints the column: with exactly its declared digits, ".120" for
// 0.12 s in a DATETIME(3), ".000000" for whole seconds in a DATETIME(6),
// none in a DATETIME(0), and in UTC. A digit the declaration does not hold
// that is not zero is printed anyway: dropping it would change the value.
func TestTimePrintCell_timeValue(t *testing.T) {
	at := func(nsec int) time.Time { return time.Date(2026, 12, 7, 15, 31, 42, nsec, time.UTC) }
	bogota := time.FixedZone("UTC-5", -5*3600)
	for _, c := range []struct {
		p    timePrint
		v    time.Time
		want string
	}{
		{timePrint{kindDatetime, 6}, at(865116000), "2026-12-07 15:31:42.865116"},
		{timePrint{kindDatetime, 6}, at(0), "2026-12-07 15:31:42.000000"},
		{timePrint{kindDatetime, 3}, at(120000000), "2026-12-07 15:31:42.120"},
		{timePrint{kindDatetime, 1}, at(500000000), "2026-12-07 15:31:42.5"},
		{timePrint{kindDatetime, 0}, at(0), "2026-12-07 15:31:42"},
		{timePrint{kindDatetime, 0}, at(865116000), "2026-12-07 15:31:42.865116"},
		{timePrint{kindDatetime, 3}, at(865116000), "2026-12-07 15:31:42.865116"},
		{timePrint{kindDatetime, -1}, at(120000000), "2026-12-07 15:31:42.12"},
		{timePrint{kindDatetime, -1}, at(0), "2026-12-07 15:31:42"},
		{timePrint{kindDatetime, 6}, at(865116000).In(bogota), "2026-12-07 15:31:42.865116"},
		{timePrint{kindDate, 0}, time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC), "1999-12-31"},
		// A DATE holding a time of day is a declaration read wrong: the value
		// is kept whole.
		{timePrint{kindDate, 0}, at(120000000), "2026-12-07 15:31:42.12"},
		// A TIME column is text in a baseline; a time.Time there is printed
		// whole.
		{timePrint{kindTime, 3}, at(120000000), "2026-12-07 15:31:42.12"},
	} {
		got, ok := c.p.cell(c.v)
		if !ok || string(got) != c.want {
			t.Errorf("%+v.cell(%v) = %q, %v; want %q", c.p, c.v, got, ok, c.want)
		}
	}
}

// A captured DATETIME, TIMESTAMP or TIME is text, and the capture leaves a
// TIME(n) that is exactly zero without its digits ("00:00:00", where MySQL
// sends "00:00:00.000"). Text with fewer digits than the column declares is
// filled with zeros up to them, as MySQL prints a value of a column altered
// to more digits; everything else (more digits, the declared count, not a
// time, empty, two lines, a marker) is left to the caller.
func TestTimePrintCell_text(t *testing.T) {
	for _, c := range []struct {
		p    timePrint
		v    any
		want string // "" = left to the caller
	}{
		{timePrint{kindTime, 3}, "00:00:00", "00:00:00.000"},
		{timePrint{kindTime, 6}, "00:00:00", "00:00:00.000000"},
		{timePrint{kindTime, 3}, "-12:34:56.7", "-12:34:56.700"},
		{timePrint{kindTime, 2}, []byte("838:59:59"), "838:59:59.00"},
		{timePrint{kindDatetime, 6}, "2026-01-02 03:04:05", "2026-01-02 03:04:05.000000"},
		{timePrint{kindDatetime, 4}, "2026-01-02 03:04:05.12", "2026-01-02 03:04:05.1200"},
		{timePrint{kindDatetime, 6}, "0000-00-00 00:00:00", "0000-00-00 00:00:00.000000"},
		{timePrint{kindTime, 0}, "-838:59:59", ""},
		{timePrint{kindTime, 6}, "-838:59:59.000000", ""},
		{timePrint{kindTime, 3}, "-00:00:00.000001", ""},
		{timePrint{kindTime, -1}, "00:00:00", ""},
		{timePrint{kindDatetime, 0}, "2026-01-02 03:04:05", ""},
		{timePrint{kindDatetime, 6}, "", ""},
		{timePrint{kindDatetime, 6}, "2026-01-02 03:04:05\n", ""},
		{timePrint{kindDatetime, 6}, "2026-01-02T03:04:05", ""},
		{timePrint{kindDatetime, 6}, " 2026-01-02 03:04:05", ""},
		{timePrint{kindTime, 3}, "12:00", ""},
		{timePrint{kindTime, 3}, "abc", ""},
		{timePrint{kindDate, 0}, "2026-01-02", ""},
		{timePrint{kindDatetime, 6}, 42, ""},
		{timePrint{kindDatetime, 6}, nil, ""},
	} {
		got, ok := c.p.cell(c.v)
		if c.want == "" {
			if ok {
				t.Errorf("%+v.cell(%#v) = %q, want it left to the caller", c.p, c.v, got)
			}
			continue
		}
		if !ok || string(got) != c.want {
			t.Errorf("%+v.cell(%#v) = %q, %v; want %q", c.p, c.v, got, ok, c.want)
		}
	}
}

func timesHandler() *Handler {
	silent := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := NewHandlerWithConfig(nil, Config{}, silent)
	h.resolverFn = func() (*metadata.Resolver, error) {
		return metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{
			// No FLOAT or DOUBLE: the temporal columns alone must be printed.
			"myapp.t": {
				Schema: "myapp", Table: "t",
				Columns: []metadata.ColumnMeta{
					{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: "int", ColumnType: "int"},
					{Name: "Dt6", OrdinalPosition: 2, DataType: "datetime", ColumnType: "datetime(6)"},
					{Name: "ts3", OrdinalPosition: 3, DataType: "timestamp", ColumnType: "timestamp(3)"},
					{Name: "dt0", OrdinalPosition: 4, DataType: "datetime", ColumnType: "datetime"},
					{Name: "tm3", OrdinalPosition: 5, DataType: "time", ColumnType: "time(3)"},
					{Name: "d", OrdinalPosition: 6, DataType: "date", ColumnType: "date"},
					{Name: "old", OrdinalPosition: 7, DataType: "datetime"},
					{Name: "name", OrdinalPosition: 8, DataType: "varchar", ColumnType: "varchar(32)"},
				},
				PKColumns: []string{"id"},
			},
			"myapp.plain": {
				Schema: "myapp", Table: "plain",
				Columns: []metadata.ColumnMeta{
					{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: "int", ColumnType: "int"},
				},
				PKColumns: []string{"id"},
			},
		}), nil
	}
	return h
}

// Every time-travel path prints a temporal cell by the column's declaration
// at AS OF (#3594): the one-row and buffered answers (printTimeTravelFloats)
// and the streamed one (projectCell). Column names match in any case, as
// MySQL's do. A table with no FLOAT or DOUBLE still gets its printer.
func TestTimeTravelPrints_temporalColumns(t *testing.T) {
	h := timesHandler()
	q := TimeTravelQuery{Type: TypeSnapshot, Schema: "myapp", Table: "t", AsOf: time.Now()}
	at := time.Date(2026, 12, 7, 15, 31, 42, 120000000, time.UTC)
	whole := time.Date(2026, 12, 7, 15, 31, 42, 0, time.UTC)
	row := func() map[string]any {
		return map[string]any{
			"id": int32(1), "dt6": whole, "ts3": at, "dt0": whole, "tm3": "00:00:00",
			"d": time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC), "old": at, "name": "2026-01-02 03:04:05",
		}
	}
	want := map[string]string{
		"dt6": "2026-12-07 15:31:42.000000", "ts3": "2026-12-07 15:31:42.120", "dt0": "2026-12-07 15:31:42",
		"tm3": "00:00:00.000", "d": "2026-12-07", "old": "2026-12-07 15:31:42.12",
	}

	img := row()
	h.printTimeTravelFloats(q, nil, img)
	for col, w := range want {
		if b, _ := img[col].([]byte); string(b) != w {
			t.Errorf("one row %s = %#v, want %q", col, img[col], w)
		}
	}
	if img["name"] != "2026-01-02 03:04:05" || img["id"] != int32(1) {
		t.Errorf("a column that is no date or time was touched: %#v", img)
	}

	prints := h.timeTravelFloats(q)
	if prints == nil {
		t.Fatal("no printer for a table whose only typed columns are dates and times")
	}
	src := row()
	for col, w := range want {
		got, err := h.projectCell(prints, q.Schema, q.Table, col, src[col])
		if err != nil {
			t.Fatal(err)
		}
		if b, _ := got.([]byte); string(b) != w {
			t.Errorf("streamed %s = %#v, want %q", col, got, w)
		}
	}

	// A table with neither still has no printer.
	if p := h.timeTravelFloats(TimeTravelQuery{Schema: "myapp", Table: "plain", AsOf: time.Now()}); p != nil {
		t.Errorf("table with no float, date or time: printer %+v, want nil", p)
	}
}

// With no schema snapshot to read a declaration from, a baseline DATETIME
// still keeps its fraction: the full-table cell and the one-row cell print
// as many digits as the value needs, in UTC (#3594).
func TestTimeCells_noSnapshotKeepFraction(t *testing.T) {
	h := timesHandler()
	v := time.Date(2026, 12, 7, 10, 31, 42, 865116000, time.FixedZone("UTC-5", -5*3600))
	if got := h.fullTableTextCell("myapp", "nosuch", "c", v); string(got.([]byte)) != "2026-12-07 15:31:42.865116" {
		t.Errorf("fullTableTextCell = %q", got)
	}
	whole := time.Date(2026, 12, 7, 15, 31, 42, 0, time.UTC)
	if got := h.fullTableTextCell("myapp", "nosuch", "c", whole); string(got.([]byte)) != "2026-12-07 15:31:42" {
		t.Errorf("fullTableTextCell whole seconds = %q", got)
	}
	if got := resultsetValue(v); string(got.([]byte)) != "2026-12-07 15:31:42.865116" {
		t.Errorf("resultsetValue = %#v", got)
	}

	row := map[string]any{"c": v}
	h.printTimeTravelFloats(TimeTravelQuery{Schema: "myapp", Table: "nosuch"}, nil, row)
	res, err := imageToResult(row, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cells := parseRowCells(t, res.Resultset); cells[0][0] != "2026-12-07 15:31:42.865116" {
		t.Errorf("one row, no snapshot: %q", cells[0][0])
	}
}
