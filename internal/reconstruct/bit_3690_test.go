package reconstruct

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// bitCase is one BIT value as a --hex-blob dump spells it and as a row image
// from the binary log carries it, with the bytes MySQL's HEX(col) shows.
type bitCase struct {
	name     string
	declared string
	dump     string // the dump's literal
	event    any    // the row image's value
	want     []byte
}

var bitCases3690 = []bitCase{
	{"bit(1) 0", "bit(1)", "0x00", json.Number("0"), []byte{0x00}},
	{"bit(1) 1", "bit(1)", "0x01", json.Number("1"), []byte{0x01}},
	{"bit(8) 6", "bit(8)", "0x06", json.Number("6"), []byte{0x06}},
	{"bit(8) 255", "bit(8)", "0xff", json.Number("255"), []byte{0xff}},
	{"bit(8) 6 as float64", "bit(8)", "0x06", float64(6), []byte{0x06}},
	{"bit(8) 6 as int64", "bit(8)", "0x06", int64(6), []byte{0x06}},
	{"bit(9) 1", "bit(9)", "0x0001", json.Number("1"), []byte{0x00, 0x01}},
	{"bit(16) 1", "bit(16)", "0x0001", json.Number("1"), []byte{0x00, 0x01}},
	{"bit(64) max", "bit(64)", "0xffffffffffffffff", json.Number("18446744073709551615"), bytes.Repeat([]byte{0xff}, 8)},
	{"bit(64) max as uint64", "bit(64)", "0xffffffffffffffff", uint64(18446744073709551615), bytes.Repeat([]byte{0xff}, 8)},
}

func bitTableCols(t *testing.T, declared string) []baseline.Column {
	t.Helper()
	cols, err := baseline.ParseSchemaText("CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `b` " + declared + " DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n")
	if err != nil {
		t.Fatal(err)
	}
	return cols
}

// readBit reads column b of the only row of a Parquet file.
func readBit(t *testing.T, path string) []byte {
	t.Helper()
	var b []byte
	if err := stateDB(t).QueryRow("SELECT b FROM read_parquet('" + strings.ReplaceAll(path, "'", "''") + "')").Scan(&b); err != nil {
		t.Fatal(err)
	}
	return b
}

// TestBitDumpAndBinlogStoreSameBytes_3690 is the round trip of #3690: the same
// BIT value, once from a dump row (the baseline writer) and once from a binary
// log row (the copy's writer, which a refresh, a tail and a table delta all
// write through), must be stored as the same bytes, and those bytes are
// MySQL's.
func TestBitDumpAndBinlogStoreSameBytes_3690(t *testing.T) {
	for _, tc := range bitCases3690 {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cols := bitTableCols(t, tc.declared)

			dumpPath := filepath.Join(dir, "dump.parquet")
			dw, err := baseline.NewWriter(dumpPath, cols, baseline.WriterConfig{Compression: "zstd", RowGroupSize: 10})
			if err != nil {
				t.Fatal(err)
			}
			if err := dw.WriteRow([]string{"1", tc.dump}, []bool{false, false}); err != nil {
				t.Fatal(err)
			}
			if err := dw.Close(); err != nil {
				t.Fatal(err)
			}

			eventPath := filepath.Join(dir, "event.parquet")
			ew, err := newParquetTableWriter(eventPath, cols, nil, true, false)
			if err != nil {
				t.Fatal(err)
			}
			if err := ew.WriteRow(map[string]any{"id": json.Number("1"), "b": tc.event}, "s", "t"); err != nil {
				t.Fatal(err)
			}
			if err := ew.Close(); err != nil {
				t.Fatal(err)
			}

			fromDump, fromEvent := readBit(t, dumpPath), readBit(t, eventPath)
			if !bytes.Equal(fromDump, tc.want) {
				t.Errorf("dump row stored %x, want %x", fromDump, tc.want)
			}
			if !bytes.Equal(fromEvent, tc.want) {
				t.Errorf("binary log row stored %x, want %x (the dump row stored %x)", fromEvent, tc.want, fromDump)
			}
		})
	}
}

// TestRenderBaselineValue_bit_3690 pins the shapes that are not a number: a
// NULL stays NULL, bytes from a baseline row passing through keep their hex
// form, text keeps today's verbatim handling, a number with no exact BIT
// bytes is refused rather than written as its text, and a PostgreSQL column
// never takes the BIT branch.
func TestRenderBaselineValue_bit_3690(t *testing.T) {
	bit8 := bitTableCols(t, "bit(8)")[1]
	if bit8.DeclaredType != "bit(8)" {
		t.Fatalf("DeclaredType %q", bit8.DeclaredType)
	}
	for _, tc := range []struct {
		name string
		col  baseline.Column
		in   any
		want string
		null bool
	}{
		{"NULL", bit8, nil, "", true},
		{"bytes passing through", bit8, []byte{0x06}, "0x06", false},
		{"text verbatim", bit8, "abc", "abc", false},
		{"a number", bit8, json.Number("6"), "0x06", false},
		{"a PostgreSQL column is text", baseline.Column{Name: "b", MySQLType: "bit", RawText: true}, "101", "101", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, isNull, err := renderBaselineValue(tc.col, tc.in)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want || isNull != tc.null {
				t.Errorf("got %q null=%v, want %q null=%v", got, isNull, tc.want, tc.null)
			}
		})
	}
	// A PostgreSQL column typed bit never reaches the BIT branch: a number
	// there is refused as PostgreSQL's, not turned into bytes. A string
	// would pass either branch unchanged, so this is the case that tells.
	pgBit := baseline.Column{Name: "b", MySQLType: "bit", DeclaredType: "bit(8)", RawText: true}
	if got, _, err := renderBaselineValue(pgBit, json.Number("1")); err == nil || !strings.Contains(err.Error(), "where PostgreSQL text was expected") {
		t.Errorf("PostgreSQL bit column with a number: rendered %q, err %v; want the PostgreSQL refusal", got, err)
	}
	// A refusal, as the writer reports it: the table, the column, its type,
	// the value and what to do.
	w, err := newParquetTableWriter(filepath.Join(t.TempDir(), "t.parquet"), bitTableCols(t, "bit(8)"), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Discard()
	for _, in := range []any{json.Number("5.5"), json.Number("-1"), float64(1<<53 + 2), true} {
		err := w.WriteRow(map[string]any{"id": json.Number("1"), "b": in}, "shop", "flags")
		if err == nil {
			t.Errorf("%v (%T): written; want a refusal", in, in)
			continue
		}
		for _, want := range []string{`shop.flags column "b"`, "bit(8)", fmt.Sprint(in), "bintrail baseline"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%v (%T): %q does not say %q", in, in, err, want)
			}
		}
		t.Logf("refusal: %v", err)
	}
}
