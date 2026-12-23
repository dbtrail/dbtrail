package sqlsandbox

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestBinaryType(t *testing.T) {
	for typ, want := range map[string]bool{
		"BLOB": true, "blob": true, " BLOB ": true, "GEOMETRY": true, "GEOMETRY('EPSG:4326')": true,
		"WKB_BLOB": true, "BYTEA": true, "VARBINARY": true, "BINARY": true,
		"BLOB[]": false, "BLOB[3]": false, "GEOMETRY[]": false, "STRUCT(a BLOB)": false, "MAP(VARCHAR, BLOB)": false,
		"VARCHAR": false, "UUID": false, "BIT": false, "JSON": false, "": false, "BLOBS": false, "INTEGER": false,
	} {
		if got := BinaryType(typ); got != want {
			t.Errorf("BinaryType(%q) = %v, want %v", typ, got, want)
		}
	}
}

// #3733: for the MySQL port (Session.MySQLText) every non-NULL cell of a
// binary column is "0x" and its bytes in hexadecimal, whatever the bytes:
// the port turns each back into the bytes. Before, a cell of valid UTF-8
// was that text and the next one hexadecimal, which no reader can tell
// apart. Text, a UUID and a nested value stay as they were, and so does
// every cell without the session.
func TestRun_binaryColumnsAreHexForTheMySQLPort(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	const stmt = `SELECT 'abc'::BLOB AS text_bytes, '\xFF\x00\x01'::BLOB AS raw, ''::BLOB AS empty, NULL::BLOB AS missing,
		'0x41'::BLOB AS looks_hex, 'POINT(0 0)'::GEOMETRY AS g, ['abc'::BLOB] AS l, {'a': 'abc'::BLOB} AS s,
		'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID AS u, '0x41' AS v`
	const point = "0x010100000000000000000000000000000000000000"

	job := f.job(stmt)
	job.Session.MySQLText = true
	res, err := r.Run(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	want := []any{"0x616263", "0xFF0001", "0x", nil, "0x30783431", point,
		[]any{"abc"}, map[string]any{"a": "abc"}, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "0x41"}
	for i, w := range want {
		if !reflect.DeepEqual(res.Rows[0][i], w) {
			t.Errorf("for the port, %s (%s) = %#v, want %#v", res.Columns[i].Name, res.Columns[i].Type, res.Rows[0][i], w)
		}
		if binary := i < 6; BinaryType(res.Columns[i].Type) != binary {
			t.Errorf("%s is a %s: BinaryType says %v", res.Columns[i].Name, res.Columns[i].Type, !binary)
		}
	}
	if res.TruncatedCells != 0 {
		t.Errorf("%d cells counted as cut", res.TruncatedCells)
	}

	res, err = r.Run(context.Background(), f.job(stmt))
	if err != nil {
		t.Fatal(err)
	}
	want = []any{"abc", "0xFF0001", "", nil, "0x41", point,
		[]any{"abc"}, map[string]any{"a": "abc"}, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "0x41"}
	for i, w := range want {
		if !reflect.DeepEqual(res.Rows[0][i], w) {
			t.Errorf("without the session, %s = %#v, want %#v as before", res.Columns[i].Name, res.Rows[0][i], w)
		}
	}
}

// The cap of a cell counts the bytes, not their hexadecimal, so a binary
// value is cut at the same size as a text one; the cut is counted and no
// marker is added, which would read as bytes of the value.
func TestRenderer_binaryCellCap(t *testing.T) {
	rd := renderer{hexBinary: true}
	whole, _ := rd.column(make([]byte, MaxCellBytes), "BLOB").(string)
	if len(whole) != 2+2*MaxCellBytes || rd.truncated != 0 {
		t.Errorf("a cell at the cap: %d characters, %d cut", len(whole), rd.truncated)
	}
	cut, _ := rd.column(make([]byte, MaxCellBytes+7), "GEOMETRY").(string)
	if len(cut) != 2+2*MaxCellBytes || rd.truncated != 1 || strings.Contains(cut, "cut") {
		t.Errorf("a cell past the cap: %d characters, %d cut", len(cut), rd.truncated)
	}
	if got := rd.column("abc", "BLOB"); got != "0x616263" {
		t.Errorf("a BLOB handed over as text = %#v, want its bytes in hexadecimal", got)
	}
	if got := rd.column([]byte("abc"), "VARCHAR"); got != "abc" {
		t.Errorf("bytes of a text column = %#v, want the text", got)
	}
	if got := rd.column(nil, "BLOB"); got != nil {
		t.Errorf("NULL = %#v", got)
	}
	off := renderer{}
	if got := off.column([]byte("abc"), "BLOB"); got != "abc" {
		t.Errorf("without the session = %#v, want the text", got)
	}
}
