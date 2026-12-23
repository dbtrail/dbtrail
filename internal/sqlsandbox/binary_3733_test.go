package sqlsandbox

import (
	"context"
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
)

func TestBinaryType(t *testing.T) {
	for typ, want := range map[string]bool{
		"BLOB": true, "blob": true, " BLOB ": true, "GEOMETRY": true, "GEOMETRY('EPSG:4326')": true,
		"WKB_BLOB": true, "BYTEA": true, "VARBINARY": true, "BINARY": true,
		"BLOB[]": false, "BLOB[3]": false, "GEOMETRY[]": false, "GEOMETRY('EPSG:4326')[]": false, "GEOMETRY('EPSG:4326')[3]": false, "STRUCT(a BLOB)": false, "MAP(VARCHAR, BLOB)": false,
		"VARCHAR": false, "UUID": false, "BIT": false, "JSON": false, "": false, "BLOBS": false, "INTEGER": false,
	} {
		if got := BinaryType(typ); got != want {
			t.Errorf("BinaryType(%q) = %v, want %v", typ, got, want)
		}
	}
}

// #3733: for the MySQL port (Session.MySQLText) every non-NULL cell of a
// binary column is its bytes in base64, whatever the bytes: the port turns
// each back into the bytes. Before, a cell of valid UTF-8 was that text and
// the next one hexadecimal, which no reader can tell apart. Text, a UUID and a nested value stay as they were, and so does
// every cell without the session.
func TestRun_binaryColumnsAreBase64ForTheMySQLPort(t *testing.T) {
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
	b64 := base64.StdEncoding.EncodeToString
	want := []any{"YWJj", "/wAB", "", nil, b64([]byte("0x41")), b64(append([]byte{1, 1}, make([]byte, 19)...)),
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

// The cap of a cell counts the bytes, not their base64, so a binary value
// is cut at the same size as a text one; the cut is counted, apart from a
// text cell's, and no marker is added, which would read as bytes of the
// value.
func TestRenderer_binaryCellCap(t *testing.T) {
	rd := renderer{base64Binary: true}
	size := base64.StdEncoding.EncodedLen(MaxCellBytes)
	whole, _ := rd.column(make([]byte, MaxCellBytes), "BLOB").(string)
	if len(whole) != size || rd.truncated != 0 || rd.binaryCut != 0 {
		t.Errorf("a cell at the cap: %d characters, %d cut (%d binary)", len(whole), rd.truncated, rd.binaryCut)
	}
	cut, _ := rd.column(make([]byte, MaxCellBytes+7), "GEOMETRY").(string)
	if len(cut) != size || rd.truncated != 1 || rd.binaryCut != 1 || strings.Contains(cut, "cut") {
		t.Errorf("a cell past the cap: %d characters, %d cut (%d binary)", len(cut), rd.truncated, rd.binaryCut)
	}
	if got := rd.column(strings.Repeat("a", MaxCellBytes+7), "VARCHAR"); rd.truncated != 2 || rd.binaryCut != 1 || !strings.HasSuffix(got.(string), cellTruncatedMarker) {
		t.Errorf("a text cell past the cap: %d cut (%d binary)", rd.truncated, rd.binaryCut)
	}
	if got := rd.column("abc", "BLOB"); got != "YWJj" {
		t.Errorf("a BLOB handed over as text = %#v, want its bytes in base64", got)
	}
	if got := rd.column(int64(1), "BLOB"); got != false {
		t.Errorf("a BLOB handed over as a number = %#v, want a cell that is no text, for the port to refuse", got)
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

// Through the worker: a binary value past the cap is cut and counted apart
// from a text one, so that the port can refuse the answer.
func TestRun_binaryCellPastTheCapIsCountedApart(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	job := f.job("SELECT repeat('a', 1048583)::BLOB AS b, repeat('a', 1048583) AS s, 'abc'::BLOB AS small")
	job.Session.MySQLText = true
	res, err := r.Run(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	if res.TruncatedCells != 2 || res.TruncatedBinary != 1 {
		t.Errorf("%d cells cut, %d of them binary; want 2 and 1", res.TruncatedCells, res.TruncatedBinary)
	}
	b, _ := res.Rows[0][0].(string)
	raw, err := base64.StdEncoding.DecodeString(b)
	if err != nil || len(raw) != MaxCellBytes || strings.Trim(string(raw), "a") != "" {
		t.Errorf("the cut binary cell is %d bytes (%v), want the first %d", len(raw), err, MaxCellBytes)
	}
	res, err = r.Run(context.Background(), f.job("SELECT repeat('a', 1048583)::BLOB AS b"))
	if err != nil {
		t.Fatal(err)
	}
	if res.TruncatedCells != 1 || res.TruncatedBinary != 0 {
		t.Errorf("without the session: %d cells cut, %d binary; want 1 and 0", res.TruncatedCells, res.TruncatedBinary)
	}
}
