package shim

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// binaryCase is a copy answer with a BLOB and a GEOMETRY column beside a
// text one, as the worker sends it to the port: each binary cell "0x" and
// its bytes in hexadecimal. The bytes are the kinds a text column breaks:
// ones that start with zero bytes (a geometry in SRID 0), ones that are
// valid UTF-8, ones that are not, none at all, and NULL.
func binaryCase() (sqlsandbox.Result, [][]any, [][][]byte) {
	cols := []sqlsandbox.Column{{Name: "id", Type: "BIGINT"}, {Name: "b", Type: "BLOB"},
		{Name: "g", Type: "GEOMETRY"}, {Name: "s", Type: "VARCHAR"}}
	point := []byte{0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xF0, 0x3F, 0, 0, 0, 0, 0, 0, 0, 0x40}
	rows := [][]any{
		{json.Number("1"), "0x616263", "0x000000000101000000000000000000F03F0000000000000040", "0x41"},
		{json.Number("2"), "0xFF00FE", nil, "abc"},
		{json.Number("3"), "0x", "0x", ""},
		{json.Number("4"), nil, "0x30783431", nil},
	}
	want := [][][]byte{
		{[]byte("abc"), point},
		{{0xFF, 0x00, 0xFE}, nil},
		{{}, {}},
		{nil, []byte("0x41")},
	}
	return sqlsandbox.Result{Columns: cols}, rows, want
}

// #3733: a binary column of the copy's answer is declared as MySQL declares
// the bytes it sends (a LONGBLOB in the binary character set) and every
// cell is the bytes themselves, on the text protocol and on the binary one.
// It was declared utf8mb4 text and carried hexadecimal text in one row and
// the raw bytes in the next.
func TestFreeSQLResultset_binaryColumns(t *testing.T) {
	base, rows, want := binaryCase()
	for _, prepared := range []bool{false, true} {
		res := base
		res.Rows = make([][]any, len(rows))
		for i, r := range rows {
			res.Rows[i] = append([]any(nil), r...)
		}
		rs, err := freeSQLResultset(res, nil, prepared)
		if err != nil {
			t.Fatal(err)
		}
		if prepared {
			if rs, err = binaryResultset(rs); err != nil {
				t.Fatal(err)
			}
		}
		for _, c := range []int{1, 2} {
			f := rs.Fields[c]
			if f.Type != mysql.MYSQL_TYPE_BLOB || f.Charset != 63 || f.ColumnLength != 4294967295 ||
				f.Flag&mysql.BLOB_FLAG == 0 || f.Flag&mysql.BINARY_FLAG == 0 {
				t.Errorf("prepared %v: column %s declared type %d, charset %d, length %d, flags %d; want a LONGBLOB in the binary character set",
					prepared, base.Columns[c].Name, f.Type, f.Charset, f.ColumnLength, f.Flag)
			}
		}
		if f := rs.Fields[3]; f.Type != mysql.MYSQL_TYPE_VAR_STRING || f.Charset != 255 || f.Flag&(mysql.BLOB_FLAG|mysql.BINARY_FLAG) != 0 {
			t.Errorf("prepared %v: the text column is declared type %d, charset %d, flags %d", prepared, f.Type, f.Charset, f.Flag)
		}
		for r, rd := range rs.RowDatas {
			var fvs []mysql.FieldValue
			if prepared {
				fvs, err = rd.ParseBinary(rs.Fields, nil)
			} else {
				fvs, err = rd.ParseText(rs.Fields, nil)
			}
			if err != nil {
				t.Fatalf("prepared %v, row %d: %v", prepared, r, err)
			}
			for i, c := range []int{1, 2} {
				got, isBytes := fvs[c].Value().([]byte)
				switch w := want[r][i]; {
				case w == nil:
					if fvs[c].Value() != nil {
						t.Errorf("prepared %v, row %d, %s = %#v, want NULL", prepared, r, base.Columns[c].Name, fvs[c].Value())
					}
				case !isBytes || !bytes.Equal(got, w):
					t.Errorf("prepared %v, row %d, %s = %#v, want the bytes %x", prepared, r, base.Columns[c].Name, fvs[c].Value(), w)
				}
			}
		}
		// A text cell that reads like hexadecimal is text.
		if fvs, _ := rs.RowDatas[0].ParseText(rs.Fields, nil); !prepared && string(fvs[3].Value().([]byte)) != "0x41" {
			t.Errorf("the text cell 0x41 = %#v", fvs[3].Value())
		}
	}

	// No rows: the header alone says the same.
	empty, err := freeSQLResultset(base, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if f := empty.Fields[2]; f.Type != mysql.MYSQL_TYPE_BLOB || f.Charset != 63 {
		t.Errorf("an empty answer declares the GEOMETRY column type %d, charset %d", f.Type, f.Charset)
	}
}

// A binary cell that is not "0x" and hexadecimal is the worker's bug: the
// statement fails and names the cell, and nothing is sent as a value.
func TestFreeSQLResultset_binaryCellThatIsNotHex(t *testing.T) {
	for name, cell := range map[string]any{
		"text": "abc", "no digits after another letter": "0xZZ", "half a byte": "0x1", "upper-case prefix": "0X41",
		"a number": json.Number("1"), "a list": []any{"0x41"}, "spaces": " 0x41",
	} {
		res := sqlsandbox.Result{Columns: []sqlsandbox.Column{{Name: "id", Type: "BIGINT"}, {Name: "b", Type: "BLOB"}},
			Rows: [][]any{{json.Number("1"), "0x41"}, {json.Number("2"), cell}}}
		_, err := freeSQLResultset(res, nil, false)
		if !errors.Is(err, errBinaryCell) || !strings.Contains(err.Error(), "column 2 (b) of row 2") {
			t.Errorf("%s: err = %v, want errBinaryCell naming column 2 (b) of row 2", name, err)
		}
	}
}

// Under character_set_results = utf8mb3 a binary column is not text MySQL
// converts: it is neither looked at nor declared utf8mb3.
func TestNarrowTextColumn_binary(t *testing.T) {
	for typ, want := range map[string]bool{"BLOB": false, "GEOMETRY": false, "VARCHAR": true, "BLOB[]": true, "GEOMETRY[]": true} {
		if got := narrowTextColumn(typ); got != want {
			t.Errorf("narrowTextColumn(%q) = %v, want %v", typ, got, want)
		}
	}
	base, rows, _ := binaryCase()
	base.Rows = rows
	rs, err := freeSQLResultset(base, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := narrowAnswerCheck(rs, base, nil); err != nil {
		t.Errorf("bytes that are not UTF-8 in a binary column refused the answer: %v", err)
	}
	declareUTF8MB3(rs.Fields, base.Columns)
	if rs.Fields[1].Charset != 63 || rs.Fields[2].Charset != 63 || rs.Fields[3].Charset != utf8mb3GeneralCI {
		t.Errorf("charsets under utf8mb3: %d, %d, %d", rs.Fields[1].Charset, rs.Fields[2].Charset, rs.Fields[3].Charset)
	}
}

// A result that comes back in a file is sent with the same header and the
// same row bytes as one in memory, binary columns included, as text and to
// a prepared statement.
func TestRoute_binaryColumnsFromAFileAreTheSameAnswer(t *testing.T) {
	base, rows, _ := binaryCase()
	const stmt = "SELECT id, b, g, s FROM t WHERE id > ?"
	for _, prepared := range []bool{false, true} {
		run := func(file bool) (*capturePW, *fakeFreeSQL, *mysql.Result) {
			f := &fakeFreeSQL{res: base}
			if file {
				f.spoolRows = rows
			} else {
				f.res.Rows = make([][]any, len(rows))
				for i, r := range rows {
					f.res.Rows[i] = append([]any(nil), r...)
				}
			}
			pw := &capturePW{}
			h := spoolRouting(t, f, &fakeRouter{toCopy: true, reason: "expensive"}, pw)
			var res *mysql.Result
			var err error
			if prepared {
				_, _, ctx, perr := h.HandleStmtPrepare(stmt)
				if perr != nil {
					t.Fatal(perr)
				}
				res, err = h.HandleStmtExecute(ctx, "", []any{int64(0)})
			} else {
				res, err = h.HandleQuery(strings.Replace(stmt, "?", "0", 1))
			}
			if err != nil || res == nil || res.Resultset == nil {
				t.Fatalf("prepared %v, file %v: (%v, %v)", prepared, file, res, err)
			}
			return pw, f, res
		}
		_, _, want := run(false)
		pw, f, got := run(true)
		if len(f.spools) != 1 || !got.Resultset.StreamingDone {
			t.Fatalf("prepared %v: not sent from a file (%d files, streamed %v)", prepared, len(f.spools), got.Resultset.StreamingDone)
		}
		cols := len(want.Resultset.Fields)
		if len(pw.packets) != cols+2+len(rows) || len(want.Resultset.RowDatas) != len(rows) {
			t.Fatalf("prepared %v: %d packets and %d rows in memory, want %d and %d", prepared, len(pw.packets), len(want.Resultset.RowDatas), cols+2+len(rows), len(rows))
		}
		if fd := want.Resultset.Fields[1]; fd.Type != mysql.MYSQL_TYPE_BLOB || fd.Charset != 63 {
			t.Errorf("prepared %v: the BLOB column left the handler as type %d, charset %d", prepared, fd.Type, fd.Charset)
		}
		for i, fd := range want.Resultset.Fields {
			if !bytes.Equal(pw.packets[1+i], fd.Dump()) {
				t.Errorf("prepared %v, column %d: from the file %q, in memory %q", prepared, i, pw.packets[1+i], fd.Dump())
			}
		}
		for i, rd := range want.Resultset.RowDatas {
			if !bytes.Equal(pw.packets[cols+2+i], rd) {
				t.Errorf("prepared %v, row %d: from the file %q, in memory %q", prepared, i, pw.packets[cols+2+i], rd)
			}
		}
		gone(t, f.spools)
	}
}
