package shim

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A cell of a binary column goes out as the bytes MySQL sends (#3740): a
// captured BINARY(n) filled back to n, a captured BIT(m) number as its
// bytes, and everything already in that form left alone.
func TestBinaryPrint(t *testing.T) {
	for _, c := range []struct {
		dataType, columnType string
		v                    any
		want                 []byte // nil = left to the caller
	}{
		{"binary", "binary(4)", []byte{0xE6}, []byte{0xE6, 0, 0, 0}},
		{"binary", "binary(4)", []byte{}, []byte{0, 0, 0, 0}},
		{"binary", "binary(4)", []byte{1, 2, 3, 4}, nil},
		{"binary", "binary(2)", []byte{1, 2, 3, 4}, nil},
		{"binary", "", []byte{1}, nil},
		{"varbinary", "varbinary(4)", []byte{1}, nil},
		{"BLOB", "blob", []byte{1}, nil},
		{"bit", "bit(12)", json.Number("5"), []byte{0, 5}},
		{"bit", "bit(1)", json.Number("0"), []byte{0}},
		{"bit", "bit(64)", json.Number("18446744073709551615"), bytes.Repeat([]byte{0xFF}, 8)},
		{"bit", "bit(12)", []byte{0, 5}, nil},
		{"binary", "binary(4)", nil, nil},
	} {
		p, ok := binaryPrintOf(metadata.ColumnMeta{Name: "c", DataType: c.dataType, ColumnType: c.columnType})
		if !ok {
			t.Errorf("%s: not read as a binary column", c.columnType)
			continue
		}
		got, done := p.cell(c.v)
		if done != (c.want != nil) || !bytes.Equal(got, c.want) {
			t.Errorf("%s.cell(%#v) = %x, %v; want %x", c.columnType, c.v, got, done, c.want)
		}
	}
	for _, c := range []metadata.ColumnMeta{
		{DataType: "text", ColumnType: "text"}, {DataType: "json", ColumnType: "json"},
		{DataType: "varchar", ColumnType: "varchar(9)"}, {DataType: "uuid", ColumnType: "uuid"},
		{DataType: "int", ColumnType: "int"}, {}, {DataType: "bit"},
	} {
		if _, ok := binaryPrintOf(c); ok {
			t.Errorf("%q (%q) read as a binary column", c.DataType, c.ColumnType)
		}
	}
}

// The three shapes of answer declare a binary column alike, whatever case
// its name is asked in, and leave a text column text (#3740).
func TestTimeTravelBinary_declared(t *testing.T) {
	h := NewHandlerWithConfig(nil, Config{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.resolverFn = func() (*metadata.Resolver, error) {
		return metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{"myapp.t": {
			Schema: "myapp", Table: "t",
			Columns: []metadata.ColumnMeta{
				{Name: "B", OrdinalPosition: 1, DataType: "blob", ColumnType: "blob"},
				{Name: "s", OrdinalPosition: 2, DataType: "text", ColumnType: "text"},
			},
		}}), nil
	}
	q := TimeTravelQuery{Type: TypeSnapshot, Schema: "myapp", Table: "t", AsOf: time.Now()}
	check := func(label string, fields []*mysql.Field) {
		t.Helper()
		if f := fields[0]; f.Type != mysql.MYSQL_TYPE_BLOB || f.Charset != 63 || f.Flag&mysql.BINARY_FLAG == 0 || f.Flag&mysql.BLOB_FLAG == 0 {
			t.Errorf("%s: the BLOB is declared type %d, charset %d, flags %d", label, f.Type, f.Charset, f.Flag)
		}
		if f := fields[1]; f.Type == mysql.MYSQL_TYPE_BLOB || f.Charset == 63 {
			t.Errorf("%s: the TEXT is declared type %d, charset %d", label, f.Type, f.Charset)
		}
	}
	// A NULL first row: the type does not come from the values.
	images := []map[string]any{{"B": nil, "s": "a"}, {"B": []byte{0xE6, 0x10}, "s": "b"}}
	res, err := h.fullTableResult(q, images)
	if err != nil {
		t.Fatal(err)
	}
	check("the whole table", res.Fields)
	q.Columns = []string{"B", "s"}
	if res, err = h.fullTableResult(q, images); err != nil {
		t.Fatal(err)
	}
	check("named columns", res.Fields)
	sw := newStreamWriter(nil, []string{"b", "s"})
	h.timeTravelFloats(q).declareBinary(sw.fields)
	check("streamed", sw.fields)
}
