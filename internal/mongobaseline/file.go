package mongobaseline

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"sync"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/zstd"
	"github.com/parquet-go/parquet-go/encoding"

	"github.com/dbtrail/dbtrail/internal/mongocolumns"
)

// A row group ends at whichever comes first. groupRows is the size the other
// sources' files have (baseline.DefaultRowGroupSize says why); groupBytes, of
// BSON, is for large documents, which would otherwise fill the memory.
const (
	groupRows  = 122_880
	groupBytes = 128 << 20
	// batchRows go to the encoder at once, column by column.
	batchRows = 64
	// A column whose dictionary passes this is written without one, so a
	// repeated text is stored once and a distinct one costs little.
	dictionaryBytes = 256 << 10
	// Each column of each row group being written holds a page.
	pageBytes = 64 << 10
)

// file is one collection's Parquet file. Several goroutines write to it, each a
// row group of its own, which is encoded apart and appended when it is done.
type file struct {
	f    *os.File
	pw   *parquet.Writer
	cols []column // the tree of the columns, in the file's order
	n    int      // columns of the file: the tree's leaves
	mu   sync.Mutex
	free []*parquet.ConcurrentRowGroupWriter
}

// column is a Type placed in the file. def is the definition level of a value
// that is there, rep the repetition level of a list's second element on.
type column struct {
	kind   mongocolumns.Kind
	leaf   int
	leaves []int // every leaf under it
	def    int
	rep    int
	fields []column
	elem   *column
}

// createFile makes a file with the key, cols and the rest. extra go after the key.
func createFile(path string, cols []mongocolumns.Field, extra ...mongocolumns.Field) (*file, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create the folder of the copy: %w", err)
	}
	// O_EXCL: on a file system that ignores case, two collections whose names
	// differ only in it would write one file.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("create the file of the copy: %w", err)
	}
	w := &file{f: f}
	root := group{}
	text := mongocolumns.Type{Kind: mongocolumns.String}
	all := append([]mongocolumns.Field{{Name: mongocolumns.KeyColumn, Type: text}}, extra...)
	all = append(all, cols...)
	all = append(all, mongocolumns.Field{Name: mongocolumns.RestColumn, Type: text})
	for _, c := range all {
		root = append(root, field{node(c.Type), c.Name})
		w.cols = append(w.cols, w.place(c.Type, 0, 0))
	}
	w.pw = parquet.NewWriter(f, parquet.NewSchema("document", root),
		parquet.Compression(&zstd.Codec{}), parquet.DictionaryMaxBytes(dictionaryBytes), parquet.DataPageStatistics(true),
		parquet.PageBufferSize(pageBytes))
	return w, nil
}

func (w *file) place(t mongocolumns.Type, def, rep int) column {
	c := column{kind: t.Kind, leaf: w.n, def: def + 1, rep: rep}
	switch t.Kind {
	case mongocolumns.Struct:
		for _, f := range t.Fields {
			c.fields = append(c.fields, w.place(f.Type, def+1, rep))
		}
	case mongocolumns.List:
		e := w.place(*t.Elem, def+2, rep+1)
		c.elem, c.rep = &e, rep+1
	default:
		w.n++
	}
	for i := c.leaf; i < w.n; i++ {
		c.leaves = append(c.leaves, i)
	}
	return c
}

// node is the Parquet type of a column. Everything is optional: any document can
// lack any field.
func node(t mongocolumns.Type) parquet.Node {
	var n parquet.Node
	switch t.Kind {
	case mongocolumns.Bool:
		n = parquet.Leaf(parquet.BooleanType)
	case mongocolumns.Int:
		n = parquet.Int(64)
	case mongocolumns.Double:
		n = parquet.Leaf(parquet.DoubleType)
	case mongocolumns.Decimal:
		n = parquet.Decimal(t.Scale, 38, parquet.FixedLenByteArrayType(16))
	case mongocolumns.Date:
		n = parquet.TimestampAdjusted(parquet.Millisecond, false)
	case mongocolumns.Binary:
		n = parquet.Leaf(parquet.ByteArrayType)
	case mongocolumns.Struct:
		g := make(group, len(t.Fields))
		for i, f := range t.Fields {
			g[i] = field{node(f.Type), f.Name}
		}
		return parquet.Optional(g)
	case mongocolumns.List:
		return parquet.Optional(parquet.List(node(*t.Elem)))
	default:
		n = parquet.Encoded(parquet.String(), &parquet.RLEDictionary)
	}
	return parquet.Optional(n)
}

// group is a parquet.Group that keeps its fields in the order given; the
// library's own sorts them by name.
type group []field

type field struct {
	parquet.Node
	name string
}

func (f field) Name() string                           { return f.name }
func (f field) Value(base reflect.Value) reflect.Value { return base.MapIndex(reflect.ValueOf(f.name)) }

func (g group) ID() int                     { return 0 }
func (g group) String() string              { return parquet.Group{}.String() }
func (g group) Type() parquet.Type          { return parquet.Group{}.Type() }
func (g group) Optional() bool              { return false }
func (g group) Repeated() bool              { return false }
func (g group) Required() bool              { return true }
func (g group) Leaf() bool                  { return false }
func (g group) Encoding() encoding.Encoding { return nil }
func (g group) Compression() compress.Codec { return nil }
func (g group) GoType() reflect.Type        { return reflect.TypeFor[map[string]any]() }
func (g group) Fields() []parquet.Field {
	out := make([]parquet.Field, len(g))
	for i := range g {
		out[i] = g[i]
	}
	return out
}

// groupWriter is one goroutine's row group.
type groupWriter struct {
	w     *file
	rg    *parquet.ConcurrentRowGroupWriter
	vals  [][]parquet.Value // the batch, for each leaf
	batch int
	rows  int
	bytes int
}

func (w *file) newGroup() *groupWriter {
	return &groupWriter{w: w, vals: make([][]parquet.Value, w.n)}
}

// add takes one document: its key, its columns and the rest.
func (g *groupWriter) add(pk string, row mongocolumns.Row, size int, extra ...any) error {
	last := len(g.w.cols) - 1
	g.put(&g.w.cols[0], pk, 0, 0)
	for i, v := range extra {
		g.put(&g.w.cols[1+i], v, 0, 0)
	}
	for i := range last - 1 - len(extra) {
		if row.Values == nil { // a deleted document
			g.put(&g.w.cols[1+len(extra)+i], nil, 0, 0)
		} else {
			g.put(&g.w.cols[1+len(extra)+i], row.Values[i], 0, 0)
		}
	}
	if row.Rest == nil {
		g.put(&g.w.cols[last], nil, 0, 0)
	} else {
		g.put(&g.w.cols[last], string(row.Rest), 0, 0)
	}
	g.batch++
	g.rows++
	g.bytes += size
	if g.batch == batchRows {
		if err := g.write(); err != nil {
			return err
		}
	}
	if g.rows >= groupRows || g.bytes >= groupBytes {
		return g.end()
	}
	return nil
}

// put shreds v (as mongocolumns.Row describes it) under column c. rep is the
// repetition level of its first value and def the level of what it is inside of.
func (g *groupWriter) put(c *column, v any, rep, def int) {
	null := func(def int) {
		for _, l := range c.leaves {
			g.vals[l] = append(g.vals[l], parquet.NullValue().Level(rep, def, l))
		}
	}
	if v == nil {
		null(def)
		return
	}
	switch c.kind {
	case mongocolumns.Struct:
		for i, f := range v.([]any) {
			g.put(&c.fields[i], f, rep, c.def)
		}
		return
	case mongocolumns.List:
		list := v.([]any)
		if len(list) == 0 {
			null(c.def)
			return
		}
		for i, e := range list {
			if i > 0 {
				rep = c.rep
			}
			g.put(c.elem, e, rep, c.def+1)
		}
		return
	}
	g.vals[c.leaf] = append(g.vals[c.leaf], leafValue(c.kind, v).Level(rep, c.def, c.leaf))
}

func leafValue(k mongocolumns.Kind, v any) parquet.Value {
	switch v := v.(type) {
	case bool:
		return parquet.BooleanValue(v)
	case int64:
		return parquet.Int64Value(v)
	case float64:
		return parquet.DoubleValue(v)
	case string:
		return parquet.ByteArrayValue([]byte(v))
	case []byte:
		return parquet.ByteArrayValue(v)
	case *big.Int:
		b := make([]byte, 16) // two's complement
		if v.Sign() < 0 {
			v = new(big.Int).Add(v, two128)
		}
		return parquet.FixedLenByteArrayValue(v.FillBytes(b))
	}
	panic(fmt.Sprintf("a %T in a column of kind %d", v, k))
}

var two128 = new(big.Int).Lsh(big.NewInt(1), 128)

// write gives the batch to the encoder.
func (g *groupWriter) write() error {
	if g.batch == 0 {
		return nil
	}
	if g.rg == nil {
		g.w.mu.Lock()
		if n := len(g.w.free); n > 0 {
			g.rg, g.w.free = g.w.free[n-1], g.w.free[:n-1]
		} else {
			g.rg = g.w.pw.BeginRowGroup()
		}
		g.w.mu.Unlock()
	}
	for i, c := range g.rg.ColumnWriters() {
		if _, err := c.WriteRowValues(g.vals[i]); err != nil {
			return fmt.Errorf("write the copy: %w", err)
		}
		clear(g.vals[i])
		g.vals[i] = g.vals[i][:0]
	}
	g.batch = 0
	return nil
}

// end finishes the row group and appends it to the file.
func (g *groupWriter) end() error {
	if err := g.write(); err != nil || g.rg == nil {
		return err
	}
	if err := g.rg.Flush(); err != nil {
		return fmt.Errorf("write the copy: %w", err)
	}
	g.w.mu.Lock()
	defer g.w.mu.Unlock()
	if _, err := g.rg.Commit(); err != nil {
		return fmt.Errorf("write the copy: %w", err)
	}
	g.w.free = append(g.w.free, g.rg)
	g.rg, g.rows, g.bytes = nil, 0, 0
	return nil
}

func (w *file) close(footer map[string]string) error {
	for k, v := range footer {
		w.pw.SetKeyValueMetadata(k, v)
	}
	err := w.pw.Close()
	if err == nil {
		err = w.f.Sync()
	}
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("write the copy: %w", err)
	}
	return nil
}
