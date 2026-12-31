package mongocolumns

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func e(k string, v any) bson.E { return bson.E{Key: k, Value: v} }

func raw(t testing.TB, d any) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func dec(t testing.TB, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func choose(t testing.TB, l Limits, docs ...bson.Raw) []Field {
	t.Helper()
	var o Observer
	for _, d := range docs {
		if err := o.Add(d); err != nil {
			t.Fatal(err)
		}
	}
	return o.Choose(l)
}

func ddl(cols []Field) string { return Type{Kind: Struct, Fields: cols}.DDL() }

// all keeps every field, however rare.
var all = Limits{MaxColumns: 1000, MaxKeys: 100, KeyShare: 0.05, MaxDepth: 8}

func TestChooseTypes(t *testing.T) {
	docs := []bson.Raw{
		raw(t, bson.D{e("_id", bson.ObjectID{1}), e("n", 1), e("x", 1), e("price", dec(t, "1.250")), e("who", "a"), e("when", bson.DateTime(1)),
			e("ok", true), e("nothing", nil), e("re", bson.Regex{Pattern: "a"}), e("in", bson.D{e("a", 1)}), e("l", bson.A{1, 2}), e("empty", bson.A{}), e("bin", bson.Binary{Data: []byte{1}})}),
		raw(t, bson.D{e("_id", bson.ObjectID{2}), e("n", int64(2)), e("x", 1.5), e("price", dec(t, "3")), e("who", "b"), e("in", bson.D{e("b", bson.A{bson.D{e("c", "x")}})})}),
		raw(t, bson.D{e("_id", bson.ObjectID{3}), e("who", 5), e("Who", "c"), e("_rest", 1), e("in", "text")}),
	}
	want := `STRUCT("_id" VARCHAR, "in" STRUCT("a" BIGINT, "b" STRUCT("c" VARCHAR)[]), "who" VARCHAR, "n" BIGINT, "price" DECIMAL(38,3), "x" DOUBLE, ` +
		`"bin" BLOB, "empty" VARCHAR, "l" BIGINT[], "ok" BOOLEAN, "re" VARCHAR, "when" TIMESTAMP)`
	if got := ddl(choose(t, all, docs...)); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestChooseLimits(t *testing.T) {
	var docs []bson.Raw
	for i := range 300 {
		d := bson.D{e("_id", i), e("ages", bson.D{e(fmt.Sprintf("user%d", i), i)}), e("fixed", bson.D{e("a", 1), e("b", bson.D{e("c", 1)})})}
		if i == 0 {
			d = append(d, e("rare", 1))
		}
		docs = append(docs, raw(t, d))
	}
	l := all
	l.MinShare = 0.01
	if got, want := ddl(choose(t, l, docs...)), `STRUCT("_id" BIGINT, "ages" VARCHAR, "fixed" STRUCT("a" BIGINT, "b" STRUCT("c" BIGINT)))`; got != want {
		t.Errorf("names as data, and a rare field: %s, want %s", got, want)
	}
	l.MinShare, l.MinDocs = 0, 10
	if got := ddl(choose(t, l, docs...)); strings.Contains(got, "rare") {
		t.Errorf("a field of one document in 300 got a column: %s", got)
	}
	l.MaxColumns = 3
	if got, want := ddl(choose(t, l, docs...)), `STRUCT("_id" BIGINT, "ages" VARCHAR, "fixed" STRUCT("a" BIGINT))`; got != want {
		t.Errorf("three columns: %s, want %s", got, want)
	}
	l = all
	l.MaxDepth = 2
	if got, want := ddl(choose(t, l, docs[1:]...)), `STRUCT("_id" BIGINT, "ages" VARCHAR, "fixed" STRUCT("a" BIGINT, "b" VARCHAR))`; got != want {
		t.Errorf("two levels: %s, want %s", got, want)
	}
}

func TestSplit(t *testing.T) {
	cols := []Field{{"_id", Type{Kind: Int}}, {"x", Type{Kind: Double}}, {"p", Type{Kind: Decimal, Scale: 2}}, {"s", Type{Kind: String}},
		{"in", Type{Kind: Struct, Fields: []Field{{"a", Type{Kind: Int}}}}}, {"l", Type{Kind: List, Elem: &Type{Kind: Struct, Fields: []Field{{"q", Type{Kind: Int}}}}}}, {"b", Type{Kind: Binary}}}
	for name, c := range map[string]struct {
		doc     bson.D
		vals    []any
		rest    string
		misfits []string
	}{
		"fits": {bson.D{e("_id", 1), e("x", 2), e("p", dec(t, "1.5")), e("s", "a"), e("in", bson.D{e("a", int64(3))}), e("l", bson.A{bson.D{e("q", 1)}, nil})},
			[]any{int64(1), 2.0, big.NewInt(150), "a", []any{int64(3)}, []any{[]any{int64(1)}, nil}, nil}, "", nil},
		"new fields": {bson.D{e("_id", 1), e("new", "n"), e("in", bson.D{e("a", 1), e("z", int64(2))})},
			[]any{int64(1), nil, nil, nil, []any{int64(1)}, nil, nil}, `{"new":"n","in":{"z":{"$numberLong":"2"}}}`, nil},
		"other types": {bson.D{e("_id", "one"), e("x", "2"), e("s", 5), e("in", bson.A{1})},
			[]any{nil, nil, nil, nil, nil, nil, nil}, `{"_id":"one","x":"2","s":5,"in":[1]}`, []string{"_id", "x", "s", "in"}},
		"a number the column cannot hold": {bson.D{e("x", int64(9007199254740993)), e("p", dec(t, "0.001"))},
			[]any{nil, nil, nil, nil, nil, nil, nil}, `{"x":{"$numberLong":"9007199254740993"},"p":{"$numberDecimal":"0.001"}}`, []string{"x", "p"}},
		"an element that does not fit": {bson.D{e("l", bson.A{bson.D{e("q", 1), e("r", 2)}, "t", bson.D{e("q", 3)}})},
			[]any{nil, nil, nil, nil, nil, []any{[]any{int64(1)}, nil, []any{int64(3)}}, nil}, `{"l":[{"q":1,"r":2},"t",{"q":3}]}`, []string{"l[]"}},
		"a binary subtype": {bson.D{e("b", bson.Binary{Subtype: 4, Data: []byte{1}})},
			[]any{nil, nil, nil, nil, nil, nil, []byte{1}}, `{"b":{"$binary":{"base64":"AQ==","subType":"04"}}}`, nil},
		"a name twice":     {bson.D{e("s", "a"), e("s", "b")}, []any{nil, nil, nil, "a", nil, nil, nil}, `{"s":"b"}`, nil},
		"null is no value": {bson.D{e("s", nil)}, []any{nil, nil, nil, nil, nil, nil, nil}, "", nil},
	} {
		got, err := Split(raw(t, c.doc), cols)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !reflect.DeepEqual(got.Values, c.vals) || string(got.Rest) != c.rest || !slices.Equal(got.Misfits, c.misfits) {
			t.Errorf("%s:\n got %v rest %s misfits %v\nwant %v rest %s misfits %v", name, got.Values, got.Rest, got.Misfits, c.vals, c.rest, c.misfits)
		}
		same(t, raw(t, c.doc), cols, got)
	}
}

// same fails unless the columns and the rest together hold all of the document,
// but for what the package says SQL has no room for.
func same(t testing.TB, doc bson.Raw, cols []Field, r Row) {
	t.Helper()
	rest := map[string]any{}
	if r.Rest != nil {
		if err := json.Unmarshal(r.Rest, &rest); err != nil {
			t.Fatalf("rest %s: %v", r.Rest, err)
		}
	}
	if got, want := join(cols, r.Values, rest), normal(doc); !reflect.DeepEqual(any(got), want) {
		for k := range want.(map[string]any) {
			if g, w := got[k], want.(map[string]any)[k]; !reflect.DeepEqual(g, w) {
				t.Errorf("%s:\n got %v\nwant %v", k, g, w)
			}
		}
		t.Fatalf("document not whole; rest %s", r.Rest)
	}
}

func number(r *big.Rat) string { return "#" + r.RatString() }

// normal is a value without what the columns do not keep.
func normal(v any) any {
	switch v := v.(type) {
	case bson.Raw:
		out := map[string]any{}
		elems, _ := v.Elements()
		for _, el := range elems {
			if x := normal(el.Value()); x != nil {
				out[el.Key()] = x // the last of a name twice, as JSON readers do
			}
		}
		return out
	case bson.RawValue:
		switch v.Type {
		case bson.TypeNull, bson.TypeUndefined:
			return nil
		case bson.TypeInt32, bson.TypeInt64:
			return number(new(big.Rat).SetInt64(v.AsInt64()))
		case bson.TypeDouble:
			if r := new(big.Rat).SetFloat64(v.Double()); r != nil {
				return number(r)
			}
			return fmt.Sprint("#", v.Double())
		case bson.TypeDecimal128:
			if r, ok := new(big.Rat).SetString(v.Decimal128().String()); ok {
				return number(r)
			}
			return "#" + v.Decimal128().String()
		case bson.TypeEmbeddedDocument:
			return normal(v.Document())
		case bson.TypeArray:
			vals, _ := v.Array().Values()
			out := []any{}
			for _, x := range vals {
				out = append(out, normal(x))
			}
			return out
		case bson.TypeObjectID:
			return "oid " + v.ObjectID().Hex()
		case bson.TypeDateTime:
			return fmt.Sprint("date ", v.DateTime())
		case bson.TypeBinary:
			s, b := v.Binary()
			return fmt.Sprintf("bin %x %x", s, b)
		case bson.TypeString:
			return v.StringValue()
		case bson.TypeBoolean:
			return v.Boolean()
		}
		return v.String()
	}
	panic(fmt.Sprintf("%T", v))
}

// extended reads Extended JSON to the same form.
func extended(v any) any {
	switch v := v.(type) {
	case nil:
		return nil
	case map[string]any, []any, float64:
		b, _ := json.Marshal(map[string]any{"v": v})
		var r bson.Raw
		if err := bson.UnmarshalExtJSON(b, false, &r); err != nil {
			panic(err)
		}
		return normal(r.Lookup("v"))
	}
	return v
}

func join(cols []Field, vals []any, rest map[string]any) map[string]any {
	out := map[string]any{}
	for i, c := range cols {
		if v := column(&c.Type, vals[i]); v != nil {
			out[c.Name] = v
		}
	}
	for i := range cols {
		c := &cols[i]
		sub, ok := rest[c.Name].(map[string]any)
		if have, is := out[c.Name].(map[string]any); ok && is && c.Type.Kind == Struct { // one object in two parts
			for k, v := range join(c.Type.Fields, vals[i].([]any), sub) {
				have[k] = v
			}
			delete(rest, c.Name)
		}
	}
	for k, v := range rest {
		if x := extended(v); x != nil {
			out[k] = x // a list, too: the rest has it complete
		}
	}
	return out
}

func column(t *Type, v any) any {
	if v == nil {
		return nil
	}
	switch t.Kind {
	case Int:
		return number(new(big.Rat).SetInt64(v.(int64)))
	case Double:
		if r := new(big.Rat).SetFloat64(v.(float64)); r != nil {
			return number(r)
		}
		return fmt.Sprint("#", v)
	case Decimal:
		return number(new(big.Rat).SetFrac(v.(*big.Int), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(t.Scale)), nil)))
	case ObjectID:
		return "oid " + v.(string)
	case Date:
		return fmt.Sprint("date ", v)
	case Binary:
		return fmt.Sprintf("bin 0 %x", v)
	case JSON:
		var x any
		if err := json.Unmarshal([]byte(v.(string)), &x); err != nil {
			panic(err)
		}
		return extended(x)
	case Struct:
		return join(t.Fields, v.([]any), map[string]any{})
	case List:
		out := []any{}
		for _, el := range v.([]any) {
			out = append(out, column(t.Elem, el))
		}
		return out
	}
	return v
}

// TestDataset runs the rules over a file of JSON documents, one a line, and says
// what they gave:
//
//	MONGO_COLUMNS_DATASET=/path/file.jsonl go test -v -run TestDataset ./internal/mongocolumns
//
// The columns come from the first MONGO_COLUMNS_SAMPLE documents (5,000), so the
// rest of the file is documents the sample did not see.
func TestDataset(t *testing.T) {
	path := os.Getenv("MONGO_COLUMNS_DATASET")
	if path == "" {
		t.Skip("skipping: MONGO_COLUMNS_DATASET not set")
	}
	sample := 5000
	fmt.Sscan(os.Getenv("MONGO_COLUMNS_SAMPLE"), &sample)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 64<<20)
	var docs []bson.Raw
	bytes := 0
	for sc.Scan() {
		var r bson.Raw
		if err := bson.UnmarshalExtJSON(sc.Bytes(), false, &r); err != nil {
			t.Fatal(err)
		}
		docs, bytes = append(docs, r), bytes+len(sc.Bytes())
	}
	start := time.Now()
	cols := choose(t, DefaultLimits, docs[:min(sample, len(docs))]...)
	observed := time.Since(start)
	rows := make([]Row, len(docs))
	start = time.Now()
	withRest, rest, misfits := 0, 0, map[string]int{}
	for i, d := range docs {
		if rows[i], err = Split(d, cols); err != nil {
			t.Fatal(err)
		}
		if n := len(rows[i].Rest); n > 0 {
			withRest, rest = withRest+1, rest+n
		}
		for _, m := range rows[i].Misfits {
			misfits[m]++
		}
	}
	split := time.Since(start)
	for i, d := range docs {
		same(t, d, cols, rows[i])
	}
	names := make([]string, 0, len(misfits))
	for k := range misfits {
		names = append(names, k)
	}
	slices.SortFunc(names, func(a, b string) int { return misfits[b] - misfits[a] })
	t.Logf("%d documents, %d bytes of JSON, columns from the first %d: %d (%d at the top)", len(docs), bytes, sample, leaves(cols), len(cols))
	t.Logf("choosing took %s, splitting %s", observed.Round(time.Millisecond), split.Round(time.Millisecond))
	t.Logf("rest: in %.1f%% of the documents, %.1f%% of the bytes", 100*float64(withRest)/float64(len(docs)), 100*float64(rest)/float64(bytes))
	for _, k := range names[:min(12, len(names))] {
		t.Logf("other type: %s in %d", k, misfits[k])
	}
	if out := os.Getenv("MONGO_COLUMNS_OUT"); out != "" { // for DuckDB: read_json(columns = ...)
		write(t, out, cols, rows)
	}
}

func leaves(cols []Field) (n int) {
	for _, c := range cols {
		t := &c.Type
		for t.Kind == List {
			t = t.Elem
		}
		if t.Kind == Struct {
			n += leaves(t.Fields)
		} else {
			n++
		}
	}
	return n
}

func write(t testing.TB, out string, cols []Field, rows []Row) {
	f, err := os.Create(out + ".jsonl")
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, r := range rows {
		m := plain(cols, r.Values)
		if r.Rest != nil {
			m[RestColumn] = string(r.Rest)
		}
		if err := enc.Encode(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	var b strings.Builder
	for _, c := range append(slices.Clone(cols), Field{RestColumn, Type{Kind: JSON}}) {
		fmt.Fprintf(&b, "%s\t%s\n", c.Name, c.Type.DDL())
	}
	if err := os.WriteFile(out+".columns", []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func plain(cols []Field, vals []any) map[string]any {
	m := map[string]any{}
	for i, c := range cols {
		if v := plainValue(&c.Type, vals[i]); v != nil {
			m[c.Name] = v
		}
	}
	return m
}

func plainValue(t *Type, v any) any {
	if v == nil {
		return nil
	}
	switch t.Kind {
	case Struct:
		return plain(t.Fields, v.([]any))
	case List:
		out := []any{}
		for _, el := range v.([]any) {
			out = append(out, plainValue(t.Elem, el))
		}
		return out
	case Date:
		return time.UnixMilli(v.(int64)).UTC().Format("2006-01-02 15:04:05.000")
	case Decimal:
		return column(t, v)
	case Binary:
		return base64.StdEncoding.EncodeToString(v.([]byte))
	}
	return v
}
