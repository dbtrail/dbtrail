package fieldorder

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"
)

func scalar(dst []byte, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	return append(dst, b...), err
}

// back is the object as it reads again from sorted JSON and its order.
func back(t *testing.T, doc, order string) string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(doc))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatal(err)
	}
	out, err := Append(nil, m, order, Render{Scalar: scalar})
	if err != nil {
		t.Fatalf("%s with %q: %v", doc, order, err)
	}
	var b bytes.Buffer
	if err := json.Compact(&b, out); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func orderOf(t *testing.T, doc string) string {
	t.Helper()
	n, err := read(json.NewDecoder(strings.NewReader(doc)))
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]json.RawMessage
	if err := json.Unmarshal([]byte(doc), &values); err != nil {
		t.Fatal(err)
	}
	return Of(n.fields, values)
}

func TestOrder(t *testing.T) {
	for doc, want := range map[string]string{
		`{}`: "", `{"b":1}`: "", `{"a":1,"b":{"c":1,"d":2}}`: "",
		`{"c":1,"a":2,"b":3}`:       "2.0.1",
		`{"b":1,"a":2,"c":3,"d":4}`: "1.0",
		`{"a":{"y":1,"x":2},"b":[{"q":1,"p":2},7,[{"q":1,"p":2}]],"c":{"x":1,"y":2}}`: ",1.0,=,=",
	} {
		got := orderOf(t, doc)
		if got != want {
			t.Errorf("%s: %q, want %q", doc, got, want)
		}
		if b := back(t, doc, got); b != doc {
			t.Errorf("%s reads back as %s", doc, b)
		}
	}
	if got := Of([]string{"b", "a"}, map[string]json.RawMessage{"b": json.RawMessage(`{"x":1,"x":2}`), "a": json.RawMessage("1")}); got != "" {
		t.Errorf("a field twice: %q", got)
	}
	for _, bad := range []string{"0.1.2.3", "0.0", "x", "5.0", "1"} {
		if _, err := Append(nil, map[string]any{"a": 1, "b": 2}, bad, Render{Scalar: scalar}); err == nil {
			t.Errorf("%q was taken", bad)
		}
	}
}

func TestOrderOfAnyDocument(t *testing.T) {
	var value func(depth int) string
	object := func(depth int) string {
		var parts []string
		for _, i := range rand.Perm(14)[:rand.N(14)] {
			parts = append(parts, `"`+string(rune('a'+i))+`":`+value(depth+1))
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	value = func(depth int) string {
		switch n := rand.N(4); {
		case depth < 4 && n == 0:
			return object(depth)
		case depth < 4 && n == 1:
			var parts []string
			for range rand.N(4) {
				parts = append(parts, value(depth+1))
			}
			return "[" + strings.Join(parts, ",") + "]"
		}
		return `"x"`
	}
	for range 3000 {
		doc := object(0)
		if got := back(t, doc, orderOf(t, doc)); got != doc {
			t.Fatalf("%s reads back as %s", doc, got)
		}
	}
}
