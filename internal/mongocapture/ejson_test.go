package mongocapture

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func rawValue(t *testing.T, v any) bson.RawValue {
	t.Helper()
	return rawDoc(t, bson.D{{Key: "v", Value: v}}).Lookup("v")
}

func rawDoc(t *testing.T, d any) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func decimal(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

var everyType = []struct {
	name  string
	in    any
	want  string
	depth int
}{
	{"int32", int32(5), `5`, 0},
	{"double whole", 5.0, `5.0`, 0},
	{"double large", 1e300, `1e+300`, 0},
	{"double small", 0.1, `0.1`, 0},
	{"double NaN", math.NaN(), `{"$numberDouble":"NaN"}`, 1},
	{"double -Inf", math.Inf(-1), `{"$numberDouble":"-Infinity"}`, 1},
	{"int64 past 2^53", int64(9007199254740993), `{"$numberLong":"9007199254740993"}`, 1},
	{"decimal", "", `{"$numberDecimal":"1.10"}`, 1},
	{"string", "a\"b\n€", `"a\"b\n€"`, 0},
	{"bool", true, `true`, 0},
	{"null", nil, `null`, 0},
	{"objectid", bson.ObjectID{0x65, 1}, `{"$oid":"650100000000000000000000"}`, 1},
	{"date", bson.DateTime(1767187800123), `{"$date":"2025-12-31T13:30:00.123Z"}`, 1},
	{"date before 1970", bson.DateTime(-1), `{"$date":{"$numberLong":"-1"}}`, 2},
	{"date past 9999", bson.DateTime(253402300800000), `{"$date":{"$numberLong":"253402300800000"}}`, 2},
	{"binary", bson.Binary{Subtype: 4, Data: []byte{1, 2, 255}}, `{"$binary":{"base64":"AQL/","subType":"04"}}`, 2},
	{"timestamp", bson.Timestamp{T: 7, I: 2}, `{"$timestamp":{"t":7,"i":2}}`, 2},
	{"regex", bson.Regex{Pattern: "^a", Options: "i"}, `{"$regularExpression":{"options":"i","pattern":"^a"}}`, 2},
	{"code", bson.JavaScript("f()"), `{"$code":"f()"}`, 1},
	{"code with scope", bson.CodeWithScope{Code: "f()", Scope: bson.D{{Key: "x", Value: int32(1)}}}, `{"$code":"f()","$scope":{"x":1}}`, 2},
	{"symbol", bson.Symbol("s"), `{"$symbol":"s"}`, 1},
	{"dbpointer", bson.DBPointer{DB: "a.b", Pointer: bson.ObjectID{1}}, `{"$dbPointer":{"$id":{"$oid":"010000000000000000000000"},"$ref":"a.b"}}`, 3},
	{"undefined", bson.Undefined{}, `{"$undefined":true}`, 1},
	{"minkey", bson.MinKey{}, `{"$minKey":1}`, 1},
	{"maxkey", bson.MaxKey{}, `{"$maxKey":1}`, 1},
	{"document keeps its order", bson.D{{Key: "z", Value: int32(1)}, {Key: "a", Value: bson.A{int32(1), "x"}}}, `{"z":1,"a":[1,"x"]}`, 2},
	{"empty document", bson.D{}, `{}`, 1},
	{"empty array", bson.A{}, `[]`, 1},
}

func TestAppendValue(t *testing.T) {
	for _, c := range everyType {
		t.Run(c.name, func(t *testing.T) {
			if c.name == "decimal" {
				c.in = decimal(t, "1.10")
			}
			v := rawValue(t, c.in)
			got, depth, err := AppendValue(nil, v)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != c.want || depth != c.depth {
				t.Errorf("got %s at depth %d, want %s at depth %d", got, depth, c.want, c.depth)
			}
			if !json.Valid(got) {
				t.Error("not valid JSON")
			}
			// Nothing is lost: the driver reads back the same BSON, type included.
			// "undefined" is left out, which the driver reads back as itself only
			// in canonical mode.
			var back bson.Raw
			if err := bson.UnmarshalExtJSON([]byte(`{"v":`+string(got)+`}`), false, &back); err != nil {
				t.Fatalf("the driver cannot read it back: %v", err)
			}
			if !back.Lookup("v").Equal(v) {
				t.Errorf("read back as %v, was %v", back.Lookup("v"), v)
			}
		})
	}
}

func TestRowLimits(t *testing.T) {
	nested := func(levels int) bson.D {
		d := bson.D{{Key: "x", Value: int32(1)}}
		for range levels - 1 {
			d = bson.D{{Key: "x", Value: d}}
		}
		return d
	}
	// The integration test checks 100 against MySQL itself.
	if _, _, err := Row(rawDoc(t, nested(100))); err != nil {
		t.Errorf("100 levels: %v", err)
	}
	if _, _, err := Row(rawDoc(t, nested(101))); !errors.Is(err, errNotStorable) {
		t.Errorf("101 levels: %v, want errNotStorable", err)
	}
	long := strings.Repeat("k", 65536)
	for name, d := range map[string]bson.D{
		"top":    {{Key: long, Value: int32(1)}},
		"nested": {{Key: "a", Value: bson.D{{Key: long, Value: int32(1)}}}},
	} {
		if _, _, err := Row(rawDoc(t, d)); !errors.Is(err, errNotStorable) {
			t.Errorf("%s field name too long: %v, want errNotStorable", name, err)
		}
	}
}

func TestPKValue(t *testing.T) {
	oid := bson.ObjectID{0x65, 0xa1}
	same := map[string][]any{
		oid.Hex():                       {oid},
		"5":                             {int32(5), int64(5), 5.0, decimal(t, "5"), decimal(t, "5.00"), decimal(t, "0.5E1")},
		"0":                             {int32(0), 0.0, math.Copysign(0, -1), decimal(t, "0"), decimal(t, "-0.0")},
		"-7":                            {int32(-7), -7.0},
		"9007199254740993":              {int64(9007199254740993), decimal(t, "9007199254740993")},
		`{"$numberDouble":"2.5"}`:       {2.5, decimal(t, "2.5"), decimal(t, "2.50")},
		`{"$numberDouble":"0.1"}`:       {0.1},
		`{"$numberDecimal":"1E-1"}`:     {decimal(t, "0.1"), decimal(t, "0.10")}, // 0.1 is not a double
		`{"$numberDouble":"NaN"}`:       {math.NaN(), decimal(t, "NaN")},
		`{"$numberDouble":"-Infinity"}`: {math.Inf(-1), decimal(t, "-Infinity")},
		"order-1":                       {"order-1"},
		`"5"`:                           {"5"},
		`"-5"`:                          {"-5"},
		`"` + oid.Hex() + `"`:           {oid.Hex()},
		`"{\\"a\\":1}"`:                 {`{"a":1}`},
		`"true"`:                        {"true"},
		"true":                          {true},
		`""`:                            {""},
		`a\|b\\c`:                       {`a|b\c`},
		`{"b":1,"a":"x"}`:               {bson.D{{Key: "b", Value: int32(1)}, {Key: "a", Value: "x"}}},
	}
	for want, ids := range same {
		for _, id := range ids {
			got, err := PKValue(rawValue(t, id))
			if err != nil {
				t.Errorf("%v: %v", id, err)
			} else if got != want {
				t.Errorf("%T %v: got %s, want %s", id, id, got, want)
			}
		}
	}
}

func TestPKValueTooLong(t *testing.T) {
	key := func(s string) string {
		k, err := PKValue(rawValue(t, s))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	fits := strings.Repeat("é", 512)
	if key(fits) != fits {
		t.Error("512 characters fit and must be stored as they are")
	}
	a, b := key(fits+"a"), key(fits+"b")
	if a == b || !strings.HasPrefix(a, `{"$dbtrailSha256":"`) || len(a) > 512 {
		t.Errorf("two long keys: %s and %s", a, b)
	}
	// Escaping can take a short one over the limit.
	if k := key(strings.Repeat("|", 300)); !strings.HasPrefix(k, `{"$dbtrailSha256":"`) {
		t.Errorf("escaped key of 600 characters stored as is: %d", len(k))
	}
	// The largest number of digits a decimal gives.
	if k, err := PKValue(rawValue(t, decimal(t, "1E+6000"))); err != nil || k != `{"$numberDecimal":"1E6000"}` {
		t.Errorf("1E+6000: %s, %v", k, err)
	}
}
