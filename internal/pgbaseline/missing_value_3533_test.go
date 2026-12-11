package pgbaseline

import "testing"

func TestParseOneElementArray_3533(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{`{5}`, "5", true},
		{`{t}`, "t", true},
		{`{-12.50}`, "-12.50", true},
		{`{"a b"}`, "a b", true},
		{`{""}`, "", true},
		{`{"NULL"}`, "NULL", true},
		{`{"say \"hi\""}`, `say "hi"`, true},
		{`{"back\\slash"}`, `back\slash`, true},
		{`{"a,b"}`, "a,b", true},
		{`{"ab   "}`, "ab   ", true},
		{`{NULL}`, "", false},
		{`{null}`, "", false},
		{`{1,2}`, "", false},
		{`{"a","b"}`, "", false},
		{`{}`, "", false},
		{`{{1}}`, "", false},
		{`[1:1]={5}`, "", false},
		{`5`, "", false},
		{`{"open}`, "", false},
		{`{"a"b}`, "", false},
		{`{"a\}`, "", false},
		{``, "", false},
	} {
		got, ok := ParseOneElementArray(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("ParseOneElementArray(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}
