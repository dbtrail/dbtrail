package mongocapture

import (
	"encoding/json"
	"testing"
)

func TestSameStored(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{`{"a":1,"b":[1.5,null]}`, `{"b": [1.5, null], "a": 1}`, true},
		{`1e3`, `1000.0`, true},
		{`3`, `3.0`, false},
		{`{"$numberLong":"9007199254740993"}`, `{"$numberLong": "9007199254740992"}`, false},
		{`2147483647`, `2147483646`, false},
		{`{"a":1}`, `{"a": 1, "b": 1}`, false},
		{`[1,2]`, `[2, 1]`, false},
		{`"1"`, `1`, false},
	} {
		if got := sameStored(json.RawMessage(c.a), json.RawMessage(c.b)); got != c.want {
			t.Errorf("%s and %s: %v", c.a, c.b, got)
		}
	}
}
