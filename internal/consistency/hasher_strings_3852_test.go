package consistency

import (
	"math/rand"
	"testing"
)

// AddStrings must give the digest AddBytes gives for the same rows: a
// baseline's digest is compared with one taken from the live table.
func TestHasher_AddStringsHashesWhatAddBytesHashes(t *testing.T) {
	rng := rand.New(rand.NewSource(3852))
	a, b := NewHasher(), NewHasher()
	row := func(values []string, nulls []bool) {
		a.AddStrings(values, nulls)
		bs := make([][]byte, len(values))
		for i, v := range values {
			if i >= len(nulls) || nulls[i] {
				continue
			}
			bs[i] = []byte(v)
		}
		b.AddBytes(bs)
		if a.Digest() != b.Digest() || a.Count() != b.Count() {
			t.Fatalf("after %q %v: %s (%d rows) from strings, %s (%d rows) from bytes", values, nulls, a.Digest(), a.Count(), b.Digest(), b.Count())
		}
	}
	row(nil, nil)
	row([]string{""}, []bool{false})
	row([]string{""}, []bool{true})
	row([]string{"a", "b"}, []bool{false}) // a column with no null flag is NULL
	row([]string{"a", "b"}, nil)
	row([]string{"a\x00b", "\x01"}, []bool{false, false})
	long := make([]byte, 70000)
	rng.Read(long)
	row([]string{string(long), "x"}, []bool{false, false})
	for range 5000 {
		n := rng.Intn(9)
		values, nulls := make([]string, n), make([]bool, rng.Intn(n+2))
		for i := range values {
			v := make([]byte, rng.Intn(40))
			rng.Read(v)
			values[i] = string(v)
		}
		for i := range nulls {
			nulls[i] = rng.Intn(4) == 0
		}
		row(values, nulls)
	}
}
