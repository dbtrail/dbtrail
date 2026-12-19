package baseline

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
)

// TestBitBytes_3690 pins the bytes a BIT value from a row image becomes: the
// column's width, big-endian, as a --hex-blob dump writes it. The wanted bytes
// are written by hand from MySQL's HEX(col) for each value.
func TestBitBytes_3690(t *testing.T) {
	for _, tc := range []struct {
		name     string
		declared string
		v        any
		want     []byte
		ok       bool
	}{
		{"bit(1) 0", "bit(1)", json.Number("0"), []byte{0x00}, true},
		{"bit(1) 1", "bit(1)", json.Number("1"), []byte{0x01}, true},
		{"bare bit is bit(1)", "bit", json.Number("1"), []byte{0x01}, true},
		{"upper case and spaces", "  BIT(8) ", json.Number("6"), []byte{0x06}, true},
		{"bit(8) 6", "bit(8)", json.Number("6"), []byte{0x06}, true},
		{"bit(8) 255", "bit(8)", json.Number("255"), []byte{0xff}, true},
		{"bit(9) 1 keeps the leading zero byte", "bit(9)", json.Number("1"), []byte{0x00, 0x01}, true},
		{"bit(16) 1", "bit(16)", json.Number("1"), []byte{0x00, 0x01}, true},
		{"bit(16) 65535", "bit(16)", json.Number("65535"), []byte{0xff, 0xff}, true},
		{"bit(64) max as json.Number", "bit(64)", json.Number("18446744073709551615"), bytes.Repeat([]byte{0xff}, 8), true},
		{"bit(64) max as uint64", "bit(64)", uint64(math.MaxUint64), bytes.Repeat([]byte{0xff}, 8), true},
		{"bit(64) high bit", "bit(64)", json.Number("9223372036854775808"), []byte{0x80, 0, 0, 0, 0, 0, 0, 0}, true},
		// Events indexed before #497 kept go-mysql's signed int64: the same 64 bits.
		{"bit(64) negative json.Number is its bits", "bit(64)", json.Number("-1"), bytes.Repeat([]byte{0xff}, 8), true},
		{"bit(64) negative int64 is its bits", "bit(64)", int64(math.MinInt64), []byte{0x80, 0, 0, 0, 0, 0, 0, 0}, true},
		{"int64 from a live event", "bit(8)", int64(6), []byte{0x06}, true},
		{"float64 from JSON", "bit(8)", float64(6), []byte{0x06}, true},
		{"float64 at 2^53", "bit(64)", float64(1 << 53), []byte{0x00, 0x20, 0, 0, 0, 0, 0, 0}, true},
		{"wider than declared is not truncated", "bit(1)", json.Number("300"), []byte{0x01, 0x2c}, true},

		{"negative in a narrower column", "bit(8)", json.Number("-1"), nil, false},
		{"negative int64 in a narrower column", "bit(63)", int64(-1), nil, false},
		{"float64 beyond 2^53 is not exact", "bit(64)", float64(1<<53 + 2), nil, false},
		{"fraction", "bit(8)", json.Number("5.5"), nil, false},
		{"exponent", "bit(8)", json.Number("1e3"), nil, false},
		{"beyond 64 bits", "bit(64)", json.Number("18446744073709551616"), nil, false},
		{"NaN", "bit(8)", math.NaN(), nil, false},
		{"text", "bit(8)", "6", nil, false},
		{"no width", "", json.Number("6"), nil, false},
		{"not a bit declaration", "int", json.Number("6"), nil, false},
		{"bit(0)", "bit(0)", json.Number("0"), nil, false},
		{"bit(65)", "bit(65)", json.Number("0"), nil, false},
		{"bitmap is not bit", "bitmap(8)", json.Number("6"), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := BitBytes(tc.v, tc.declared)
			if ok != tc.ok || !bytes.Equal(got, tc.want) {
				t.Errorf("BitBytes(%v, %q) = %x, %v; want %x, %v", tc.v, tc.declared, got, ok, tc.want, tc.ok)
			}
		})
	}
}
