package baseline

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// BitBytes renders a numeric BIT value as the bytes MySQL stores for a BIT(M)
// column: ceil(M/8) bytes, big-endian, zero-padded at the front. That is what
// the server's text protocol returns, what a --hex-blob dump writes as 0x<hex>,
// and so what a baseline Parquet holds for the column. The binary log carries
// the same value as an integer (go-mysql decodes BIT as int64, and the indexed
// row image keeps it as a json.Number), so every producer that turns a row
// image into a copy or compares one with the source converts through here
// (#769, #3690).
//
// declared is the column type as SHOW CREATE TABLE or information_schema's
// COLUMN_TYPE spells it: "bit(12)" is two bytes, and a bare "bit" is BIT(1),
// as in MySQL.
//
// ok is false when the width is unknown (an empty or non-BIT declaration) or
// the value is not an exact integer that fits 64 bits: a fraction, a float64
// beyond 2^53, text, or a negative number for a column narrower than 64 bits.
// A negative number for BIT(64) is the same 64 bits read as signed (events
// indexed before #497 kept go-mysql's int64), so it is read back as unsigned.
// A value wider than the declared width is never truncated: it renders at its
// own width, so a divergent value still differs.
func BitBytes(v any, declared string) ([]byte, bool) {
	width := bitByteWidth(declared)
	if width == 0 {
		return nil, false
	}
	u, ok := bitUint(v, width == 8)
	if !ok {
		return nil, false
	}
	if need := max((bits.Len64(u)+7)/8, 1); need > width {
		width = need
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], u)
	return buf[8-width:], true
}

// bitByteWidth is ceil(M/8) for a "bit(M)" declaration, 1 for a bare "bit",
// and 0 when the declaration is not a BIT or M is outside MySQL's 1..64.
func bitByteWidth(declared string) int {
	token, args, _, _ := splitDeclaredType(strings.ToLower(strings.TrimSpace(declared)))
	if token != "bit" {
		return 0
	}
	args = strings.TrimSpace(args)
	if args == "" {
		return 1
	}
	m, err := strconv.Atoi(args)
	if err != nil || m < 1 || m > 64 {
		return 0
	}
	return (m + 7) / 8
}

// bitUint reads an exact integer out of the shapes a row image can carry for
// a BIT column. signed64 accepts a negative 64-bit integer as its two's
// complement bits (BIT(64) only).
func bitUint(v any, signed64 bool) (uint64, bool) {
	fromSigned := func(i int64) (uint64, bool) {
		if i < 0 && !signed64 {
			return 0, false
		}
		return uint64(i), true
	}
	switch n := v.(type) {
	case json.Number:
		if u, err := strconv.ParseUint(n.String(), 10, 64); err == nil {
			return u, true
		}
		if i, err := strconv.ParseInt(n.String(), 10, 64); err == nil {
			return fromSigned(i)
		}
		return 0, false
	case uint64:
		return n, true
	case uint32:
		return uint64(n), true
	case uint16:
		return uint64(n), true
	case uint8:
		return uint64(n), true
	case uint:
		return uint64(n), true
	case int64:
		return fromSigned(n)
	case int32:
		return fromSigned(int64(n))
	case int16:
		return fromSigned(int64(n))
	case int8:
		return fromSigned(int64(n))
	case int:
		return fromSigned(int64(n))
	case float64:
		if n < 0 || n != math.Trunc(n) || n > 1<<53 {
			return 0, false
		}
		return uint64(n), true
	}
	return 0, false
}
