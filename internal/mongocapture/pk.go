package mongocapture

import (
	"crypto/sha256"
	"encoding/hex"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/event"
)

// maxIntegerDigits is the longest whole number written as plain digits: longer
// than any double's (309 digits), so every number a double and a Decimal128 can
// both hold gets one spelling.
const maxIntegerDigits = 400

// looksLikeOtherKey matches a text `_id` that, written bare, would be the key of
// an `_id` of another type: an ObjectId's 24 hex digits, a whole number, or
// anything that starts like JSON.
var looksLikeOtherKey = regexp.MustCompile(`^(?:[0-9a-f]{24}|-?[0-9]+|["{\[].*|true|false|null|)$`)

// PKValue is the document key as binlog_events.pk_values stores it, escaped
// (event.EscapePKValue).
//
// Two `_id` values that MongoDB takes as different documents never share a key,
// and two that it takes as the same one (5, 5.0 and NumberLong(5)) always do:
//
//   - an ObjectId is its 24 hex digits
//   - text is itself, or JSON text ("5", with the quotes) when it could be read
//     as another type's key
//   - a whole number is its digits, whatever its type
//   - any other value is its Extended JSON. Inside a document used as `_id`,
//     numbers keep their type, so {a: 5} and {a: 5.0} get two keys
//
// A key over the column's 512 characters is replaced by its SHA-256
// ({"$dbtrailSha256":"..."}): the indexer refuses a longer one, which would stop
// capture. The document's own `_id` field still holds the value.
func PKValue(id bson.RawValue) (string, error) {
	s, err := pkText(id)
	if err != nil {
		return "", err
	}
	esc := event.EscapePKValue(s)
	if utf8.RuneCountInString(esc) > event.MaxPKValuesLen {
		sum := sha256.Sum256([]byte(s))
		return `{"$dbtrailSha256":"` + hex.EncodeToString(sum[:]) + `"}`, nil
	}
	return esc, nil
}

func pkText(id bson.RawValue) (string, error) {
	switch id.Type {
	case bson.TypeObjectID:
		return id.ObjectID().Hex(), nil
	case bson.TypeString:
		s := id.StringValue()
		if !looksLikeOtherKey.MatchString(s) && !strings.ContainsAny(s, "\n\x00") {
			return s, nil
		}
		b, err := appendString(nil, s)
		return string(b), err
	case bson.TypeInt32:
		return strconv.FormatInt(int64(id.Int32()), 10), nil
	case bson.TypeInt64:
		return strconv.FormatInt(id.Int64(), 10), nil
	case bson.TypeDouble:
		if r := new(big.Rat).SetFloat64(id.Double()); r != nil {
			return numberKey(r, ""), nil // never the decimal spelling: a double is exact
		}
	case bson.TypeDecimal128:
		if r, spelled, ok := decimalRat(id.Decimal128()); ok {
			return numberKey(r, spelled), nil
		}
		// NaN and the infinities equal the double's.
		switch s := id.Decimal128().String(); s {
		case "NaN", "Infinity", "-Infinity":
			return `{"$numberDouble":"` + s + `"}`, nil
		}
	}
	b, _, err := AppendValue(nil, id)
	return string(b), err
}

// numberKey spells a number by its value, so equal numbers of different BSON
// types get one key. decimal is the spelling for a value only a Decimal128 can
// hold.
func numberKey(r *big.Rat, decimal string) string {
	if r.IsInt() {
		if s := r.Num().String(); len(s) <= maxIntegerDigits {
			return s
		}
	} else if f, exact := r.Float64(); exact {
		return string(append(appendDouble([]byte(`{"$numberDouble":"`), f), `"}`...))
	}
	return `{"$numberDecimal":"` + decimal + `"}`
}

// decimalRat is d's value, and its digits and exponent with no trailing zeros:
// 1.10 and 1.1 are one value and get one spelling.
func decimalRat(d bson.Decimal128) (r *big.Rat, spelled string, ok bool) {
	n, exp, err := d.BigInt()
	if err != nil {
		return nil, "", false // NaN or an infinity
	}
	digits := n.String()
	trimmed := strings.TrimRight(digits, "0")
	spelled = trimmed + "E" + strconv.Itoa(exp+len(digits)-len(trimmed))
	p := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(exp, -exp))), nil)
	if exp < 0 {
		return new(big.Rat).SetFrac(n, p), spelled, true
	}
	return new(big.Rat).SetInt(n.Mul(n, p)), spelled, true
}
