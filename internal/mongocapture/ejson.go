package mongocapture

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/fieldorder"
)

// What MySQL's JSON type refuses. A document past either limit makes the whole
// INSERT fail, so capture leaves the change out and records it
// (SkipNotStorable) instead of stopping every collection.
const (
	MaxIndexDepth  = 100
	maxIndexKeyLen = 65535
)

// errNotStorable: the index cannot hold the document.
var errNotStorable = errors.New("the index cannot hold this document")

// AppendValue appends v as JSON to dst and reports how deep that JSON nests (a
// scalar is 0).
//
// The form is MongoDB Extended JSON v2, chosen per type so that the value reads
// naturally and its BSON type can still be told from the text alone:
//
//   - int32 is a bare integer: 5
//   - double is a bare number that always carries a point or an exponent: 5.0
//   - int64 is wrapped: {"$numberLong":"5"}. Bare, it would read as an int32,
//     and past 2^53 a JSON reader would round it
//   - every other type without a JSON form is wrapped as Extended JSON does
//
// Relaxed Extended JSON writes int32 and int64 alike and canonical wraps every
// number, which makes the common values unreadable.
//
// A user's own document that looks like a wrapper ({"$numberLong":"5"} stored
// as a document) cannot be told from the wrapped value. Extended JSON has the
// same limit.
func AppendValue(dst []byte, v bson.RawValue) ([]byte, int, error) {
	switch v.Type {
	case bson.TypeDouble:
		return appendDouble(dst, v.Double()), wrapDepth(math.IsNaN(v.Double()) || math.IsInf(v.Double(), 0)), nil
	case bson.TypeString:
		out, err := AppendString(dst, v.StringValue())
		return out, 0, err
	case bson.TypeEmbeddedDocument:
		return AppendDocument(dst, v.Document())
	case bson.TypeArray:
		vals, err := v.Array().Values()
		if err != nil {
			return nil, 0, fmt.Errorf("read an array: %w", err)
		}
		dst = append(dst, '[')
		deepest := 0
		for i, e := range vals {
			if i > 0 {
				dst = append(dst, ',')
			}
			var d int
			if dst, d, err = AppendValue(dst, e); err != nil {
				return nil, 0, err
			}
			deepest = max(deepest, d)
		}
		return append(dst, ']'), deepest + 1, nil
	case bson.TypeBinary:
		sub, b := v.Binary()
		dst = append(dst, `{"$binary":{"base64":"`...)
		dst = base64.StdEncoding.AppendEncode(dst, b)
		dst = append(dst, fmt.Sprintf(`","subType":"%02x"}}`, sub)...)
		return dst, 2, nil
	case bson.TypeUndefined:
		return append(dst, `{"$undefined":true}`...), 1, nil
	case bson.TypeObjectID:
		return append(dst, `{"$oid":"`+v.ObjectID().Hex()+`"}`...), 1, nil
	case bson.TypeBoolean:
		return strconv.AppendBool(dst, v.Boolean()), 0, nil
	case bson.TypeDateTime:
		return appendDate(dst, v.DateTime())
	case bson.TypeNull:
		return append(dst, "null"...), 0, nil
	case bson.TypeRegex:
		p, o := v.Regex()
		return appendWrapped(dst, "$regularExpression", 2, map[string]any{"pattern": p, "options": o})
	case bson.TypeDBPointer:
		ns, id := v.DBPointer()
		return appendWrapped(dst, "$dbPointer", 3, map[string]any{"$ref": ns, "$id": map[string]string{"$oid": id.Hex()}})
	case bson.TypeJavaScript:
		return appendWrapped(dst, "$code", 1, v.JavaScript())
	case bson.TypeSymbol:
		return appendWrapped(dst, "$symbol", 1, v.Symbol())
	case bson.TypeCodeWithScope:
		code, scope := v.CodeWithScope()
		dst = append(dst, `{"$code":`...)
		dst, err := AppendString(dst, code)
		if err != nil {
			return nil, 0, err
		}
		dst = append(dst, `,"$scope":`...)
		dst, d, err := AppendDocument(dst, scope)
		if err != nil {
			return nil, 0, err
		}
		return append(dst, '}'), d + 1, nil
	case bson.TypeInt32:
		return strconv.AppendInt(dst, int64(v.Int32()), 10), 0, nil
	case bson.TypeTimestamp:
		t, i := v.Timestamp()
		return append(dst, fmt.Sprintf(`{"$timestamp":{"t":%d,"i":%d}}`, t, i)...), 2, nil
	case bson.TypeInt64:
		return append(dst, fmt.Sprintf(`{"$numberLong":"%d"}`, v.Int64())...), 1, nil
	case bson.TypeDecimal128:
		return append(dst, `{"$numberDecimal":"`+v.Decimal128().String()+`"}`...), 1, nil
	case bson.TypeMinKey:
		return append(dst, `{"$minKey":1}`...), 1, nil
	case bson.TypeMaxKey:
		return append(dst, `{"$maxKey":1}`...), 1, nil
	}
	return nil, 0, fmt.Errorf("BSON type 0x%02x is not known", byte(v.Type))
}

// AppendDocument appends a document as a JSON object, its fields in the
// document's order. MySQL's JSON type does not keep that order (see keepOrder).
func AppendDocument(dst []byte, doc bson.Raw) ([]byte, int, error) {
	elems, err := doc.Elements()
	if err != nil {
		return nil, 0, fmt.Errorf("read a document: %w", err)
	}
	dst = append(dst, '{')
	deepest := 0
	for i, e := range elems {
		if i > 0 {
			dst = append(dst, ',')
		}
		if len(e.Key()) > maxIndexKeyLen {
			return nil, 0, errNotStorable
		}
		if dst, err = AppendString(dst, e.Key()); err != nil {
			return nil, 0, err
		}
		dst = append(dst, ':')
		var d int
		if dst, d, err = AppendValue(dst, e.Value()); err != nil {
			return nil, 0, err
		}
		deepest = max(deepest, d)
	}
	return append(dst, '}'), deepest + 1, nil
}

// Row is a document as a row: each top-level field with its value as JSON. size
// is the length of that JSON, for the writer's batches.
func Row(doc bson.Raw) (row map[string]any, size int, err error) {
	elems, err := doc.Elements()
	if err != nil {
		return nil, 0, fmt.Errorf("read a document: %w", err)
	}
	row = make(map[string]any, len(elems))
	for _, e := range elems {
		b, depth, err := AppendValue(nil, e.Value())
		if err != nil {
			return nil, 0, fmt.Errorf("field %q: %w", e.Key(), err)
		}
		if depth+1 > MaxIndexDepth || len(e.Key()) > maxIndexKeyLen || e.Key() == fieldorder.Key {
			return nil, 0, errNotStorable
		}
		row[e.Key()] = json.RawMessage(b)
		size += len(e.Key()) + len(b) + 4
	}
	return row, size, nil
}

func wrapDepth(wrapped bool) int {
	if wrapped {
		return 1
	}
	return 0
}

// AppendString appends s as a JSON string.
func AppendString(dst []byte, s string) ([]byte, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	return append(dst, b...), nil
}

func appendWrapped(dst []byte, key string, depth int, v any) ([]byte, int, error) {
	b, err := json.Marshal(map[string]any{key: v})
	if err != nil {
		return nil, 0, err
	}
	return append(dst, b...), depth, nil
}

func appendDouble(dst []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(dst, `{"$numberDouble":"NaN"}`...)
	case math.IsInf(f, 1):
		return append(dst, `{"$numberDouble":"Infinity"}`...)
	case math.IsInf(f, -1):
		return append(dst, `{"$numberDouble":"-Infinity"}`...)
	}
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(s, ".e") {
		s += ".0"
	}
	return append(dst, s...)
}

// appendDate writes a date as Extended JSON does: ISO 8601 for the years 1970
// to 9999, and the milliseconds since the epoch outside them.
func appendDate(dst []byte, ms int64) ([]byte, int, error) {
	t := time.UnixMilli(ms).UTC()
	if ms < 0 || t.Year() > 9999 {
		return append(dst, fmt.Sprintf(`{"$date":{"$numberLong":"%d"}}`, ms)...), 2, nil
	}
	return append(dst, `{"$date":"`+t.Format("2006-01-02T15:04:05.000Z07:00")+`"}`...), 1, nil
}
