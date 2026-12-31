package mongocolumns

import (
	"bytes"
	"math/big"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/mongocapture"
)

func (t Type) ddl(b *bytes.Buffer) {
	switch t.Kind {
	case Bool:
		b.WriteString("BOOLEAN")
	case Int:
		b.WriteString("BIGINT")
	case Double:
		b.WriteString("DOUBLE")
	case Decimal:
		b.WriteString("DECIMAL(38," + strconv.Itoa(t.Scale) + ")")
	case Date:
		b.WriteString("TIMESTAMP")
	case Binary:
		b.WriteString("BLOB")
	case List:
		t.Elem.ddl(b)
		b.WriteString("[]")
	case Struct:
		b.WriteString("STRUCT(")
		for i, f := range t.Fields {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(`"` + strings.ReplaceAll(f.Name, `"`, `""`) + `" `)
			f.Type.ddl(b)
		}
		b.WriteString(")")
	default:
		b.WriteString("VARCHAR")
	}
}

// Row is a document split between the columns.
type Row struct {
	// Values has one entry for each column, in order; nil is NULL. By Kind: bool,
	// int64, float64, *big.Int (the decimal without its point), string, int64
	// (milliseconds since 1970, for a Date), []byte, and []any for a Struct (its
	// fields in order) and a List.
	Values []any
	// Rest is what has no column, as Extended JSON; nil when there is none.
	Rest []byte
	// Misfits names the columns ("a.b") that are NULL, or miss an element, here
	// because the document has a value of another type.
	Misfits []string
}

// Split puts a document in the columns.
func Split(doc bson.Raw, cols []Field) (Row, error) {
	s := splitter{}
	vals, rest, err := s.object(doc, cols, "")
	return Row{Values: vals, Rest: rest, Misfits: s.misfits}, err
}

type splitter struct{ misfits []string }

func (s *splitter) misfit(path string) {
	for _, m := range s.misfits {
		if m == path {
			return
		}
	}
	s.misfits = append(s.misfits, path)
}

func (s *splitter) object(doc bson.Raw, cols []Field, path string) (vals []any, rest []byte, err error) {
	elems, err := doc.Elements()
	if err != nil {
		return nil, nil, err
	}
	vals = make([]any, len(cols))
	filled := make([]bool, len(cols))
	at := 0
	for _, e := range elems {
		key, v := e.Key(), e.Value()
		i := find(cols, key, at)
		var left []byte
		if i < 0 || filled[i] { // a name twice in one document: the first has the column
			if left, _, err = mongocapture.AppendValue(nil, v); err != nil {
				return nil, nil, err
			}
		} else {
			at, filled[i] = i+1, true
			p := key
			if path != "" {
				p = path + "." + key
			}
			if vals[i], left, err = s.value(v, &cols[i].Type, p); err != nil {
				return nil, nil, err
			}
		}
		if left == nil {
			continue
		}
		if rest == nil {
			rest = append(rest, '{')
		} else {
			rest = append(rest, ',')
		}
		if rest, err = mongocapture.AppendString(rest, key); err != nil {
			return nil, nil, err
		}
		rest = append(append(rest, ':'), left...)
	}
	if rest != nil {
		rest = append(rest, '}')
	}
	return vals, rest, nil
}

// find looks from at on first: documents of a collection mostly have their
// fields in one order.
func find(cols []Field, key string, at int) int {
	for i := range cols {
		if j := (at + i) % len(cols); cols[j].Name == key {
			return j
		}
	}
	return -1
}

// value puts v in a column of type t. rest is what did not go in, nil when all
// did.
func (s *splitter) value(v bson.RawValue, t *Type, path string) (val any, rest []byte, err error) {
	k := kindOf(v)
	if k == None {
		return nil, nil, nil
	}
	whole := func() ([]byte, error) {
		b, _, err := mongocapture.AppendValue(nil, v)
		return b, err
	}
	switch {
	case t.Kind == JSON:
		b, err := whole()
		return string(b), nil, err
	case t.Kind == Double && k == Int:
		if i := v.AsInt64(); exactInDouble(i) {
			return float64(i), nil, nil
		}
	case t.Kind == Decimal && (k == Decimal || k == Int):
		if n, ok := unscaled(v, k, t.Scale); ok {
			return n, nil, nil
		}
	case k == t.Kind:
		switch k {
		case Bool:
			return v.Boolean(), nil, nil
		case Int:
			return v.AsInt64(), nil, nil
		case Double:
			return v.Double(), nil, nil
		case String:
			if v.Type == bson.TypeString {
				return v.StringValue(), nil, nil
			}
			return v.Symbol(), nil, nil
		case ObjectID:
			return v.ObjectID().Hex(), nil, nil
		case Date:
			if ms := v.DateTime(); ms > -maxDateMS && ms < maxDateMS {
				return ms, nil, nil
			}
		case Binary:
			if sub, b := v.Binary(); sub == bson.TypeBinaryGeneric {
				return b, nil, nil
			} else { // the bytes, for a report, and the subtype beside them
				rest, err := whole()
				return b, rest, err
			}
		case Struct:
			return s.object(v.Document(), t.Fields, path)
		case List:
			vals, err := v.Array().Values()
			if err != nil {
				return nil, nil, err
			}
			out, fits := make([]any, len(vals)), true
			for i, e := range vals {
				var left []byte
				if out[i], left, err = s.value(e, t.Elem, path+"[]"); err != nil {
					return nil, nil, err
				}
				fits = fits && left == nil
			}
			if fits {
				return out, nil, nil
			}
			rest, err := whole()
			return out, rest, err
		}
	}
	s.misfit(path)
	rest, err = whole()
	return nil, rest, err
}

// maxDateMS keeps a date inside the microseconds a TIMESTAMP counts.
const maxDateMS = 9_000_000_000_000_000

var maxDecimal = new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil)

// unscaled is a number as the digits of a DECIMAL(38, scale), when it is exact.
func unscaled(v bson.RawValue, k Kind, scale int) (*big.Int, bool) {
	n, exp := new(big.Int), 0
	if k == Int {
		n.SetInt64(v.AsInt64())
	} else {
		var err error
		if n, exp, err = v.Decimal128().BigInt(); err != nil {
			return nil, false // NaN, infinity
		}
	}
	ten := big.NewInt(10)
	switch shift := exp + scale; {
	case n.Sign() == 0:
	case shift > 38:
		return nil, false
	case shift >= 0:
		n.Mul(n, new(big.Int).Exp(ten, big.NewInt(int64(shift)), nil))
	default:
		m := new(big.Int)
		for ; shift < 0; shift++ {
			if n.QuoRem(n, ten, m); m.Sign() != 0 {
				return nil, false
			}
		}
	}
	return n, new(big.Int).Abs(n).Cmp(maxDecimal) < 0
}
