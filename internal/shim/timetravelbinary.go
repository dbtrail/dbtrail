package shim

import (
	"encoding/json"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// binaryPrint is how a cell of a binary column of a `_snapshot` or
// `_flashback` answer is sent (#3740): as the bytes MySQL sends. A row read
// from a baseline already holds them. A captured change does not for two
// types, and one answer can mix the two sources:
//
//   - BINARY(n): the binary log carries the value without its trailing zero
//     bytes, so it is filled back to n;
//   - BIT(m): the index holds the number, so it is written as its bytes.
type binaryPrint struct {
	// width is n of a BINARY(n), 0 for any other type and when the schema
	// snapshot did not record it.
	width int
	// bit is the declaration of a BIT column, empty for any other type.
	bit string
}

// binaryPrintOf reads c's declaration, and false when c is not a binary
// column. A BIT whose width was not recorded counts as none: its number
// cannot be written as bytes, and its digits must not be sent as if they
// were.
func binaryPrintOf(c metadata.ColumnMeta) (binaryPrint, bool) {
	dataType := strings.ToLower(strings.TrimSpace(c.DataType))
	if dataType == "bit" {
		if _, ok := baseline.BitBytes(json.Number("0"), c.ColumnType); !ok {
			return binaryPrint{}, false
		}
		return binaryPrint{bit: c.ColumnType}, true
	}
	if binary, _ := base64StoredKind(dataType); !binary {
		return binaryPrint{}, false
	}
	// 0 for every type but a BINARY(n).
	return binaryPrint{width: reconstruct.FixedBinaryWidth(c.ColumnType)}, true
}

// cell is v as MySQL sends it, and true; false leaves v to the caller: it
// is the column's bytes already, or no value this knows.
func (p binaryPrint) cell(v any) ([]byte, bool) {
	if p.bit != "" {
		if _, number := v.(json.Number); !number {
			return nil, false
		}
		return baseline.BitBytes(v, p.bit)
	}
	b, ok := v.([]byte)
	if !ok || len(b) >= p.width {
		return nil, false
	}
	out := make([]byte, p.width)
	copy(out, b)
	return out, true
}

// declareBinary declares the binary columns of a time-travel answer as the
// copy's answer declares them (applyDuckType, #3733): a LONGBLOB in the
// binary character set. Declared as text, a connector decodes the bytes: it
// fails, replaces them or returns an empty value (#3740).
func (f *timeTravelFloats) declareBinary(fields []*mysql.Field) {
	if f == nil {
		return
	}
	for _, field := range fields {
		if _, ok := f.bins[strings.ToLower(string(field.Name))]; ok {
			applyDuckType(field, "BLOB")
		}
	}
}

// declareTimeTravel is declareBinary for an answer held in memory, passing
// res and err through.
func (h *Handler) declareTimeTravel(q TimeTravelQuery, res *mysql.Result, err error) (*mysql.Result, error) {
	if err == nil && res != nil && res.Resultset != nil {
		h.timeTravelFloats(q).declareBinary(res.Fields)
	}
	return res, err
}
