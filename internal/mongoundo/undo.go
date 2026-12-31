// Package mongoundo writes the mongosh script that undoes captured MongoDB changes
// (EXPERIMENTAL, #3945). DBTrail never runs it.
package mongoundo

import (
	"bufio"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/fieldorder"
	"github.com/dbtrail/dbtrail/internal/query"
)

//go:embed undo.js
var runner string

// Write writes the script that undoes rows, which come newest first. notes are
// lines for its header.
func Write(w io.Writer, rows []query.ResultRow, notes ...string) error {
	b := bufio.NewWriter(w)
	fmt.Fprintf(b, `// Undoes %d MongoDB changes that DBTrail captured, newest first. EXPERIMENTAL.
//
// Read it, and then run it with an account that can write:
//
//   mongosh "mongodb://..." this-file.js
//
// Before each change it checks that the document is as that change left it, and it
// stops at the first one that is not. It works in transactions of %d changes, so
// up to that many are undone all together or not at all.
`, len(rows), txnSteps)
	for _, n := range notes {
		fmt.Fprintf(b, "// %s\n", oneLine.Replace(n))
	}
	fmt.Fprint(b, "\nconst steps = [\n")
	for i := range rows {
		line, err := step(&rows[i])
		if err != nil {
			return fmt.Errorf("the %s of %s in %s.%s at %s cannot be undone: %w", typeName(rows[i].EventType), rows[i].PKValues,
				rows[i].SchemaName, rows[i].TableName, rows[i].EventTimestamp.UTC().Format("2006-01-02 15:04:05"), err)
		}
		_, _ = b.WriteString(line)
	}
	fmt.Fprintf(b, "];\n\nconst perTransaction = %d;\n%s", txnSteps, runner)
	return b.Flush()
}

// txnSteps: MongoDB advises 1,000 documents at most in a transaction, and stops one
// after a minute.
const txnSteps = 1000

var oneLine = strings.NewReplacer("\n", " ", "\r", " ", "\u2028", " ", "\u2029", " ")

func step(r *query.ResultRow) (string, error) {
	var b strings.Builder
	key := r.PKValues
	if len(key) > 80 {
		key = strings.ToValidUTF8(key[:80], "") + "..."
	}
	fmt.Fprintf(&b, "  // %s %s %s\n", r.EventTimestamp.UTC().Format("2006-01-02 15:04:05"), typeName(r.EventType),
		oneLine.Replace(r.SchemaName+"."+r.TableName+" "+key))
	in := "in: [" + quote(r.SchemaName) + ", " + quote(r.TableName) + "]"
	switch r.EventType {
	case event.EventInsert:
		id, err := idOf(r)
		if err != nil {
			return "", err
		}
		now, err := object(r.RowAfter, "")
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "  { undo: \"insert\", %s, key: %s, now: %s },\n", in, id, now)
	case event.EventDelete:
		if _, ok := r.RowBefore["_id"]; !ok {
			return "", errors.New("the index does not have the document")
		}
		put, err := object(r.RowBefore, r.BeforeOrder)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "  { undo: \"delete\", %s, put: %s },\n", in, put)
	case event.EventUpdate:
		if len(r.ChangedColumns) == 0 {
			b.WriteString("  // it changed nothing\n")
			return b.String(), nil
		}
		id, err := idOf(r)
		if err != nil {
			return "", err
		}
		now, put, nowWithout, remove := map[string]any{}, map[string]any{}, []string{}, []string{}
		for _, f := range r.ChangedColumns {
			if v, ok := r.RowAfter[f]; ok {
				now[f] = v
			} else {
				nowWithout = append(nowWithout, f)
			}
			if v, ok := r.RowBefore[f]; ok {
				put[f] = v
			} else {
				remove = append(remove, f)
			}
		}
		nowText, err := object(now, "")
		if err != nil {
			return "", err
		}
		putText, err := object(put, r.BeforeOrder)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "  { undo: \"update\", %s, key: %s, now: %s, nowWithout: %s, put: %s, remove: %s },\n",
			in, id, nowText, names(nowWithout), putText, names(remove))
	default:
		return "", errors.New("it is not a change of a document")
	}
	return b.String(), nil
}

func typeName(t event.EventType) string {
	switch t {
	case event.EventInsert:
		return "INSERT"
	case event.EventUpdate:
		return "UPDATE"
	case event.EventDelete:
		return "DELETE"
	}
	return strconv.Itoa(int(t))
}

// idOf is the filter that finds the document. MongoDB compares an object used as
// _id with the order of its fields, which the document after a change does not have
// and the key does.
func idOf(r *query.ResultRow) (string, error) {
	id, ok := r.RowAfter["_id"]
	if !ok {
		return "", errors.New("the index does not have the document's _id")
	}
	if m, ok := id.(map[string]any); !ok || len(m) < 2 {
		return object(map[string]any{"_id": id}, "")
	}
	raw := []byte(event.SplitPKValues(r.PKValues)[0])
	m := query.UnmarshalRowImage(raw)
	if _, hashed := m[mongoHashedKey]; m == nil || hashed {
		return "", errors.New("its _id is an object too long for the index to keep the order of its fields")
	}
	return object(map[string]any{"_id": m}, fieldorder.Of([]string{"_id"}, map[string]json.RawMessage{"_id": raw}))
}

// mongoHashedKey is the key of a document whose _id is too long (mongocapture.PKValue).
const mongoHashedKey = "$dbtrailSha256"

// object is a document as Extended JSON that JavaScript reads as it is written.
func object(v map[string]any, order string) (string, error) {
	b, err := fieldorder.Append(nil, v, order, js)
	return string(b), err
}

var js = fieldorder.Render{Scalar: scalar, Object: func(dst []byte, fields []string, values map[string][]byte) ([]byte, error) {
	if keepsOrder(fields) {
		return fieldorder.Render{Scalar: scalar}.JSONObject(dst, fields, values)
	}
	dst = append(dst, "O("...)
	for i, f := range fields {
		if i > 0 {
			dst = append(dst, ", "...)
		}
		dst = append(append(append(append(append(dst, '['), quote(f)...), ", "...), values[f]...), ']')
	}
	return append(dst, ')'), nil
}}

// keepsOrder says whether a JavaScript object has the fields in this order: it puts
// the names that are whole numbers first, by value, and __proto__ is no field.
func keepsOrder(fields []string) bool {
	last, text := int64(-1), false
	for _, f := range fields {
		if f == "__proto__" {
			return false
		}
		n, err := strconv.ParseInt(f, 10, 64)
		if err != nil || n < 0 || n > 1<<32-2 || strconv.FormatInt(n, 10) != f {
			text = true
			continue
		}
		if text || n < last {
			return false
		}
		last = n
	}
	return true
}

func scalar(dst []byte, v any) ([]byte, error) {
	switch v := v.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		return strconv.AppendBool(dst, v), nil
	case string:
		return append(dst, quote(v)...), nil
	case json.Number:
		// As mongocapture.AppendValue wrote it: a double has a point or an exponent,
		// and JavaScript would take 5.0 for a whole number.
		if strings.ContainsAny(v.String(), ".eE") {
			return append(append(append(dst, `{"$numberDouble": "`...), v...), `"}`...), nil
		}
		return append(dst, v...), nil
	}
	return nil, fmt.Errorf("a value of type %T", v)
}

func names(f []string) string {
	b := []byte{'['}
	for i, s := range f {
		if i > 0 {
			b = append(b, ", "...)
		}
		b = append(b, quote(s)...)
	}
	return string(append(b, ']'))
}

// quote is s as a JavaScript string.
func quote(s string) string {
	var b strings.Builder
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	_ = e.Encode(s) // a string always encodes
	return strings.TrimSuffix(b.String(), "\n")
}
