// Package fieldorder keeps the order of a MongoDB document's fields beside its
// JSON, for the documents that undoing a change puts back (#3945).
//
// MongoDB keeps the order of the fields and compares nested documents with it;
// MySQL's JSON type and a Go map do not keep it. The order is a short text: for
// each object with two or more fields, taken from the outside in and an object's
// fields by name, the place in that sorted list of each field in turn, as in
// "2.0.1". A trailing run already in order is left out, "=" is the text before
// repeated, and the objects are separated by commas.
package fieldorder

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
)

// Key is the field of row_before that holds the order. It is no field of the
// document: capture does not store a document that has one with this name.
const Key = "$dbtrail.order"

var errDuplicate = errors.New("an object has a field twice")

// Of is the order of an object with the given fields, in that order, whose values
// are JSON. It is empty when a reader that sorts the fields needs no help, or when
// an object has a field twice, which leaves no order to keep.
func Of(fields []string, values map[string]json.RawMessage) string {
	n := &node{fields: fields, kids: make(map[string]*node, len(fields))}
	for _, f := range fields {
		if _, ok := n.kids[f]; ok {
			return ""
		}
		dec := json.NewDecoder(bytes.NewReader(values[f]))
		dec.UseNumber()
		k, err := read(dec)
		if err != nil {
			return ""
		}
		n.kids[f] = k
	}
	var e encoder
	e.walk(n)
	if !e.needed {
		return ""
	}
	return strings.TrimRight(strings.Join(e.out, ","), ",")
}

// node is an object, or an array when fields is nil; a scalar is a nil node.
type node struct {
	fields []string
	kids   map[string]*node
	items  []*node
}

func read(dec *json.Decoder) (*node, error) {
	t, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t {
	case json.Delim('['):
		n := &node{}
		for dec.More() {
			k, err := read(dec)
			if err != nil {
				return nil, err
			}
			n.items = append(n.items, k)
		}
		_, err = dec.Token()
		return n, err
	case json.Delim('{'):
		n := &node{fields: []string{}, kids: map[string]*node{}}
		for dec.More() {
			t, err := dec.Token()
			if err != nil {
				return nil, err
			}
			name, _ := t.(string)
			if _, ok := n.kids[name]; ok {
				return nil, errDuplicate
			}
			k, err := read(dec)
			if err != nil {
				return nil, err
			}
			n.fields, n.kids[name] = append(n.fields, name), k
		}
		_, err = dec.Token()
		return n, err
	}
	return nil, nil
}

type encoder struct {
	out    []string
	last   string
	needed bool
}

func (e *encoder) walk(n *node) {
	if n == nil {
		return
	}
	if n.fields == nil {
		for _, k := range n.items {
			e.walk(k)
		}
		return
	}
	sorted := append([]string{}, n.fields...)
	sort.Strings(sorted)
	if len(sorted) > 1 {
		at := make(map[string]int, len(sorted))
		for i, f := range sorted {
			at[f] = i
		}
		end := len(sorted)
		for end > 0 && n.fields[end-1] == sorted[end-1] {
			end--
		}
		parts := make([]string, end)
		for i, f := range n.fields[:end] {
			parts[i] = strconv.Itoa(at[f])
		}
		s := strings.Join(parts, ".")
		e.needed = e.needed || s != ""
		if s != "" && s == e.last {
			e.out = append(e.out, "=")
		} else {
			e.out = append(e.out, s)
		}
		e.last = s
	}
	for _, f := range sorted {
		e.walk(n.kids[f])
	}
}

// Render is how Append writes a value.
type Render struct {
	// Scalar writes a number, a string, a boolean or a null.
	Scalar func(dst []byte, v any) ([]byte, error)
	// Object writes an object: its fields in their order, and each one's value as
	// it was written. nil is JSON.
	Object func(dst []byte, fields []string, values map[string][]byte) ([]byte, error)
}

// Append writes v, a value as query.UnmarshalRowImage reads it, with the fields in
// the order that Of gave. With an empty order they are sorted.
func Append(dst []byte, v any, order string, r Render) ([]byte, error) {
	d := &decoder{Render: r}
	if order != "" {
		d.in = strings.Split(order, ",")
	}
	return d.write(dst, v)
}

type decoder struct {
	Render
	in   []string
	last string
}

func (d *decoder) write(dst []byte, v any) ([]byte, error) {
	var err error
	switch v := v.(type) {
	case []any:
		dst = append(dst, '[')
		for i, x := range v {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			if dst, err = d.write(dst, x); err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case map[string]any:
		sorted := make([]string, 0, len(v))
		for k := range v {
			sorted = append(sorted, k)
		}
		sort.Strings(sorted)
		fields, err := d.next(sorted)
		if err != nil {
			return nil, err
		}
		// The orders inside come by name, before this object can be put together.
		values := make(map[string][]byte, len(v))
		for _, k := range sorted {
			if values[k], err = d.write(nil, v[k]); err != nil {
				return nil, err
			}
		}
		if d.Object != nil {
			return d.Object(dst, fields, values)
		}
		return d.JSONObject(dst, fields, values)
	}
	return d.Scalar(dst, v)
}

// JSONObject writes an object as JSON does.
func (r Render) JSONObject(dst []byte, fields []string, values map[string][]byte) ([]byte, error) {
	var err error
	dst = append(dst, '{')
	for i, k := range fields {
		if i > 0 {
			dst = append(dst, ", "...)
		}
		if dst, err = r.Scalar(dst, k); err != nil {
			return nil, err
		}
		dst = append(append(dst, ": "...), values[k]...)
	}
	return append(dst, '}'), nil
}

func (d *decoder) next(sorted []string) ([]string, error) {
	if len(sorted) < 2 || len(d.in) == 0 {
		return sorted, nil
	}
	s := d.in[0]
	d.in = d.in[1:]
	if s == "=" {
		s = d.last
	}
	d.last = s
	if s == "" {
		return sorted, nil
	}
	parts := strings.Split(s, ".")
	if len(parts) > len(sorted) {
		return nil, errors.New("the stored order has more fields than the document")
	}
	fields, seen := append([]string{}, sorted...), make([]bool, len(sorted))
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 || n >= len(parts) || seen[n] {
			return nil, errors.New("the stored order is not of this document")
		}
		seen[n] = true
		fields[i] = sorted[n]
	}
	return fields, nil
}
