// Package mongocolumns decides which typed columns the copy of a MongoDB
// collection has, and splits each document between them and one column for the
// rest (#3941).
//
// EXPERIMENTAL (#3940).
//
// A report is fast on typed columns only, and a collection declares none, so
// they come from the documents. The rules:
//
//  1. The columns are chosen from a sample (Observer, Choose) and stay the same
//     until the copy is written again. A document never changes them.
//  2. What has no column goes to one more column, RestColumn, as Extended JSON:
//     a field the sample did not have, one too rare to get a column, and a value
//     of another type than its column's. So a new field needs no new read of the
//     collection, and no value is changed or dropped.
//  3. A field gets the type most of its values have. Whole numbers and doubles
//     share a DOUBLE column, except a whole number a double cannot hold, which
//     goes to the rest.
//  4. A value left out of its column for its type is counted (Row.Misfits), so
//     that a report on that column can say it does not cover every document.
//  5. An object whose field names are data ({"<user id>": ...}) is one JSON
//     column, not one column for each name.
//  6. An array is a list of its elements' type. When an element does not fit
//     whole, the list keeps what fits and the rest gets the array complete.
//
// What the columns do not keep, because SQL has no room for it: a field that is
// null and one that is absent are both NULL; numbers keep their value and not
// which BSON number type they had; dates are to the millisecond, as in BSON. The
// index keeps all of it for the changes it holds.
package mongocolumns

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// RestColumn is the column for what has no other. A field of that name in a
// document goes inside it.
const RestColumn = "_rest"

// KeyColumn is the copy's column for the document's key as the index spells it
// (mongocapture.PKValue), to join the two. A field of that name goes to the rest.
const KeyColumn = "_pk"

// SeqColumn and DeletedColumn are only in the files of changes: the change's
// place in the index, and whether it deleted the document.
const (
	SeqColumn     = "_pk_seq"
	DeletedColumn = "_pk_deleted"
)

// Kind is a column's type. The numbers are in the copies' files: add new ones at
// the end.
type Kind uint8

const (
	None     Kind = iota // only nulls seen: no column
	Bool                 // BOOLEAN
	Int                  // BIGINT
	Double               // DOUBLE
	Decimal              // DECIMAL(38, Scale)
	String               // VARCHAR
	ObjectID             // VARCHAR, 24 hex digits
	Date                 // TIMESTAMP
	Binary               // BLOB
	JSON                 // VARCHAR, Extended JSON
	Struct
	List
	numKinds
)

// Type is what a column holds.
type Type struct {
	Kind   Kind    `json:"kind"`
	Scale  int     `json:"scale,omitempty"`  // Decimal
	Fields []Field `json:"fields,omitempty"` // Struct
	Elem   *Type   `json:"elem,omitempty"`   // List
}

// Field is a named column, or a field of a Struct.
type Field struct {
	Name string `json:"name"`
	Type Type   `json:"type"`
}

// Limits bound the columns chosen.
type Limits struct {
	// MaxColumns is how many columns the file may have, counting each field of a
	// nested object. The rarest are left out first.
	MaxColumns int
	// MinShare is the share of the sampled documents a field has to be in. It
	// also has to be in MinDocs of them, or in a tenth of a sample too small for
	// that: a share alone gives a column to a field one document has.
	MinShare float64
	MinDocs  int
	// MaxKeys is how many names an object may have over the sample before they
	// are taken for data, when on average each is in fewer than KeyShare of the
	// objects.
	MaxKeys  int
	KeyShare float64
	// MaxDepth is how many levels of objects and lists get columns; a deeper
	// value is one JSON column.
	MaxDepth int
}

// DefaultLimits were tried on two public collections (TestDataset), with the
// columns chosen from the first 5,000 documents:
//
//   - 60,000 GitHub events: 860 columns; the rest has 0.8% of the bytes
//   - 6,000 npm packages, whose fields mix types (author is an object in some and
//     text in others): 257 columns; the rest has 2.7% of the bytes
//
// No document lost a value in either. On the GitHub events, two reports took 17
// and 90 ms on these columns, and 664 and 624 ms on the documents as JSON text.
var DefaultLimits = Limits{MaxColumns: 1000, MinShare: 0.001, MinDocs: 10, MaxKeys: 100, KeyShare: 0.05, MaxDepth: 8}

// Observer collects what a sample of documents holds.
type Observer struct {
	docs int64
	root node
	// nodes is how many names were kept. Past maxNodes no new one is: a
	// collection with names as data would otherwise fill the memory before
	// Choose can tell.
	nodes int
}

const maxNodes = 200_000

type node struct {
	kinds  [numKinds]int64
	scale  int   // the largest of a decimal
	docs   int64 // documents with a value here
	last   int64 // the document last counted
	fields map[string]*node
	lost   bool // names were not kept
	elem   *node
}

// Add takes one document of the sample.
func (o *Observer) Add(doc bson.Raw) error {
	o.docs++
	return o.object(&o.root, doc)
}

func (o *Observer) object(n *node, doc bson.Raw) error {
	elems, err := doc.Elements()
	if err != nil {
		return err
	}
	n.kinds[Struct]++
	for _, e := range elems {
		c := n.fields[e.Key()]
		if c == nil {
			if o.nodes >= maxNodes {
				n.lost = true
				continue
			}
			if n.fields == nil {
				n.fields = map[string]*node{}
			}
			c = &node{}
			n.fields[e.Key()] = c
			o.nodes++
		}
		if err := o.value(c, e.Value()); err != nil {
			return err
		}
	}
	return nil
}

func (o *Observer) value(n *node, v bson.RawValue) error {
	k := kindOf(v)
	if k == None {
		return nil
	}
	if n.last != o.docs {
		n.last = o.docs
		n.docs++
	}
	switch k {
	case Struct:
		return o.object(n, v.Document())
	case List:
		n.kinds[List]++
		vals, err := v.Array().Values()
		if err != nil {
			return err
		}
		if n.elem == nil {
			n.elem = &node{}
		}
		for _, e := range vals {
			if err := o.value(n.elem, e); err != nil {
				return err
			}
		}
		return nil
	case Decimal:
		_, exp, err := v.Decimal128().BigInt()
		if err == nil {
			n.scale = max(n.scale, -exp)
		}
	}
	n.kinds[k]++
	return nil
}

// kindOf is the column a value alone would get, None for null and undefined.
func kindOf(v bson.RawValue) Kind {
	switch v.Type {
	case bson.TypeNull, bson.TypeUndefined:
		return None
	case bson.TypeBoolean:
		return Bool
	case bson.TypeInt32, bson.TypeInt64:
		return Int
	case bson.TypeDouble:
		return Double
	case bson.TypeDecimal128:
		return Decimal
	case bson.TypeString, bson.TypeSymbol:
		return String
	case bson.TypeObjectID:
		return ObjectID
	case bson.TypeDateTime:
		return Date
	case bson.TypeBinary:
		return Binary
	case bson.TypeEmbeddedDocument:
		return Struct
	case bson.TypeArray:
		return List
	}
	return JSON // regular expressions, code, timestamps...
}

// maxDecimalScale leaves a DECIMAL(38) twenty digits before the point.
const maxDecimalScale = 18

// Choose picks the columns.
func (o *Observer) Choose(l Limits) []Field {
	c := chooser{l: l, weight: map[string]int64{}}
	docs := float64(o.docs)
	c.floor = max(l.MinShare*docs, min(float64(l.MinDocs), docs/10))
	t := c.object(&o.root, "", 0)
	if len(c.leaves) > l.MaxColumns {
		slices.SortStableFunc(c.leaves, func(a, b string) int {
			return cmp.Or(cmp.Compare(c.weight[b], c.weight[a]), strings.Compare(a, b))
		})
		c.keep = map[string]bool{}
		for _, p := range c.leaves[:l.MaxColumns] {
			c.keep[p] = true
		}
		t = c.object(&o.root, "", 0)
	}
	return t.Fields
}

type chooser struct {
	l      Limits
	floor  float64  // the fewest documents a field with a column is in
	leaves []string // the path of each column that is not a struct or a list
	weight map[string]int64
	keep   map[string]bool // the leaves that fit, nil on the first pass
}

func (c *chooser) object(n *node, path string, depth int) Type {
	names := make([]string, 0, len(n.fields))
	var seen int64
	for name, f := range n.fields {
		names = append(names, name)
		seen += f.docs
	}
	objects := n.kinds[Struct]
	if path != "" && len(names) > c.l.MaxKeys && (n.lost || float64(seen) < c.l.KeyShare*float64(objects)*float64(len(names))) {
		return c.leaf(n, path, Type{Kind: JSON})
	}
	// The most common first: of two names that differ only in case, which SQL
	// takes as one, that one gets the column.
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(n.fields[b].docs, n.fields[a].docs), strings.Compare(a, b))
	})
	t := Type{Kind: Struct}
	taken := map[string]bool{RestColumn: path == "", KeyColumn: path == "",
		SeqColumn: path == "", DeletedColumn: path == ""}
	for _, name := range names {
		f := n.fields[name]
		low := strings.ToLower(name)
		if name == "" || strings.ContainsRune(name, 0) || taken[low] || float64(f.docs) < c.floor {
			continue
		}
		if ft := c.typ(f, path+"\x00"+name, depth+1); ft.Kind != None {
			taken[low] = true
			t.Fields = append(t.Fields, Field{name, ft})
		}
	}
	if len(t.Fields) == 0 && path != "" {
		// Nothing in it got a column: {} always, or only rare names.
		return c.leaf(n, path, Type{Kind: JSON})
	}
	return t
}

func (c *chooser) leaf(n *node, path string, t Type) Type {
	if c.keep == nil {
		c.leaves = append(c.leaves, path)
		c.weight[path] = n.docs
	} else if !c.keep[path] {
		return Type{}
	}
	return t
}

func (c *chooser) typ(n *node, path string, depth int) Type {
	counts := n.kinds
	if counts[Int] > 0 && counts[Double] > 0 {
		counts[Double] += counts[Int]
		counts[Int] = 0
	}
	best := None
	for k := Bool; k < numKinds; k++ {
		if counts[k] > counts[best] {
			best = k
		}
	}
	switch best {
	case None:
		return Type{}
	case Struct, List:
		if depth >= c.l.MaxDepth {
			return c.leaf(n, path, Type{Kind: JSON})
		}
		if best == Struct {
			return c.object(n, path, depth)
		}
		e := c.typ(n.elem, path+"\x00[]", depth+1)
		if e.Kind == None {
			if n.elem.docs > 0 {
				return Type{} // its element's column did not fit
			}
			return c.leaf(n, path, Type{Kind: JSON}) // only empty lists, or nulls
		}
		return Type{Kind: List, Elem: &e}
	case Decimal:
		return c.leaf(n, path, Type{Kind: Decimal, Scale: min(n.scale, maxDecimalScale)})
	}
	return c.leaf(n, path, Type{Kind: best})
}

// exactInDouble reports whether a whole number is the same as a double.
func exactInDouble(i int64) bool {
	f := float64(i)
	return f < math.MaxInt64 && int64(f) == i
}

// DDL writes the type as DuckDB does.
func (t Type) DDL() string {
	var b bytes.Buffer
	t.ddl(&b)
	return b.String()
}
