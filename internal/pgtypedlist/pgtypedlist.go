// Package pgtypedlist reads and writes the footer value that lists the
// columns a PostgreSQL snapshot file stores as their type and not as text
// (MetaKey). It is the one reader of that value: internal/baseline and
// internal/query both read it here, so no reader takes a list another
// refuses. It imports nothing of this module, so every package can use it.
//
// What a stored column holds and how it is read back is internal/baseline's
// (PGTypedAs, PGTextSQL); this package knows only which lists are well
// formed: the versions, the type names each version holds, and the key.
package pgtypedlist

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// MetaKey is the footer key. Its value is JSON:
// {"v":1,"columns":{"<name>":"<DuckDB type>",...}}, and from version 3 it may
// also hold "key":["<name>",...]: the primary key columns among them.
const MetaKey = "bintrail.pg_typed_columns"

// Version is the newest version this build writes and reads. Version 1
// holds the whole numbers, oid, date, uuid and numeric; version 2 adds
// boolean, timestamp, timestamptz and time, whose text a build of version 1
// would read wrong; version 3 adds primary key columns stored typed, listed
// under "key", which a build of version 2 would refuse as a key column in
// the list. A list is written as the lowest version that holds it, so a
// file needs no newer build than it must, and a newer version is refused.
const Version = 3

// KeyVersion is the first version that may name a primary key column.
const KeyVersion = 3

// maxDecimalPrecision is the widest DECIMAL the engine holds
// (baseline.MaxDuckDBDecimalPrecision; a test holds the two equal).
const maxDecimalPrecision = 38

// List is a value read: the columns a file stores as their type, by name,
// and which of them are primary key columns (Key, sorted; none before
// version 3).
type List struct {
	Columns map[string]string
	Key     []string
}

type encoded struct {
	V       int               `json:"v"`
	Columns map[string]string `json:"columns"`
	Key     []string          `json:"key,omitempty"`
}

// TypeVersion is the first version that holds type as, the name of a type
// a column is stored as, or an error for a name no version holds.
func TypeVersion(as string) (int, error) {
	switch as {
	case "SMALLINT", "INTEGER", "BIGINT", "UINTEGER", "DATE", "UUID":
		return 1, nil
	case "BOOLEAN", "TIMESTAMP", "TIMESTAMPTZ", "TIME":
		return 2, nil
	}
	if p, s, ok := decimalOf(as); ok && s < p {
		return 1, nil
	}
	return 0, fmt.Errorf("%q is not a type a column is stored as", as)
}

// KeyType says whether as is a type a primary key column may be stored as:
// only the integers, whose text has one spelling for each value.
func KeyType(as string) bool {
	switch as {
	case "SMALLINT", "INTEGER", "BIGINT":
		return true
	}
	return false
}

// decimalOf reads DECIMAL(p,s), written exactly so, with p the engine holds.
func decimalOf(as string) (precision, scale int, ok bool) {
	inner, found := strings.CutPrefix(as, "DECIMAL(")
	if !found {
		return 0, 0, false
	}
	inner, found = strings.CutSuffix(inner, ")")
	if !found {
		return 0, 0, false
	}
	ps, ss, found := strings.Cut(inner, ",")
	if !found {
		return 0, 0, false
	}
	p, err1 := strconv.Atoi(ps)
	s, err2 := strconv.Atoi(ss)
	if err1 != nil || err2 != nil || p < 1 || p > maxDecimalPrecision || s < 0 || s > p || fmt.Sprintf("DECIMAL(%d,%d)", p, s) != as {
		return 0, 0, false
	}
	return p, s, true
}

// Encode is the value for columns, of which key are the primary key
// columns, of the lowest version that holds them: version 3 when key names
// any. Each name of key must be one of columns, stored as a KeyType, so a
// writer cannot write a list the readers refuse.
func Encode(columns map[string]string, key []string) (string, error) {
	v := 1
	for name, as := range columns {
		tv, err := TypeVersion(as)
		if err != nil {
			return "", fmt.Errorf("encode %s: column %q: %w", MetaKey, name, err)
		}
		v = max(v, tv)
	}
	var sorted []string
	if len(key) > 0 {
		v = max(v, KeyVersion)
		sorted = slices.Clone(key)
		sort.Strings(sorted)
		if err := checkKey(columns, sorted); err != nil {
			return "", fmt.Errorf("encode %s: %w", MetaKey, err)
		}
	}
	b, err := json.Marshal(encoded{V: v, Columns: columns, Key: sorted})
	if err != nil {
		return "", fmt.Errorf("encode %s: %w", MetaKey, err)
	}
	return string(b), nil
}

// Parse reads a value. An empty value is no column. A value of another
// version, one that names a type this build does not store or one its
// version does not hold, or a key that is not a list of the stored integer
// columns, is an error: the file would be read through the wrong rules. The
// version is read first, so a newer one is refused for being newer whatever
// shape the rest has.
//
// The "key" field belongs to version 3 and later: a list of version 1 or 2
// that carries it at all, even as null or [], is refused, because no build
// writes one and a build of those versions would ignore it. In a list of
// version 3, an absent key, null and [] all mean no key column: the list
// then reads as a list of version 2 does.
func Parse(s string) (List, error) {
	if strings.TrimSpace(s) == "" {
		return List{}, nil
	}
	var version struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal([]byte(s), &version); err != nil {
		return List{}, fmt.Errorf("parse %s: %w", MetaKey, err)
	}
	if version.V < 1 || version.V > Version {
		return List{}, fmt.Errorf("parse %s: version %d, and this build reads versions 1 to %d; a newer DBTrail wrote this file", MetaKey, version.V, Version)
	}
	var v struct {
		V       int               `json:"v"`
		Columns map[string]string `json:"columns"`
		Key     json.RawMessage   `json:"key"`
	}
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return List{}, fmt.Errorf("parse %s: %w", MetaKey, err)
	}
	for name, as := range v.Columns {
		if name == "" {
			return List{}, fmt.Errorf("parse %s: a column with no name", MetaKey)
		}
		tv, err := TypeVersion(as)
		if err != nil {
			return List{}, fmt.Errorf("parse %s: column %q: %w", MetaKey, name, err)
		}
		if tv > v.V {
			// No build writes it: a build of that version would read the
			// column through rules it does not have.
			return List{}, fmt.Errorf("parse %s: column %q is stored as %s, which version %d does not hold", MetaKey, name, as, v.V)
		}
	}
	if v.Key != nil && v.V < KeyVersion {
		return List{}, fmt.Errorf("parse %s: version %d has a \"key\" field, which only version %d and later hold", MetaKey, v.V, KeyVersion)
	}
	var key []string
	if v.Key != nil {
		if err := json.Unmarshal(v.Key, &key); err != nil {
			return List{}, fmt.Errorf("parse %s: \"key\": %w", MetaKey, err)
		}
	}
	if len(key) == 0 {
		return List{Columns: v.Columns}, nil
	}
	sort.Strings(key)
	if err := checkKey(v.Columns, key); err != nil {
		return List{}, fmt.Errorf("parse %s: %w", MetaKey, err)
	}
	return List{Columns: v.Columns, Key: key}, nil
}

// checkKey refuses key, sorted, when a name has no name, is named twice, is
// not one of columns, or is stored as a type no key column is stored as.
func checkKey(columns map[string]string, key []string) error {
	for i, name := range key {
		if name == "" {
			return fmt.Errorf("a key column with no name")
		}
		if i > 0 && key[i-1] == name {
			return fmt.Errorf("key column %q is named twice", name)
		}
		as, ok := columns[name]
		if !ok {
			return fmt.Errorf("key column %q is not one of the columns stored as their type", name)
		}
		if !KeyType(as) {
			return fmt.Errorf("key column %q is stored as %s, and a key column is stored typed only as a whole number", name, as)
		}
	}
	return nil
}
