package baseline

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/pgtypedlist"
)

// Version 3 of MetaKeyPGTypedColumns may name integer primary key columns
// stored as their type, each listed in "key". No writer writes it yet: these
// footers are written by hand, and every reader must read them right or
// refuse them, never read them some third way.

// keyRel is a table whose primary key is a text column and an integer one.
var keyRel = PGRelation{OID: 1, PrimaryKey: []string{"k", "id"}, Columns: []PGColumn{
	{Name: "k", TypeOID: pgOIDText, TypeMod: -1},
	{Name: "id", TypeOID: pgOIDInt8, TypeMod: -1},
	{Name: "a", TypeOID: pgOIDInt4, TypeMod: -1},
	{Name: "t", TypeOID: pgOIDText, TypeMod: -1},
}}

func TestParsePGTypedColumnsVersion3(t *testing.T) {
	for _, tc := range []struct {
		in   string
		cols int
		key  []string
	}{
		{`{"v":3,"columns":{"id":"BIGINT","a":"INTEGER"},"key":["id"]}`, 2, []string{"id"}},
		// The key is read sorted, as the writer writes it.
		{`{"v":3,"columns":{"s":"SMALLINT","i":"INTEGER","b":"BIGINT"},"key":["s","i","b"]}`, 3, []string{"b", "i", "s"}},
		// A type of version 2 beside a key.
		{`{"v":3,"columns":{"id":"SMALLINT","bo":"BOOLEAN","tz":"TIMESTAMPTZ"},"key":["id"]}`, 3, []string{"id"}},
		{`{"v":3,"columns":{"Mixed Case":"INTEGER"},"key":["Mixed Case"]}`, 1, []string{"Mixed Case"}},
		// No key column stored typed: read as a list of version 2 is, as a
		// list of version 2 with the types of version 1 only is.
		{`{"v":3,"columns":{"a":"INTEGER"}}`, 1, nil},
		{`{"v":3,"columns":{"a":"INTEGER"},"key":[]}`, 1, nil},
		{`{"v":3,"columns":{"a":"INTEGER"},"key":null}`, 1, nil},
	} {
		got, err := ParsePGTypedColumns(tc.in)
		if err != nil {
			t.Errorf("%s: %v", tc.in, err)
			continue
		}
		if len(got.Columns) != tc.cols || len(got.Key) != len(tc.key) || (len(tc.key) > 0 && !slices.Equal(got.Key, tc.key)) {
			t.Errorf("%s: read %+v", tc.in, got)
		}
	}
}

func TestParsePGTypedColumnsVersion3Refused(t *testing.T) {
	for _, tc := range []struct{ in, why string }{
		// A key column of a type that is not a whole number.
		{`{"v":3,"columns":{"u":"UUID"},"key":["u"]}`, `key column "u"`},
		{`{"v":3,"columns":{"n":"DECIMAL(15,0)"},"key":["n"]}`, `key column "n"`},
		{`{"v":3,"columns":{"o":"UINTEGER"},"key":["o"]}`, `key column "o"`},
		{`{"v":3,"columns":{"d":"DATE"},"key":["d"]}`, `key column "d"`},
		{`{"v":3,"columns":{"b":"BOOLEAN"},"key":["b"]}`, `key column "b"`},
		{`{"v":3,"columns":{"t":"TIMESTAMP"},"key":["t"]}`, `key column "t"`},
		// Text is never stored typed.
		{`{"v":3,"columns":{"t":"VARCHAR"},"key":["t"]}`, `column "t"`},
		// A key column the list does not store.
		{`{"v":3,"columns":{"a":"INTEGER"},"key":["id"]}`, `key column "id"`},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":[" id"]}`, `key column " id"`},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":["ID"]}`, `key column "ID"`},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":["id","id"]}`, `twice`},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":[""]}`, `no name`},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":"id"}`, `parse`},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":[1]}`, `parse`},
		// No build writes a key in a list of version 1 or 2, and a build of
		// those versions would read the key column as the other columns.
		{`{"v":2,"columns":{"id":"BIGINT"},"key":["id"]}`, `version 2`},
		{`{"v":1,"columns":{"id":"BIGINT"},"key":["id"]}`, `version 1`},
		{`{"v":2,"columns":{"a":"INTEGER"},"key":[]}`, `version 2`},
		// One rule for the field in a list of version 1 or 2: present at
		// all, even as null, is refused, as [] is.
		{`{"v":2,"columns":{"a":"INTEGER"},"key":null}`, `version 2 has a "key" field`},
		{`{"v":1,"columns":{"a":"INTEGER"},"key":null}`, `version 1 has a "key" field`},
		{`{"v":1,"key":[]}`, `version 1 has a "key" field`},
		// A newer version: refused for its version, whatever else it holds,
		// so the reader is told to update and not that the JSON is wrong.
		{`{"v":4,"columns":{"a":"INTEGER"}}`, `a newer DBTrail wrote this file`},
		{`{"v":4,"columns":{"a":"INTEGER"},"key":{"a":"some other shape"}}`, `a newer DBTrail wrote this file`},
		{`{"v":4,"columns":["a"]}`, `a newer DBTrail wrote this file`},
		{`{"v":0,"columns":{"a":"INTEGER"}}`, `version 0`},
		{`{"v":"3","columns":{"a":"INTEGER"}}`, `parse`},
		{`{"v":3,"columns":`, `parse`},
		{`{"columns":{"a":"INTEGER"}}`, `version 0`},
		{`not json`, `parse`},
	} {
		got, err := ParsePGTypedColumns(tc.in)
		if err == nil {
			t.Errorf("%s was taken: %+v", tc.in, got)
			continue
		}
		if !strings.Contains(err.Error(), tc.why) {
			t.Errorf("%s: refused with %q, want it to say %q", tc.in, err, tc.why)
		}
	}
}

func TestCheckPGTypedColumnsKey(t *testing.T) {
	list := func(cols map[string]string, key ...string) PGTypedList {
		return PGTypedList{Columns: cols, Key: key}
	}
	ok := []PGTypedList{
		// A key of text and an integer, the integer stored typed.
		list(map[string]string{"id": "BIGINT", "a": "INTEGER"}, "id"),
		list(map[string]string{"id": "BIGINT"}, "id"),
		// The lists of before version 3, which name no key column.
		list(map[string]string{"a": "INTEGER"}),
		{},
	}
	for _, l := range ok {
		if err := CheckPGTypedColumns(keyRel, l); err != nil {
			t.Errorf("%+v: %v", l, err)
		}
	}
	refused := []PGTypedList{
		// An integer key column stored typed and not listed in "key": a
		// list of version 2 that names one (no build writes it).
		list(map[string]string{"id": "BIGINT"}),
		list(map[string]string{"id": "BIGINT", "a": "INTEGER"}),
		// Stored as another type than its shape gives.
		list(map[string]string{"id": "INTEGER"}, "id"),
		list(map[string]string{"id": "SMALLINT"}, "id"),
		// "key" naming a column that is not of the primary key.
		list(map[string]string{"a": "INTEGER"}, "a"),
		list(map[string]string{"ID": "BIGINT"}, "ID"),
		list(map[string]string{" id": "BIGINT"}, " id"),
		list(map[string]string{"gone": "BIGINT"}, "gone"),
		// The text key column stored typed.
		list(map[string]string{"k": "INTEGER", "id": "BIGINT"}, "k", "id"),
		// A type no build stores, which a list read never holds.
		list(map[string]string{"k": "", "id": "BIGINT"}, "k", "id"),
		list(map[string]string{"t": "", "id": "BIGINT"}, "id"),
		// A key column listed in "key" and not stored.
		list(map[string]string{"a": "INTEGER"}, "id"),
	}
	for _, l := range refused {
		if err := CheckPGTypedColumns(keyRel, l); err == nil {
			t.Errorf("%+v agrees with the shape", l)
		}
	}
	// A key column of a type other than a whole number is refused even
	// when the list says it is one, or says the type it has.
	for _, c := range []PGColumn{
		{Name: "u", TypeOID: pgOIDUUID, TypeMod: -1},
		{Name: "n", TypeOID: pgOIDNumeric, TypeMod: numericMod(15, 0)},
		{Name: "o", TypeOID: pgOIDOID, TypeMod: -1},
		{Name: "d", TypeOID: pgOIDDate, TypeMod: -1},
		{Name: "ints", TypeOID: 1007, TypeMod: -1},
		{Name: "dom", TypeOID: 70000, TypeMod: -1},
	} {
		rel := PGRelation{OID: 2, PrimaryKey: []string{c.Name}, Columns: []PGColumn{c, {Name: "a", TypeOID: pgOIDInt4, TypeMod: -1}}}
		for _, as := range []string{pgCastOf(c), "INTEGER", "BIGINT"} {
			if err := CheckPGTypedColumns(rel, list(map[string]string{c.Name: as}, c.Name)); err == nil {
				t.Errorf("key column %s (type %d) stored as %s agrees with the shape", c.Name, c.TypeOID, as)
			}
		}
	}
	// Each whole number type, under a name a reader must quote.
	for oid, as := range map[uint32]string{pgOIDInt2: "SMALLINT", pgOIDInt4: "INTEGER", pgOIDInt8: "BIGINT"} {
		rel := PGRelation{OID: 3, PrimaryKey: []string{"Mixed Case"}, Columns: []PGColumn{{Name: "Mixed Case", TypeOID: oid, TypeMod: -1}}}
		if err := CheckPGTypedColumns(rel, list(map[string]string{"Mixed Case": as}, "Mixed Case")); err != nil {
			t.Errorf("%s: %v", as, err)
		}
		if err := CheckPGTypedColumns(rel, list(map[string]string{"mixed case": as}, "mixed case")); err == nil {
			t.Errorf("%s: a key named in another case agrees with the shape", as)
		}
	}
	// A table with two names that differ only in case is read as text by
	// every reader, its key too; one with no primary key stores nothing.
	folded := PGRelation{OID: 4, PrimaryKey: []string{"id"}, Columns: []PGColumn{
		{Name: "id", TypeOID: pgOIDInt8, TypeMod: -1}, {Name: "A", TypeOID: pgOIDText, TypeMod: -1}, {Name: "a", TypeOID: pgOIDText, TypeMod: -1},
	}}
	if err := CheckPGTypedColumns(folded, list(map[string]string{"id": "BIGINT"}, "id")); err == nil {
		t.Error("a table with two names that differ only in case stores its key typed")
	}
	// Each refusal of a key column says its cause.
	ghost := PGRelation{OID: 5, PrimaryKey: []string{"id", "ghost"}, Columns: []PGColumn{{Name: "id", TypeOID: pgOIDInt8, TypeMod: -1}}}
	uuidKey := PGRelation{OID: 6, PrimaryKey: []string{"u"}, Columns: []PGColumn{{Name: "u", TypeOID: pgOIDUUID, TypeMod: -1, Type: "uuid"}}}
	noName := PGRelation{OID: 7, PrimaryKey: []string{"u"}, Columns: []PGColumn{{Name: "u", TypeOID: pgOIDNumeric, TypeMod: -1}}}
	for _, tc := range []struct {
		rel  PGRelation
		l    PGTypedList
		says string
	}{
		{ghost, list(map[string]string{"ghost": "BIGINT"}, "ghost"), `key column "ghost" as BIGINT, and the table's shape has no column of that name`},
		{folded, list(map[string]string{"id": "BIGINT"}, "id"), `two column names that differ only in case`},
		{uuidKey, list(map[string]string{"u": "BIGINT"}, "u"), `its type in the table's shape (uuid) is not a whole number`},
		{noName, list(map[string]string{"u": "INTEGER"}, "u"), `(type oid 1700) is not a whole number`},
		{keyRel, list(map[string]string{"id": "INTEGER"}, "id"), `key column "id" as INTEGER, and the table's shape stores it as BIGINT`},
		{keyRel, list(map[string]string{"id": "BIGINT"}), `without listing it under "key"`},
		{keyRel, list(map[string]string{"a": "INTEGER"}, "a"), `names "a" as a key column`},
	} {
		err := CheckPGTypedColumns(tc.rel, tc.l)
		if err == nil || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("%+v: refused with %v, want it to say %q", tc.l, err, tc.says)
		}
		if err != nil && strings.Contains(err.Error(), `as ""`) {
			t.Errorf("%+v: the refusal names no type: %v", tc.l, err)
		}
	}
	nokey := keyRel
	nokey.PrimaryKey = nil
	if err := CheckPGTypedColumns(nokey, list(map[string]string{"id": "BIGINT"}, "id")); err == nil {
		t.Error("a table with no primary key stores a key column typed")
	}
}

// The list a writer writes reads back, and the one with no key is the
// value written before version 3, byte for byte.
func TestEncodePGTypedList(t *testing.T) {
	cols := map[string]string{"a": "INTEGER", "d": "DATE"}
	old, err := EncodePGTypedList(cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	if old != `{"v":1,"columns":{"a":"INTEGER","d":"DATE"}}` {
		t.Fatalf("written as %s", old)
	}
	for _, key := range [][]string{nil, {}} {
		enc, err := EncodePGTypedList(cols, key)
		if err != nil || enc != old {
			t.Fatalf("key %v: %s, %v", key, enc, err)
		}
	}
	withKey := map[string]string{"id": "BIGINT", "w": "INTEGER", "d": "SMALLINT", "bo": "BOOLEAN"}
	enc, err := EncodePGTypedList(withKey, []string{"w", "id", "d"})
	if err != nil {
		t.Fatal(err)
	}
	// "v" comes first: a reader that tells the version by the value's
	// first bytes (query.pgScanSource) reads it there.
	if want := `{"v":3,"columns":{"bo":"BOOLEAN","d":"SMALLINT","id":"BIGINT","w":"INTEGER"},"key":["d","id","w"]}`; enc != want {
		t.Fatalf("written as\n%s\nwant\n%s", enc, want)
	}
	back, err := ParsePGTypedColumns(enc)
	if err != nil || len(back.Columns) != 4 || !slices.Equal(back.Key, []string{"d", "id", "w"}) {
		t.Fatalf("read back %+v, %v", back, err)
	}
	for _, tc := range []struct {
		cols map[string]string
		key  []string
	}{
		{map[string]string{"a": "INTEGER"}, []string{"id"}},
		{map[string]string{"u": "UUID"}, []string{"u"}},
		{map[string]string{"n": "DECIMAL(15,0)"}, []string{"n"}},
		{map[string]string{"o": "UINTEGER"}, []string{"o"}},
		{map[string]string{"id": "BIGINT"}, []string{"id", "id"}},
		{map[string]string{"id": "BIGINT"}, []string{""}},
	} {
		if enc, err := EncodePGTypedList(tc.cols, tc.key); err == nil {
			t.Errorf("%v key %v written as %s", tc.cols, tc.key, enc)
		}
	}
}

// A file whose list names its key passes the footer scan with the key among
// the columns it stores, and one that names it without "key" is refused.
func TestApplyPGTypedKey(t *testing.T) {
	rel := keyRel
	for value, want := range map[string]map[string]string{
		`{"v":3,"columns":{"id":"BIGINT","a":"INTEGER"},"key":["id"]}`: {"id": "BIGINT", "a": "INTEGER"},
		`{"v":3,"columns":{"a":"INTEGER"}}`:                            {"a": "INTEGER"},
		`{"v":2,"columns":{"id":"BIGINT","a":"INTEGER"}}`:              nil,
		`{"v":3,"columns":{"id":"BIGINT","a":"INTEGER"}}`:              nil,
		`{"v":3,"columns":{"id":"BIGINT"},"key":["id","a"]}`:           nil,
		`{"v":4,"columns":{"a":"INTEGER"}}`:                            nil,
	} {
		st := footerScan{footers: map[string]TableFooter{"f": {PG: PGCasts(rel), PGRelation: &rel}}, unparsable: map[string]bool{}}
		st.collectPGTyped("f", value)
		st.applyPGTyped()
		f := st.footers["f"]
		if want == nil {
			if f.PGTypedUnusable == "" || f.PGStored != nil {
				t.Errorf("%s: read, stored %v", value, f.PGStored)
			}
			continue
		}
		if f.PGTypedUnusable != "" || len(f.PGStored) != len(want) {
			t.Errorf("%s: stored %v, unusable %q", value, f.PGStored, f.PGTypedUnusable)
			continue
		}
		for k, as := range want {
			if f.PGStored[k] != as {
				t.Errorf("%s: %s stored as %q, want %q", value, k, f.PGStored[k], as)
			}
		}
	}
}

// The list's reader (pgtypedlist) and this package's writer take the same
// type names: every name the writer stores a column as reads in a list, and
// no other does, for the same widest decimal.
func TestPGTypedListTypesAreTheWriters(t *testing.T) {
	names := []string{"SMALLINT", "INTEGER", "BIGINT", "UINTEGER", "DATE", "UUID", "BOOLEAN", "TIMESTAMP", "TIMESTAMPTZ", "TIME",
		"DECIMAL(12,2)", "DECIMAL(15,0)", "DECIMAL(38,37)", "DECIMAL(38,0)", "DECIMAL(2,2)", "DECIMAL(39,2)", "DECIMAL(12, 2)", "DECIMAL(0,0)",
		"DECIMAL(1,0)", "DECIMAL(12,2", "decimal(12,2)", "VARCHAR", "DOUBLE", "FLOAT", "INTERVAL", "TIMETZ", "HUGEINT", "timestamp", "", " INTEGER"}
	for _, as := range names {
		_, kerr := pgTypedKindOf(as)
		v, lerr := pgtypedlist.TypeVersion(as)
		if (kerr == nil) != (lerr == nil) {
			t.Errorf("%q: the writer takes it %v, the list %v", as, kerr == nil, lerr == nil)
		}
		if kerr == nil {
			kind, _ := pgTypedKindOf(as)
			want := 1
			if kind >= pgKindBool {
				want = 2
			}
			if v != want {
				t.Errorf("%q: the list holds it from version %d, want %d", as, v, want)
			}
		}
	}
	for _, p := range []int{MaxDuckDBDecimalPrecision, MaxDuckDBDecimalPrecision + 1} {
		as := fmt.Sprintf("DECIMAL(%d,2)", p)
		_, kerr := pgTypedKindOf(as)
		_, lerr := pgtypedlist.TypeVersion(as)
		if (kerr == nil) != (lerr == nil) {
			t.Errorf("%s: the writer takes it %v, the list %v", as, kerr == nil, lerr == nil)
		}
	}
	if MetaKeyPGTypedColumns != pgtypedlist.MetaKey {
		t.Fatalf("%q is not %q", MetaKeyPGTypedColumns, pgtypedlist.MetaKey)
	}
}

// Which key columns a snapshot stores typed: an int2, int4 or int8 key
// column, never a key column of another type, and each one is listed under
// "key" by the list a writer writes.
func TestPGTypedColumnsKeyColumns(t *testing.T) {
	for _, tc := range []struct {
		name string
		rel  PGRelation
		want map[string]string
		list string
	}{
		{"a bigint key", PGRelation{OID: 1, PrimaryKey: []string{"id"}, Columns: []PGColumn{
			{Name: "id", TypeOID: pgOIDInt8, TypeMod: -1}, {Name: "t", TypeOID: pgOIDText, TypeMod: -1}}},
			map[string]string{"id": "BIGINT"}, `{"v":3,"columns":{"id":"BIGINT"},"key":["id"]}`},
		{"a key of an int and text", PGRelation{OID: 2, PrimaryKey: []string{"w", "k"}, Columns: []PGColumn{
			{Name: "k", TypeOID: pgOIDText, TypeMod: -1}, {Name: "w", TypeOID: pgOIDInt4, TypeMod: -1}, {Name: "n", TypeOID: pgOIDInt2, TypeMod: -1}}},
			map[string]string{"w": "INTEGER", "n": "SMALLINT"}, `{"v":3,"columns":{"n":"SMALLINT","w":"INTEGER"},"key":["w"]}`},
		{"every key column an integer, a name to quote", PGRelation{OID: 3, PrimaryKey: []string{"Mixed Case", "b"}, Columns: []PGColumn{
			{Name: "Mixed Case", TypeOID: pgOIDInt2, TypeMod: -1}, {Name: "b", TypeOID: pgOIDInt8, TypeMod: -1}}},
			map[string]string{"Mixed Case": "SMALLINT", "b": "BIGINT"}, `{"v":3,"columns":{"Mixed Case":"SMALLINT","b":"BIGINT"},"key":["Mixed Case","b"]}`},
		// Keys of other types stay text; the other columns are stored as
		// before, under the list of before.
		{"a uuid key", PGRelation{OID: 4, PrimaryKey: []string{"u"}, Columns: []PGColumn{
			{Name: "u", TypeOID: pgOIDUUID, TypeMod: -1}, {Name: "a", TypeOID: pgOIDInt4, TypeMod: -1}}},
			map[string]string{"a": "INTEGER"}, `{"v":1,"columns":{"a":"INTEGER"}}`},
		{"a numeric(p,0) key", PGRelation{OID: 5, PrimaryKey: []string{"n"}, Columns: []PGColumn{
			{Name: "n", TypeOID: pgOIDNumeric, TypeMod: numericMod(15, 0)}, {Name: "d", TypeOID: pgOIDDate, TypeMod: -1}}},
			map[string]string{"d": "DATE"}, `{"v":1,"columns":{"d":"DATE"}}`},
		{"oid and date keys", PGRelation{OID: 6, PrimaryKey: []string{"o", "d"}, Columns: []PGColumn{
			{Name: "o", TypeOID: pgOIDOID, TypeMod: -1}, {Name: "d", TypeOID: pgOIDDate, TypeMod: -1}, {Name: "b", TypeOID: pgOIDBool, TypeMod: -1}}},
			map[string]string{"b": "BOOLEAN"}, `{"v":2,"columns":{"b":"BOOLEAN"}}`},
		{"a domain over an integer as the key", PGRelation{OID: 7, PrimaryKey: []string{"id"}, Columns: []PGColumn{
			{Name: "id", TypeOID: 70000, TypeMod: -1}}}, nil, ""},
		{"an integer key in a table with two names that differ only in case", PGRelation{OID: 8, PrimaryKey: []string{"id"}, Columns: []PGColumn{
			{Name: "id", TypeOID: pgOIDInt8, TypeMod: -1}, {Name: "A", TypeOID: pgOIDText, TypeMod: -1}, {Name: "a", TypeOID: pgOIDText, TypeMod: -1}}}, nil, ""},
		{"no primary key", PGRelation{OID: 9, Columns: []PGColumn{{Name: "id", TypeOID: pgOIDInt8, TypeMod: -1}}}, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := PGTypedColumns(tc.rel)
			if len(got) != len(tc.want) {
				t.Fatalf("stores %v, want %v", got, tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Fatalf("stores %v, want %v", got, tc.want)
				}
			}
			if len(got) == 0 {
				return
			}
			enc, err := EncodePGTypedFor(tc.rel.PrimaryKey, got)
			if err != nil || enc != tc.list {
				t.Fatalf("the list is %s, %v; want %s", enc, err, tc.list)
			}
			// What a writer writes, a reader of this version takes.
			l, err := ParsePGTypedColumns(enc)
			if err != nil {
				t.Fatal(err)
			}
			if err := CheckPGTypedColumns(tc.rel, l); err != nil {
				t.Fatalf("the list the writer writes does not agree with the shape: %v", err)
			}
		})
	}
	// A key column the list does not store is not under "key".
	if enc, err := EncodePGTypedFor([]string{"id", "k"}, map[string]string{"a": "INTEGER"}); err != nil || enc != `{"v":1,"columns":{"a":"INTEGER"}}` {
		t.Fatalf("%s, %v", enc, err)
	}
}
