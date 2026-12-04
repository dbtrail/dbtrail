package pgsubstmt

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

// withPositions sets each option's position, written -1, to where its name
// first is in q, counted in characters from 1 as PostgreSQL counts them.
func withPositions(q string, st Statement) Statement {
	opts := slices.Clone(st.Options)
	for i, o := range opts {
		if o.Pos == -1 {
			opts[i].Pos = utf8.RuneCountInString(q[:strings.Index(q, o.Name)]) + 1
		}
	}
	st.Options = opts
	return st
}

func mustParse(t *testing.T, q string) *Statement {
	t.Helper()
	st, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	return st
}

func TestParseCreate(t *testing.T) {
	q := "CREATE SUBSCRIPTION Shop CONNECTION 'host=h port=5432 user=rep password=pw dbname=app' PUBLICATION pub1 WITH (enabled = false, slot_name = NONE, copy_data, create_slot = 'true', streaming = parallel, synchronous_commit = 'off', origin = none, foo = 1)"
	st := mustParse(t, q)
	want := Statement{
		Verb: Create, Name: "shop", Connection: "host=h port=5432 user=rep password=pw dbname=app", HasConnection: true,
		Publications: []string{"pub1"},
		Options: []Option{
			{Name: "enabled", Value: "false", HasValue: true, Pos: -1},
			{Name: "slot_name", Value: "none", HasValue: true, Pos: -1},
			{Name: "copy_data", Pos: -1},
			{Name: "create_slot", Value: "true", HasValue: true, Pos: -1},
			{Name: "streaming", Value: "parallel", HasValue: true, Pos: -1},
			{Name: "synchronous_commit", Value: "off", HasValue: true, Pos: -1},
			{Name: "origin", Value: "none", HasValue: true, Pos: -1},
			{Name: "foo", Value: "1", HasValue: true, Pos: -1},
		},
	}
	if want = withPositions(q, want); !reflect.DeepEqual(*st, want) {
		t.Fatalf("got  %+v\nwant %+v", *st, want)
	}
}

func TestParseNames(t *testing.T) {
	cases := []struct{ q, name string }{
		{"DROP SUBSCRIPTION s1", "s1"},
		{"DROP SUBSCRIPTION S1", "s1"},
		{`DROP SUBSCRIPTION "Mixed Case"`, "Mixed Case"},
		{`DROP SUBSCRIPTION "a""b"`, `a"b`},
		{`DROP SUBSCRIPTION U&"d\0061t\+000061"`, "data"},
		{`DROP SUBSCRIPTION U&"d!0061t!+000061" UESCAPE '!'`, "data"},
		{"DROP SUBSCRIPTION subscription", "subscription"},
		{"DROP SUBSCRIPTION Ñandú", "Ñandú"},
		{"  /* c */ DROP -- x\n SUBSCRIPTION s ;  ; ", "s"},
	}
	for _, c := range cases {
		if st := mustParse(t, c.q); st.Name != c.name || st.Verb != Drop {
			t.Errorf("Parse(%q): verb %v name %q, want %q", c.q, st.Verb, st.Name, c.name)
		}
	}
	// 70 characters are cut to the 63 bytes PostgreSQL keeps, as it does
	// with a NOTICE (42622).
	st := mustParse(t, "DROP SUBSCRIPTION "+strings.Repeat("a", 70))
	if st.Name != strings.Repeat("a", 63) || !st.NameTruncated {
		t.Errorf("long name: %q truncated=%v", st.Name, st.NameTruncated)
	}
	// Never in the middle of a character.
	st = mustParse(t, `DROP SUBSCRIPTION "`+strings.Repeat("a", 62)+`ñ"`)
	if st.Name != strings.Repeat("a", 62) || !st.NameTruncated {
		t.Errorf("long name cut in a character: %q", st.Name)
	}
}

func TestParseConnectionStrings(t *testing.T) {
	cases := []struct{ q, conn string }{
		{"CREATE SUBSCRIPTION s CONNECTION 'password=a;b''c\"d\\e--f/*g' PUBLICATION p", `password=a;b'c"d\e--f/*g`},
		{"CREATE SUBSCRIPTION s CONNECTION E'password=a\\'b\\\\c\\x41' PUBLICATION p", `password=a'b\cA`},
		{"CREATE SUBSCRIPTION s CONNECTION U&'password=\\0041' PUBLICATION p", "password=A"},
		{"CREATE SUBSCRIPTION s CONNECTION $$password=a'b$$ PUBLICATION p", "password=a'b"},
		{"CREATE SUBSCRIPTION s CONNECTION $x$password=$$$x$ PUBLICATION p", "password=$$"},
		{"CREATE SUBSCRIPTION s CONNECTION 'host=h '\n'password=x' PUBLICATION p", "host=h password=x"},
		{"CREATE SUBSCRIPTION s CONNECTION '' PUBLICATION p", ""},
	}
	for _, c := range cases {
		st := mustParse(t, c.q)
		if st.Connection != c.conn || !st.HasConnection {
			t.Errorf("Parse(%q).Connection = %q, want %q", c.q, st.Connection, c.conn)
		}
	}
	st := mustParse(t, "CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION a, \"B\" , c")
	if !reflect.DeepEqual(st.Publications, []string{"a", "B", "c"}) {
		t.Errorf("publications: %q", st.Publications)
	}
}

func TestParseAlter(t *testing.T) {
	cases := []struct {
		q    string
		want Statement
	}{
		{"ALTER SUBSCRIPTION s ENABLE", Statement{Verb: Alter, Name: "s", Action: Enable}},
		{"ALTER SUBSCRIPTION s DISABLE", Statement{Verb: Alter, Name: "s", Action: Disable}},
		{"ALTER SUBSCRIPTION s CONNECTION 'password=x'", Statement{Verb: Alter, Name: "s", Action: SetConnection, Connection: "password=x", HasConnection: true}},
		{"ALTER SUBSCRIPTION s SET (slot_name = 'x')", Statement{Verb: Alter, Name: "s", Action: SetOptions, Options: []Option{{Name: "slot_name", Value: "x", HasValue: true, Pos: -1}}}},
		{"ALTER SUBSCRIPTION s SET PUBLICATION a, b WITH (refresh = false)", Statement{Verb: Alter, Name: "s", Action: SetPublication, Publications: []string{"a", "b"}, Options: []Option{{Name: "refresh", Value: "false", HasValue: true, Pos: -1}}}},
		{"ALTER SUBSCRIPTION s ADD PUBLICATION a", Statement{Verb: Alter, Name: "s", Action: AddPublication, Publications: []string{"a"}}},
		{"ALTER SUBSCRIPTION s DROP PUBLICATION a", Statement{Verb: Alter, Name: "s", Action: DropPublication, Publications: []string{"a"}}},
		{"ALTER SUBSCRIPTION s REFRESH PUBLICATION", Statement{Verb: Alter, Name: "s", Action: RefreshPublication}},
		{"ALTER SUBSCRIPTION s REFRESH PUBLICATION WITH (copy_data = false)", Statement{Verb: Alter, Name: "s", Action: RefreshPublication, Options: []Option{{Name: "copy_data", Value: "false", HasValue: true, Pos: -1}}}},
		{"ALTER SUBSCRIPTION s SKIP (lsn = '0/14C0378')", Statement{Verb: Alter, Name: "s", Action: Skip, Options: []Option{{Name: "lsn", Value: "0/14C0378", HasValue: true, Pos: -1}}}},
		{"ALTER SUBSCRIPTION s OWNER TO Bob", Statement{Verb: Alter, Name: "s", Action: OwnerTo, NewName: "bob"}},
		{"ALTER SUBSCRIPTION s RENAME TO \"T\"", Statement{Verb: Alter, Name: "s", Action: RenameTo, NewName: "T"}},
	}
	for _, c := range cases {
		st := mustParse(t, c.q)
		if want := withPositions(c.q, c.want); !reflect.DeepEqual(*st, want) {
			t.Errorf("Parse(%q)\n got  %+v\n want %+v", c.q, *st, withPositions(c.q, c.want))
		}
	}
}

func TestParseDrop(t *testing.T) {
	cases := []struct {
		q    string
		want Statement
	}{
		{"DROP SUBSCRIPTION s", Statement{Verb: Drop, Name: "s"}},
		{"DROP SUBSCRIPTION IF EXISTS s", Statement{Verb: Drop, Name: "s", IfExists: true}},
		{"DROP SUBSCRIPTION s CASCADE", Statement{Verb: Drop, Name: "s", Behavior: "cascade"}},
		{"drop subscription if exists s restrict;", Statement{Verb: Drop, Name: "s", IfExists: true, Behavior: "restrict"}},
		{"DROP SUBSCRIPTION if", Statement{Verb: Drop, Name: "if"}},
		{"DROP SUBSCRIPTION IF EXISTS if", Statement{Verb: Drop, Name: "if", IfExists: true}},
		{"DROP SUBSCRIPTION IF EXISTS exists", Statement{Verb: Drop, Name: "exists", IfExists: true}},
	}
	for _, c := range cases {
		st := mustParse(t, c.q)
		if want := withPositions(c.q, c.want); !reflect.DeepEqual(*st, want) {
			t.Errorf("Parse(%q)\n got  %+v\n want %+v", c.q, *st, withPositions(c.q, c.want))
		}
	}
}

// The errors are PostgreSQL's, measured on 15 to 18: the code, the text and
// the position (characters, from 1).
func TestParseErrors(t *testing.T) {
	cases := []struct {
		q, code, msg string
		pos          int
	}{
		{`CREATE SUBSCRIPTION "" CONNECTION 'x' PUBLICATION p`, "42601", `zero-length delimited identifier at or near """"`, 21},
		{"CREATE SUBSCRIPTION s CONNECTION $1 PUBLICATION p", "42601", `syntax error at or near "$1"`, 34},
		{"CREATE SUBSCRIPTION s CONNECTION 'x'", "42601", "syntax error at end of input", 37},
		{"CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION", "42601", "syntax error at end of input", 49},
		{"CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p WITH (a = 1", "42601", "syntax error at end of input", 63},
		{"CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p WITH ()", "42601", `syntax error at or near ")"`, 58},
		{"CREATE SUBSCRIPTION s PUBLICATION p", "42601", `syntax error at or near "PUBLICATION"`, 23},
		{"CREATE SUBSCRIPTION ñ CONNECTION x PUBLICATION p", "42601", `syntax error at or near "x"`, 34},
		{"DROP SUBSCRIPTION a, b", "42601", `syntax error at or near ","`, 20},
		{"DROP SUBSCRIPTION", "42601", "syntax error at end of input", 18},
		{"ALTER SUBSCRIPTION s;", "42601", `syntax error at or near ";"`, 21},
		{"ALTER SUBSCRIPTION s", "42601", "syntax error at end of input", 21},
		{"ALTER SUBSCRIPTION s FROB", "42601", `syntax error at or near "FROB"`, 22},
		{"ALTER SUBSCRIPTION s SET", "42601", "syntax error at end of input", 25},
		{"CREATE SUBSCRIPTION s CONNECTION 'x PUBLICATION p", "42601", "unterminated quoted string at or near \"'x PUBLICATION p\"", 34},
		{"DROP SUBSCRIPTION s /* x", "42601", "unterminated /* comment at or near \"/* x\"", 21},
	}
	for _, c := range cases {
		_, err := Parse(c.q)
		var pe *Error
		if !errors.As(err, &pe) {
			t.Errorf("Parse(%q): %v, want a *Error", c.q, err)
			continue
		}
		if pe.Code != c.code || pe.Message != c.msg || pe.Position != c.pos {
			t.Errorf("Parse(%q) = %s %q at %d, want %s %q at %d", c.q, pe.Code, pe.Message, pe.Position, c.code, c.msg, c.pos)
		}
	}
}

func TestParseNotOneSubscriptionStatement(t *testing.T) {
	for _, q := range []string{"", "SELECT 1", "CREATE TABLE subscription (id int)", "SELECT 'DROP SUBSCRIPTION s'", "COMMENT ON SUBSCRIPTION s IS 'x'"} {
		if _, err := Parse(q); !errors.Is(err, ErrNotSubscription) {
			t.Errorf("Parse(%q): %v, want ErrNotSubscription", q, err)
		}
	}
	for _, q := range []string{"DROP SUBSCRIPTION s; SELECT 1", "SELECT 1; DROP SUBSCRIPTION s", "DROP SUBSCRIPTION a; DROP SUBSCRIPTION b"} {
		if _, err := Parse(q); !errors.Is(err, ErrSeveral) {
			t.Errorf("Parse(%q): %v, want ErrSeveral", q, err)
		}
	}
}
