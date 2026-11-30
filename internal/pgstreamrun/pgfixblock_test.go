package pgstreamrun

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

func fixTable(schema, table string) pgcapture.FixTable {
	return pgcapture.FixTable{Schema: schema, Table: table, RootSchema: schema, RootTable: table}
}

const fixHead = "env -u PGSERVICE PGCLIENTENCODING=UTF8 PGDATABASE='shop' psql -X -v ON_ERROR_STOP=1 <<'DBTRAIL_FIX'"
const fixSets = "\nSET search_path = pg_catalog;\nSET standard_conforming_strings = on;\nSET lock_timeout = '3s';\n"

func TestRenderFix_newPublicationExact(t *testing.T) {
	orders, leaf, full := fixTable("public", "orders"), fixTable("o ther", "ev1"), fixTable("public", "full")
	orders.NoSelect = true
	root := fixTable("public", "ev")
	leaf.RootSchema, leaf.RootTable, leaf.NoUsage, leaf.NoSelect = "public", "ev", true, true
	full.Full = true
	in := fixInput{Database: "shop", Role: "dbtrail", Publication: "it's", Tables: []pgcapture.FixTable{root, leaf, full, orders}}
	body := fixSets + `GRANT USAGE ON SCHEMA "o ther" TO "dbtrail";
GRANT SELECT ON TABLE "o ther"."ev1" TO "dbtrail";
GRANT SELECT ON TABLE "public"."orders" TO "dbtrail";
ALTER TABLE "public"."ev" REPLICA IDENTITY FULL;
ALTER TABLE "o ther"."ev1" REPLICA IDENTITY FULL;
ALTER TABLE "public"."orders" REPLICA IDENTITY FULL;
SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname OPERATOR(pg_catalog.=) 'it''s') AS dbtrail_make \gset
\if :dbtrail_make
CREATE PUBLICATION "it's" FOR TABLE
  ONLY "public"."ev",
  ONLY "public"."full",
  ONLY "public"."orders";
\endif
DBTRAIL_FIX
`
	if got := renderFix(in).Script; got != fixHead+body {
		t.Errorf("script:\n%s\nwant:\n%s", got, fixHead+body)
	}
	// wal_level on one's own server: only when the rest ended well.
	in.WalNotLogical, in.OwnServer = true, true
	f := renderFix(in)
	want := fixHead + ` && env -u PGSERVICE PGCLIENTENCODING=UTF8 PGDATABASE='shop' psql -X -v ON_ERROR_STOP=1 -c "ALTER SYSTEM SET wal_level = 'logical'"` + body
	if f.Script != want || !strings.Contains(strings.Join(f.Notes, "\n"), "restart it") {
		t.Errorf("script:\n%s\nnotes: %q", f.Script, f.Notes)
	}
	// A provider's, or unknown: the link, and no command.
	in.OwnServer = false
	f = renderFix(in)
	if f.Script != fixHead+body || !strings.Contains(strings.Join(f.Notes, "\n"), managedDocs) {
		t.Errorf("script:\n%s\nnotes: %q", f.Script, f.Notes)
	}
}

func TestRenderFix_existingPublication(t *testing.T) {
	a, done, left := fixTable("public", "a"), fixTable("public", "done"), fixTable("public", "left")
	done.Full, left.LeftOut = true, "reason"
	in := fixInput{Database: "shop", Role: "r", Publication: "p", PublicationExists: true, Tables: []pgcapture.FixTable{a, done, left}}
	if f := renderFix(in); f.Script != fixHead+fixSets+"ALTER TABLE \"public\".\"a\" REPLICA IDENTITY FULL;\nDBTRAIL_FIX\n" || !strings.Contains(f.Notes[0], `because reason. Decide about: "public"."left".`) {
		t.Errorf("%+v", f)
	}
	// Grants alone, or nothing: no block and nothing said.
	done.NoSelect = true
	in.Tables = []pgcapture.FixTable{done}
	if f := renderFix(in); f.Script != "" || f.Notes != nil {
		t.Errorf("%+v", f)
	}
	in.WalNotLogical, in.OwnServer = true, true
	if f := renderFix(in); !strings.HasPrefix(f.Script, "env -u PGSERVICE") || strings.Contains(f.Script, "<<") {
		t.Errorf("%+v", f)
	}
}

// A tree with one partition left out is left out whole, in the note of its
// reason, a reason's names cut at 20; with no table left, no SQL at all.
func TestRenderFix_leftOut(t *testing.T) {
	root, leaf := fixTable("public", "pt"), fixTable("public", "bad\nleaf")
	leaf.RootTable = "pt"
	tables := []pgcapture.FixTable{root, leaf}
	for i := range 23 {
		d := fixTable("public", fmt.Sprintf("d%02d", i))
		d.LeftOut = "its primary key is DEFERRABLE"
		tables = append(tables, d)
	}
	f := renderFix(fixInput{Database: "d", Role: "r", Publication: "p", Schemas: "a,b", Tables: tables})
	notes := strings.Join(f.Notes, "\n")
	for _, w := range []string{`cannot be pasted in a terminal. Decide about: "public"."pt".`, `"public"."d19" and 3 more.`, "no table in the schemas a,b"} {
		if !strings.Contains(notes, w) {
			t.Errorf("lacks %q:\n%s", w, notes)
		}
	}
	if f.Script != "" {
		t.Errorf("script:\n%s", f.Script)
	}
}

// A new publication sends a partition's changes under the partition's own
// name: a tree on both sides of --schemas is left out, whichever side its
// root is on.
func TestFixScope(t *testing.T) {
	root, leaf, plain := fixTable("public", "ev"), fixTable("archivo", "ev_2025"), fixTable("public", "plain")
	leaf.RootSchema, leaf.RootTable = "public", "ev"
	all := []pgcapture.FixTable{root, leaf, plain}
	for schemas, want := range map[string]string{
		"": "ev: ev_2025: plain:", "public,archivo": "ev: ev_2025: plain:", "other": "",
		"public": "ev:left ev_2025:left plain:", "archivo": "ev:left ev_2025:left",
	} {
		var got []string
		for _, f := range fixScope(all, false, cliutil.BuildIndexFilters(schemas, "")) {
			if f.LeftOut != "" {
				f.LeftOut = "left"
			}
			got = append(got, f.Table+":"+f.LeftOut)
		}
		if strings.Join(got, " ") != want {
			t.Errorf("--schemas %q: %v, want %s", schemas, got, want)
		}
	}
	// A publication that is there: by the root's name where it publishes
	// through the root, by the partition's own where it does not.
	viaRoot, own := root, leaf
	viaRoot.Published, own.Published = true, true
	for _, c := range []struct {
		tables  []pgcapture.FixTable
		schemas string
		want    int
	}{{[]pgcapture.FixTable{viaRoot, leaf}, "public", 2}, {[]pgcapture.FixTable{viaRoot, leaf}, "archivo", 0},
		{[]pgcapture.FixTable{root, own}, "public", 0}, {[]pgcapture.FixTable{root, own}, "archivo", 1}} {
		if got := fixScope(c.tables, true, cliutil.BuildIndexFilters(c.schemas, "")); len(got) != c.want {
			t.Errorf("--schemas %s of %+v: %+v", c.schemas, c.tables, got)
		}
	}
}

// What a line cannot hold is never written; every other name is written
// quoted in the here-document and nowhere else, and shown in a note with
// nothing a shell runs.
func TestRenderFix_hostileNames(t *testing.T) {
	for _, r := range []string{"\n", "\r", "\t", "\x1b", "\x7f", "\u0085", "\u009b", "\u2028", "\u2029", "\u202e", "\u200b", "!", "\xff"} {
		bad := "a" + r + "DBTRAIL_FIX"
		in := fixInput{Database: "d", Role: "r", Publication: "p", Tables: []pgcapture.FixTable{fixTable("public", bad), fixTable("public", "ok")}}
		f := renderFix(in)
		notes := strings.Join(f.Notes, "\x00")
		if strings.Contains(f.Script, "aDBTRAIL") || strings.Contains(f.Script, bad) || !strings.Contains(f.Script, `"ok"`) || r != "!" && strings.Contains(notes, r) {
			t.Errorf("%q: %+v", r, f)
		}
		for what, set := range map[string]func(*fixInput){"database": func(in *fixInput) { in.Database = bad },
			"role": func(in *fixInput) { in.Role = bad }, "publication": func(in *fixInput) { in.Publication = bad }} {
			c := in
			set(&c)
			if f := renderFix(c); f.Script != "" || !strings.Contains(f.Notes[len(f.Notes)-1], "There is no block to paste") {
				t.Errorf("%s %q: %+v", what, r, f)
			}
		}
	}
	for _, name := range []string{fixDelimiter, "a$(touch x)", "a`touch x`", "a;touch x", `a'b"c\d`, "# x", ":pw", `\q`} {
		d := fixTable("public", "d"+name)
		d.LeftOut = "x"
		f := renderFix(fixInput{Database: "d", Role: "r", Publication: "p", Tables: []pgcapture.FixTable{fixTable("public", name), d}})
		q := `"public"."` + strings.ReplaceAll(name, `"`, `""`) + `"`
		want := "\nALTER TABLE " + q + " REPLICA IDENTITY FULL;\n"
		if !strings.Contains(f.Script, want) || !strings.Contains(f.Script, "\n  ONLY "+q+";\n") || strings.Contains(f.Script, `"d`+name[:1]) ||
			strings.ContainsAny(strings.Join(f.Notes, ""), "$`") {
			t.Errorf("%q: %+v", name, f)
		}
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(f.Script)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%q: %v %s", name, err, out)
		}
	}
	for in, want := range map[string]string{"": "''", "it's": `'it'\''s'`, "a b$c`d": "'a b$c`d'"} {
		if got := shQuote(in); got != want {
			t.Errorf("shQuote(%q) = %s, want %s", in, got, want)
		}
	}
}
