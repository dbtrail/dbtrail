package views

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// The "since" macros (#3935): for a table that has kept rows
// (internal/baseline/kept.go), a table macro beside its view that returns the
// table as it was at a moment plus everything since, with no delete applied:
//
//	SELECT * FROM shop.orders_since('2026-01-01');
//
// It is the table's view plus the kept rows deleted after that moment whose
// key is not in the table now. One row per key: the table's own row when the
// key is alive again, otherwise the row as it was when it was deleted. The
// kept rows hold one row per key (the writer sees to it), so nothing here
// picks the newest of several.

// SinceMacroSuffix is appended to a table's view name to name its macro.
const SinceMacroSuffix = "_since"

// MarkKeptRows sets KeptGlob and KeptPK on every table that has kept rows
// under baselinesRoot, a local folder. A table with none is left as it is,
// and gets no macro: read_parquet refuses a pattern that matches no file.
func MarkKeptRows(tables []BaselineTable, baselinesRoot string) {
	if baselinesRoot == "" || isS3(baselinesRoot) {
		return
	}
	for i := range tables {
		t := &tables[i]
		dir := baseline.KeptTableDir(baselinesRoot, t.Schema, t.Table)
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		has := false
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), baseline.KeptFileSuffix) {
				has = true
				break
			}
		}
		if !has {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, baseline.KeptPKFileName))
		if err != nil {
			continue
		}
		var pk []string
		for _, line := range strings.Split(string(raw), "\n") {
			if line = strings.TrimSpace(line); line != "" {
				pk = append(pk, line)
			}
		}
		if len(pk) == 0 {
			continue
		}
		t.KeptGlob = baseline.KeptGlob(baselinesRoot, t.Schema, t.Table)
		t.KeptPK = pk
	}
}

// sinceMacroSkip says why a table with kept rows gets no macro, "" when it
// gets one.
func sinceMacroSkip(t BaselineTable, taken map[string]bool, name string) string {
	switch {
	case t.PGCasts != nil || t.PGRelation != nil:
		return "kept rows are not read for a PostgreSQL table"
	case taken[strings.ToLower(t.Schema+"."+name)]:
		return "a table of that name exists"
	}
	for _, h := range t.HiddenColumns {
		for _, k := range t.KeptPK {
			if strings.EqualFold(h, k) {
				return "the key column " + k + " is hidden, and the kept rows are matched by key"
			}
		}
	}
	return ""
}

// keptRowsBody is the kept rows of t under the same casts, column order and
// hidden columns as its view, with KeptDeletedAtColumn beside them.
func keptRowsBody(t BaselineTable) string {
	at := quoteIdent(baseline.KeptDeletedAtColumn)
	src := fmt.Sprintf("FROM read_parquet(%s, union_by_name = true)", sqlString(t.KeptGlob))
	exclude := fmt.Sprintf("* EXCLUDE (%s, %s)", quoteIdent(baseline.KeptPKColumn), quoteIdent(baseline.KeptSeqColumn))
	var body string
	if list := selectList(t); list != "" {
		body = "SELECT " + list + ", " + at + " " + src
	} else if replace := replaceClause(t); replace != "" {
		body = "SELECT " + exclude + " REPLACE (" + replace + ") " + src
	} else {
		body = "SELECT " + exclude + " " + src
	}
	if len(t.HiddenColumns) > 0 {
		body = strings.TrimSuffix(strings.TrimSpace(hideColumns("  "+body+";\n", t.HiddenColumns)), ";")
	}
	return body
}

// writeSinceMacro writes the macro of one table after its view. ref is the
// view's qualified name, macroRef the macro's.
func writeSinceMacro(b *strings.Builder, t BaselineTable, ref, macroRef string) {
	var match []string
	for _, k := range t.KeptPK {
		match = append(match, fmt.Sprintf("c.%s IS NOT DISTINCT FROM k.%s", quoteIdent(k), quoteIdent(k)))
	}
	at := quoteIdent(baseline.KeptDeletedAtColumn)
	fmt.Fprintf(b, "CREATE OR REPLACE MACRO %s(since) AS TABLE\n", macroRef)
	fmt.Fprintf(b, "  SELECT * FROM %s\n", ref)
	b.WriteString("  UNION ALL BY NAME\n")
	fmt.Fprintf(b, "  SELECT k.* EXCLUDE (%s) FROM (\n    %s\n  ) AS k\n", at, keptRowsBody(t))
	fmt.Fprintf(b, "  WHERE k.%s > epoch(CAST(since AS TIMESTAMPTZ))\n", at)
	fmt.Fprintf(b, "    AND NOT EXISTS (SELECT 1 FROM %s AS c WHERE %s);\n", ref, strings.Join(match, " AND "))
}

// writeSinceMacros writes the macros of every table of wanted that has kept
// rows, and the note above them.
func writeSinceMacros(b *strings.Builder, in Input, wanted []statePlan) {
	var with []statePlan
	taken := map[string]bool{}
	for _, p := range wanted {
		taken[strings.ToLower(p.table.Schema+"."+p.view)] = true
		if p.table.KeptGlob != "" {
			with = append(with, p)
		}
	}
	if len(with) == 0 {
		return
	}
	b.WriteString("-- <schema>.<table>_since(<moment>): the table as it was at that moment plus every\n")
	b.WriteString("-- row inserted or changed since, with no delete applied. One row per primary\n")
	b.WriteString("-- key: the table's own row where the key is in the table now, otherwise the row\n")
	b.WriteString("-- as it was when it was deleted.\n")
	b.WriteString("--   SELECT count(*) FROM demo.prices_since('2026-01-01');\n")
	b.WriteString("-- The moment is read in this session's time zone unless it carries its own\n")
	b.WriteString("-- ('2026-01-01 00:00:00+00'). Only tables with rows kept by\n")
	b.WriteString("-- `bintrail baseline refresh --keep-deleted-rows` when this file was generated\n")
	b.WriteString("-- have one: generate the file again after a table's first kept rows. A delete\n")
	b.WriteString("-- the application made after the moment shows too, and a row whose primary key\n")
	b.WriteString("-- was changed is in the table under its new key only.\n")
	for _, p := range with {
		t := p.table
		name := p.view + SinceMacroSuffix
		label := commentSafe(in.stateLabel(p)) + SinceMacroSuffix
		if why := sinceMacroSkip(t, taken, name); why != "" {
			fmt.Fprintf(b, "-- %s: not defined: %s.\n", label, commentSafe(why))
			continue
		}
		macroRef := quoteIdent(t.Schema) + "." + quoteIdent(name)
		if in.Database != "" {
			macroRef = quoteIdent(in.Database) + "." + macroRef
		}
		writeSinceMacro(b, t, in.stateRef(p), macroRef)
	}
	b.WriteString("\n")
}
