package views

import (
	"context"
	"fmt"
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
// under baselinesRoot, a local folder or an s3:// URL. A table with none is
// left as it is, and gets no macro: read_parquet refuses a pattern that
// matches no file.
func MarkKeptRows(ctx context.Context, tables []BaselineTable, baselinesRoot, region string) error {
	if baselinesRoot == "" || len(tables) == 0 {
		return nil
	}
	kept, err := baseline.KeptTables(ctx, baselinesRoot, region)
	if err != nil {
		return fmt.Errorf("list the kept rows under %s: %w", baselinesRoot, err)
	}
	for i := range tables {
		t := &tables[i]
		if pk := kept[t.Schema+"/"+t.Table]; len(pk) > 0 {
			t.KeptGlob = baseline.KeptGlob(baselinesRoot, t.Schema, t.Table)
			t.KeptPK = pk
			if !strings.HasPrefix(baselinesRoot, "s3://") {
				if _, t.KeptColumns, err = baseline.KeptFilesOf(baselinesRoot, t.Schema, t.Table); err != nil {
					return fmt.Errorf("read the kept rows of %s.%s: %w", t.Schema, t.Table, err)
				}
			}
		}
	}
	return nil
}

// MarkKeptFiles is MarkKeptRows for a statement that runs now, over a local
// snapshots root whose kept rows are being written meanwhile: each table is
// read from the files that stand at this moment, by name, so a file being
// replaced is not read beside the one that replaces it. A table with no kept
// row gets its macro too (KeptNone): the root keeps deleted rows, and none
// was deleted from it. The caller knows the root keeps them
// (baseline.ReadKeptCoverage).
func MarkKeptFiles(ctx context.Context, tables []BaselineTable, baselinesRoot string) error {
	kept, err := baseline.KeptTables(ctx, baselinesRoot, "")
	if err != nil {
		return fmt.Errorf("list the kept rows under %s: %w", baselinesRoot, err)
	}
	for i := range tables {
		t := &tables[i]
		pk := kept[t.Schema+"/"+t.Table]
		if len(pk) == 0 {
			t.KeptNone = true
			continue
		}
		t.KeptPK = pk
		if t.KeptFiles, t.KeptColumns, err = baseline.KeptFilesOf(baselinesRoot, t.Schema, t.Table); err != nil {
			return fmt.Errorf("read the kept rows of %s.%s: %w", t.Schema, t.Table, err)
		}
		t.KeptNone = len(t.KeptFiles) == 0
	}
	return nil
}

// hasSince reports whether the table gets a macro, but for what
// sinceMacroSkip finds.
func (t BaselineTable) hasSince() bool { return t.KeptGlob != "" || len(t.KeptFiles) > 0 || t.KeptNone }

// SinceMacroRefusal says why the table view names has no macro, "" when it
// has one. It is what the generated text says in a comment.
func SinceMacroRefusal(in Input, view string, t BaselineTable) string {
	taken := map[string]bool{}
	for _, n := range in.ViewNames() {
		taken[strings.ToLower(n.Schema+"."+n.View)] = true
	}
	return sinceMacroSkip(t, taken, view+SinceMacroSuffix)
}

// sinceMacroSkip says why a table with kept rows gets no macro, "" when it
// gets one.
func sinceMacroSkip(t BaselineTable, taken map[string]bool, name string) string {
	switch {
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
	files := sqlString(t.KeptGlob)
	if len(t.KeptFiles) > 0 {
		lits := make([]string, len(t.KeptFiles))
		for i, f := range t.KeptFiles {
			lits[i] = sqlString(FileGlob(f))
		}
		files = "[" + strings.Join(lits, ", ") + "]"
	}
	src := fmt.Sprintf("FROM read_parquet(%s, union_by_name = true)", files)
	// A PostgreSQL table's kept rows are all text, whatever its file stores.
	t.PGStored, t.pgTry = nil, true
	if t.KeptColumns != nil {
		t = t.onlyKeptColumns()
	}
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

// onlyKeptColumns is t without the columns no kept row has, so that naming
// one does not stop the macro. UNION ALL BY NAME gives those rows a NULL
// there: they were deleted before the column existed.
func (t BaselineTable) onlyKeptColumns() BaselineTable {
	in := func(name string) bool { return t.KeptColumns[strings.ToLower(name)] }
	names := func(list []string) []string {
		var out []string
		for _, n := range list {
			if in(n) {
				out = append(out, n)
			}
		}
		return out
	}
	var decimals []DecimalColumn
	for _, d := range t.Decimals {
		if in(d.Name) {
			decimals = append(decimals, d)
		}
	}
	var casts []baseline.PGCast
	for _, c := range t.PGCasts {
		if in(c.Name) {
			casts = append(casts, c)
		}
	}
	t.PGCasts = casts
	t.Columns, t.Datetimes, t.BinaryText, t.Decimals = names(t.Columns), names(t.Datetimes), names(t.BinaryText), decimals
	return t
}

// writeSinceMacro writes the macro of one table after its view. ref is the
// view's qualified name, macroRef the macro's.
//
// A table with a tail (TableTail: what changed after the snapshot) is not
// read through its view, which applies the tail's deletes: a row deleted
// after the snapshot is among no kept rows yet, so it would be in neither.
// It is read in two parts (tailParts): the tail's live rows, then the
// snapshot's rows with no newer version there, the deleted ones among them.
func writeSinceMacro(b *strings.Builder, in Input, t BaselineTable, ref, macroRef string) {
	table := []string{ref}
	pk := t.KeptPK
	if t.Tail != nil && len(t.Tail.Paths) > 0 && !in.Follow.follows() {
		state, tail := in.tailParts(t)
		table = []string{"(" + tail + ")", "(" + state + ")"}
		if len(pk) == 0 {
			pk = t.Tail.PK
		}
	}
	// notIn leaves out the rows of alias whose key one of the parts has.
	notIn := func(alias string, parts []string) string {
		var match []string
		for _, k := range pk {
			match = append(match, fmt.Sprintf("c.%s IS NOT DISTINCT FROM %s.%s", quoteIdent(k), alias, quoteIdent(k)))
		}
		var out []string
		for _, p := range parts {
			out = append(out, fmt.Sprintf("NOT EXISTS (SELECT 1 FROM %s AS c WHERE %s)", p, strings.Join(match, " AND ")))
		}
		return strings.Join(out, "\n    AND ")
	}
	fmt.Fprintf(b, "CREATE OR REPLACE MACRO %s(since) AS TABLE\n", macroRef)
	if len(table) == 1 {
		fmt.Fprintf(b, "  SELECT * FROM %s", table[0])
	} else {
		fmt.Fprintf(b, "  SELECT * FROM %s\n  UNION ALL BY NAME\n  SELECT s.* FROM %s AS s\n  WHERE %s", table[0], table[1], notIn("s", table[:1]))
	}
	if t.KeptNone {
		b.WriteString(";\n")
		return
	}
	at := quoteIdent(baseline.KeptDeletedAtColumn)
	b.WriteString("\n  UNION ALL BY NAME\n")
	fmt.Fprintf(b, "  SELECT k.* EXCLUDE (%s) FROM (\n    %s\n  ) AS k\n", at, keptRowsBody(t))
	fmt.Fprintf(b, "  WHERE k.%s > epoch(CAST(since AS TIMESTAMPTZ))\n", at)
	fmt.Fprintf(b, "    AND %s;\n", notIn("k", table))
}

// writeSinceMacros writes the macros of every table of wanted that has kept
// rows, and the note above them.
func writeSinceMacros(b *strings.Builder, in Input, wanted []statePlan) {
	var with []statePlan
	taken := map[string]bool{}
	for _, p := range wanted {
		taken[strings.ToLower(p.table.Schema+"."+p.view)] = true
		if p.table.hasSince() {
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
		writeSinceMacro(b, in, t, in.stateRef(p), macroRef)
	}
	b.WriteString("\n")
}
