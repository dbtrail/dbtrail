package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// A key of a bigint then text: the bigint is stored as a number by this
// version, the text stays text.
var crossRel = baseline.PGRelation{OID: 33153, PrimaryKey: []string{"w", "k"}, Columns: []baseline.PGColumn{
	{Name: "w", TypeOID: 20, TypeMod: -1, Type: "bigint", NotNull: true, Ordinal: 1},
	{Name: "k", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 2},
	{Name: "v", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 3},
}}

var (
	crossCols = []string{"w", "k", "v"}
	crossKey  = pgKeyCheck{schema: "public", table: "orders", columns: []string{"w", "k"}}
)

const (
	// Past 2^53, where a float64 holds no longer every whole number: two
	// keys a float would read as one.
	crossBig1 = "9007199254740993"
	crossBig2 = "9007199254740995"
)

func crossFooter(t *testing.T) map[string]string {
	t.Helper()
	shape, err := crossRel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	md := foldFooter(t, nil)
	md[baseline.MetaKeyPGRelation] = shape
	return md
}

// crossPair writes pair seq beside base, the row each change replaces or
// deletes looked up by its key's text (pgdelta.BasePositionsOf), as an
// update looks it up; miss names keys whose lookup is dropped, the fault
// the check is for. It fails t unless every key the file holds is found.
func crossPair(t *testing.T, duck *sql.DB, base string, seq int, held map[string]bool, miss map[string]bool, changes ...dupChange) (dead, rows string) {
	t.Helper()
	keys := make([]string, 0, len(changes))
	for _, c := range changes {
		keys = append(keys, crossKeyOf(c))
	}
	at, err := pgdelta.BasePositionsOf(context.Background(), duck, base, crossKey.columns, keys)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if _, ok := at[k]; ok != held[k] {
			t.Fatalf("the lookup of key %q in %s found it %v, the file holds it %v", k, base, ok, held[k])
		}
	}
	for i, c := range changes {
		k := keys[i]
		changes[i].at = -1
		if pos, ok := at[k]; ok && !miss[k] {
			changes[i].at = pos
		}
		_ = c
	}
	return writeDupPair(t, base, seq, crossCols, crossKey.columns, changes...)
}

func crossKeyOf(c dupChange) string {
	if c.row == nil {
		return pgdelta.KeyOf(c.gone)
	}
	return pgdelta.KeyOf([]string{*c.row[0], *c.row[1]})
}

func crossRows(t *testing.T, duck *sql.DB, path string) []string {
	t.Helper()
	q := "SELECT " + baseline.PGTextSQL(quoteIdent("w")) + ", " + baseline.PGTextSQL(quoteIdent("k")) + ", " + baseline.PGTextSQL(quoteIdent("v")) +
		" FROM read_parquet(" + pgSQLLit(path) + ")"
	rows, err := duck.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var w, k string
		var v sql.NullString
		if err := rows.Scan(&w, &k, &v); err != nil {
			t.Fatal(err)
		}
		out = append(out, w+"‖"+k+"‖"+v.String)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// A chain that crosses the upgrade: a file of a version before this one
// (its key as text) with its pairs, then the file this version folds them
// into (its bigint key stored as a number) with pairs of its own. The check
// of #3362 runs on each chain, before a fold and on the slow path's
// starting file, and finds no fault in a whole chain, and the one in a
// chain whose pair missed its row; every key the file holds is found by its
// text, negative ones and ones past 2^53 included.
func TestPGChainKeyFaultsAcrossTheUpgrade(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	row := func(v ...string) dupRow {
		r := make(dupRow, len(v))
		for i := range v {
			r[i] = sp(v[i])
		}
		return r
	}
	base := []dupRow{
		row("-9223372036854775808", "a|b", "min"),
		row("-1", `x\y`, "negative"),
		row("0", "", "zero"),
		row(crossBig1, "a|b", "past 2^53"),
		row(crossBig1, "A|B", "past 2^53, other text"),
		row("9223372036854775807", "z", "max"),
	}
	held := map[string]bool{}
	for _, r := range base {
		held[pgdelta.KeyOf([]string{*r[0], *r[1]})] = true
	}
	k := func(w, s string) string { return pgdelta.KeyOf([]string{w, s}) }

	// The chain before the upgrade, on a file of text.
	oldChanges := func() []dupChange {
		return []dupChange{
			{row: row(crossBig1, "a|b", "changed")},
			{gone: []string{"-1", `x\y`}},
			{row: row(crossBig2, `new|\`, "inserted")},
		}
	}
	dir := t.TempDir()
	oldBase := filepath.Join(dir, "old", "public", "orders.parquet")
	writeDupBase(t, oldBase, crossCols, base...)
	d, r := crossPair(t, duck, oldBase, 0, held, nil, oldChanges()...)
	if err := pgChainKeyFaults(ctx, duck, oldBase, []string{d}, []string{r}, crossKey); err != nil {
		t.Fatalf("the chain on the old file: %v", err)
	}
	// The check each pair passes before it is continued, folded or carried
	// (#3371), with a footer of its own so its memory of sound chains
	// cannot answer for another.
	sound := func(base string, dead, rows []string, run string) *pgChainKeysError {
		return pgChainSound(ctx, duck, crossKey, base, dead, rows, map[string]string{pgdelta.MetaKeyBase: base, pgdelta.MetaKeyRun: run})
	}
	if fault := sound(oldBase, []string{d}, []string{r}, "old"); fault != nil {
		t.Fatalf("pgChainSound on the old chain: %v", fault)
	}
	path, done, err := materializePGBaseWithPair(ctx, oldBase, &pgPrevPair{dead: []string{d}, rows: []string{r}}, crossKey, duckdbutil.Tuning{}, t.TempDir(), nil)
	if err != nil || path == "" {
		t.Fatalf("the slow path's file from the old chain: %q, %v", path, err)
	}
	done()
	// The same chain whose pair missed the row it replaces.
	lostBase := filepath.Join(dir, "lost", "public", "orders.parquet")
	writeDupBase(t, lostBase, crossCols, base...)
	ld, lr := crossPair(t, duck, lostBase, 0, held, map[string]bool{k(crossBig1, "a|b"): true}, oldChanges()...)
	var dup *pgChainKeysError
	if err := pgChainKeyFaults(ctx, duck, lostBase, []string{ld}, []string{lr}, crossKey); !errors.As(err, &dup) || dup.twice != 1 {
		t.Fatalf("a pair of the old chain that missed its row: %v; want one key twice", err)
	}
	if fault := sound(lostBase, []string{ld}, []string{lr}, "old lost"); fault == nil || fault.twice != 1 {
		t.Fatalf("pgChainSound on the old chain that missed its row: %v; want one key twice", fault)
	}

	// The fold of the old chain, by this version: the bigint key is stored
	// as a number, under a list of version 3.
	foldedOld, total, err := pgFoldPairIntoFile(ctx, duck, oldBase, []string{d}, []string{r}, crossKey, filepath.Join(dir, "new", "public", "orders.parquet"), crossFooter(t))
	if err != nil || total != 6 {
		t.Fatalf("the fold of the old chain: %d rows, %v", total, err)
	}
	// Published under the table's own name, as an update publishes it.
	newBase := filepath.Join(dir, "published", "public", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(newBase), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := copyFile(foldedOld, newBase); err != nil {
		t.Fatal(err)
	}
	requireRereadable(t, "fold across the upgrade", newBase, `{"v":3,"columns":{"w":"BIGINT"},"key":["w"]}`)
	var typ string
	if err := duck.QueryRow("SELECT typeof(w) FROM read_parquet(" + pgSQLLit(newBase) + ") LIMIT 1").Scan(&typ); err != nil || typ != "BIGINT" {
		t.Fatalf("the folded file holds w as %s (%v)", typ, err)
	}
	held = map[string]bool{}
	for _, line := range crossRows(t, duck, newBase) {
		p := strings.Split(line, "‖")
		held[k(p[0], p[1])] = true
	}
	if len(held) != 6 || !held[k(crossBig2, `new|\`)] || held[k("-1", `x\y`)] {
		t.Fatalf("the folded file holds %v", held)
	}

	// The chain after the upgrade, on the file with the key as a number.
	newChanges := func() [][]dupChange {
		return [][]dupChange{
			{
				{row: row("-9223372036854775808", "a|b", "min changed")},
				{gone: []string{crossBig1, "A|B"}},
				{row: row("-5", "q", "inserted after")},
			},
			{
				{gone: []string{crossBig2, `new|\`}},
				{row: row(crossBig1, "a|b", "changed again")},
			},
		}
	}
	var dead, rows []string
	inserted := map[string]bool{}
	for seq, cs := range newChanges() {
		h := map[string]bool{}
		for key := range held {
			h[key] = true
		}
		dd, rr := crossPair(t, duck, newBase, seq, h, nil, cs...)
		dead, rows = append(dead, dd), append(rows, rr)
		for _, c := range cs {
			if c.row != nil && !held[crossKeyOf(c)] {
				inserted[crossKeyOf(c)] = true
			}
		}
	}
	if err := pgChainKeyFaults(ctx, duck, newBase, dead, rows, crossKey); err != nil {
		t.Fatalf("the chain on the new file: %v", err)
	}
	if fault := sound(newBase, dead, rows, "new"); fault != nil {
		t.Fatalf("pgChainSound on the new chain: %v", fault)
	}
	path, done, err = materializePGBaseWithPair(ctx, newBase, &pgPrevPair{dead: dead, rows: rows}, crossKey, duckdbutil.Tuning{}, t.TempDir(), nil)
	if err != nil || path == "" {
		t.Fatalf("the slow path's file from the new chain: %q, %v", path, err)
	}
	done()
	folded, total, err := pgFoldPairIntoFile(ctx, duck, newBase, dead, rows, crossKey, filepath.Join(dir, "next", "public", "orders.parquet"), crossFooter(t))
	if err != nil {
		t.Fatalf("the fold of the new chain: %v", err)
	}
	want := []string{
		"-5‖q‖inserted after",
		"-9223372036854775808‖a|b‖min changed",
		"0‖‖zero",
		crossBig1 + "‖a|b‖changed again",
		"9223372036854775807‖z‖max",
	}
	sort.Strings(want)
	if got := crossRows(t, duck, folded); total != int64(len(want)) || !reflect.DeepEqual(got, want) {
		t.Fatalf("the fold of the new chain: %d rows\n%s\nwant\n%s", total, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	requireRereadable(t, "second fold", folded, `{"v":3,"columns":{"w":"BIGINT"},"key":["w"]}`)

	// The same chain after the upgrade whose delete missed the row it
	// takes away: found, as a deleted key still there.
	lost2 := filepath.Join(dir, "lost2", "public", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(lost2), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := copyFile(newBase, lost2); err != nil {
		t.Fatal(err)
	}
	cs := newChanges()[0]
	ld, lr = crossPair(t, duck, lost2, 0, held, map[string]bool{k(crossBig1, "A|B"): true}, cs...)
	if err := pgChainKeyFaults(ctx, duck, lost2, []string{ld}, []string{lr}, crossKey); !errors.As(err, &dup) || dup.gone != 1 {
		t.Fatalf("a delete of the new chain that missed its row: %v; want one deleted key kept", err)
	}
	if fault := sound(lost2, []string{ld}, []string{lr}, "new lost"); fault == nil || fault.gone != 1 {
		t.Fatalf("pgChainSound on the new chain that missed its row: %v; want one deleted key kept", fault)
	}
	if p, _, err := materializePGBaseWithPair(ctx, lost2, &pgPrevPair{dead: []string{ld}, rows: []string{lr}}, crossKey, duckdbutil.Tuning{}, t.TempDir(), nil); !errors.As(err, &dup) || p != "" {
		t.Fatalf("the slow path's file from a faulty new chain: %q, %v; want the error", p, err)
	}
	if f, _, err := pgFoldPairIntoFile(ctx, duck, lost2, []string{ld}, []string{lr}, crossKey, filepath.Join(dir, "lost2next", "public", "orders.parquet"), crossFooter(t)); !errors.As(err, &dup) || f != "" {
		t.Fatalf("the fold of a faulty new chain: %q, %v; want the error", f, err)
	}
	_ = inserted
}
