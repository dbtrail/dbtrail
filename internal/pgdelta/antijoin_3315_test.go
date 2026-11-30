package pgdelta

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// The rows a .pgdead takes away from its base are taken away as a join of
// the dead row numbers against the base's (#3315): the same rows from a
// base of text and from one that stores columns typed, whatever the dead
// file names, and with a plan the engine keeps when a filter reaches the
// read of a typed base. The form this replaced, NOT EXISTS, was planned
// over a typed base as a grouping of every row number of the base before
// the join (a DELIM join), which made a report over a typed base with a
// pair beside it slower than over the same rows as text.

const antiRows = 1030

// writeAntiBase writes a base of antiRows rows, keys "k0".."k1029", in row
// groups of 100, v the row's number (NULL for every 13th), as text or with v
// stored typed.
func writeAntiBase(t *testing.T, path string, typed bool) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	var w interface {
		WriteRow([]string, []bool) error
		Close() error
	}
	var err error
	cfg := baseline.WriterConfig{Compression: "none", RowGroupSize: 100}
	if typed {
		w, err = baseline.NewPGWriter(path, []string{"id", "v"}, map[string]string{"v": "INTEGER"}, cfg)
	} else {
		w, err = baseline.NewWriter(path, []baseline.Column{{Name: "id", RawText: true}, {Name: "v", RawText: true}}, cfg)
	}
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < antiRows; i++ {
		if err := w.WriteRow([]string{"k" + strconv.Itoa(i), strconv.Itoa(i)}, []bool{false, i%13 == 0}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// antiIDs is the ids a statement reads, with v as text, sorted.
func antiIDs(t *testing.T, q string) []string {
	t.Helper()
	rows, err := duck(t).Query("SELECT CAST(id AS VARCHAR) || '=' || coalesce(CAST(v AS VARCHAR), 'NULL') FROM (" + q + ")")
	if err != nil {
		t.Fatalf("%v\n%s", err, q)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

func antiWant(dead []int64) []string {
	gone := map[int64]bool{}
	for _, p := range dead {
		gone[p] = true
	}
	var out []string
	for i := 0; i < antiRows; i++ {
		if gone[int64(i)] {
			continue
		}
		v := strconv.Itoa(i)
		if i%13 == 0 {
			v = "NULL"
		}
		out = append(out, "k"+strconv.Itoa(i)+"="+v)
	}
	sort.Strings(out)
	return out
}

func TestDeadRowsAreTakenAway(t *testing.T) {
	for name, dead := range map[string][]int64{
		"empty":            {},
		"first row":        {0},
		"last row":         {antiRows - 1},
		"row group edges":  {99, 100, 199, 200, 999, 1000},
		"held twice":       {7, 7, 7, 512, 512},
		"past the end":     {antiRows, antiRows + 5, 1 << 40},
		"a NULL value row": {13, 26},
		"many":             {0, 1, 2, 3, 500, 501, 1028, 1029},
	} {
		t.Run(name, func(t *testing.T) {
			want := antiWant(dead)
			for _, typed := range []bool{false, true} {
				dir := t.TempDir()
				base := filepath.Join(dir, "2026-04-30T03-00-00Z", "public", "t.parquet")
				writeAntiBase(t, base, typed)
				deadPath, _, err := Paths(base, 0)
				if err != nil {
					t.Fatal(err)
				}
				if err := writeDead(deadPath, dead, nil); err != nil {
					t.Fatal(err)
				}
				if got := antiIDs(t, StateSQL(base, []string{deadPath}, nil)); !reflect.DeepEqual(got, want) {
					t.Errorf("typed %v, pinned: %d rows, want %d\n%v", typed, len(got), len(want), diffIDs(got, want))
				}
				if got := antiIDs(t, TextStateSQL(base, []string{deadPath}, nil)); !reflect.DeepEqual(got, want) {
					t.Errorf("typed %v, as text: %d rows, want %d", typed, len(got), len(want))
				}
				deadGlob, rowsGlob := FollowGlobs(base)
				follow := FollowStateSQL("'"+GlobLiteral(base)+"'", "'"+deadGlob+"'", "'"+rowsGlob+"'", base)
				if got := antiIDs(t, follow); !reflect.DeepEqual(got, want) {
					t.Errorf("typed %v, following: %d rows, want %d", typed, len(got), len(want))
				}
			}
		})
	}
}

func diffIDs(got, want []string) string {
	in := map[string]int{}
	for _, s := range got {
		in[s]++
	}
	for _, s := range want {
		in[s]--
	}
	var out []string
	for s, n := range in {
		if n != 0 {
			out = append(out, fmt.Sprintf("%s:%+d", s, n))
		}
	}
	sort.Strings(out)
	return strings.Join(out, " ")
}

// A filter on a typed column of the base reaches its read, and the dead
// rows are still taken away by a join of the dead row numbers: the plan
// holds no grouping of the base's row numbers (a DELIM join).
func TestDeadRowsPlanOverATypedBase(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "2026-04-30T03-00-00Z", "public", "t.parquet")
	writeAntiBase(t, base, true)
	deadPath, _, err := Paths(base, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeDead(deadPath, []int64{1, 2, 3}, nil); err != nil {
		t.Fatal(err)
	}
	// The pinned read only: a following read gives every column as text,
	// no filter reaches the base, and either form is planned as a join.
	for name, q := range map[string]string{
		"pinned": "SELECT sum(v) FROM (" + StateSQL(base, []string{deadPath}, nil) + ") WHERE v BETWEEN 1 AND 500",
	} {
		rows, err := duck(t).QueryContext(context.Background(), "EXPLAIN "+q)
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var k, p string
			if err := rows.Scan(&k, &p); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(p)
		}
		rows.Close()
		if strings.Contains(plan.String(), "DELIM") {
			t.Errorf("%s: the dead rows are taken away through a grouping of the base's rows:\n%s", name, plan.String())
		}
		if !strings.Contains(plan.String(), "ANTI") {
			t.Errorf("%s: no anti join in the plan:\n%s", name, plan.String())
		}
	}
}

// A pair's .pgdead and .pgnew together, over a base of text and a typed
// one: a deleted key gone, an updated key once with its new value, a new key
// there, through the pinned, the text and the following reads.
func TestDeadRowsWithNewRows(t *testing.T) {
	ctx := context.Background()
	want := antiWant([]int64{5, 10})
	want = append(want, "k10=999", "k2000=NULL")
	sort.Strings(want)
	for _, typed := range []bool{false, true} {
		base := filepath.Join(t.TempDir(), "2026-04-30T03-00-00Z", "public", "t.parquet")
		writeAntiBase(t, base, typed)
		keys := []string{KeyOf([]string{"k10"}), KeyOf([]string{"k2000"}), KeyOf([]string{"k5"})}
		at, err := BasePositionsOf(ctx, duck(t), base, []string{"id"}, keys)
		if err != nil {
			t.Fatal(err)
		}
		dead, rows, _, err := WritePair(PairInput{BasePath: base, Seq: 0, Base: "b", Run: "r0", Columns: []string{"id", "v"}, KeyColumns: []string{"id"}, Positions: at,
			Changes: func(yield func(Change) error) error {
				for _, c := range []Change{
					{Key: keys[0], Values: []string{"k10", "999"}, Nulls: []bool{false, false}},
					{Key: keys[1], Values: []string{"k2000", ""}, Nulls: []bool{false, true}},
					{Key: keys[2], Delete: true},
				} {
					if err := yield(c); err != nil {
						return err
					}
				}
				return nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		newReplace := ""
		if typed {
			newReplace = `CAST("v" AS INTEGER) AS "v"`
		}
		deadGlob, rowsGlob := FollowGlobs(base)
		for name, q := range map[string]string{
			"pinned":    StateSQLTyped(base, []string{dead}, []string{rows}, newReplace),
			"as text":   TextStateSQL(base, []string{dead}, []string{rows}),
			"following": FollowStateSQL("'"+GlobLiteral(base)+"'", "'"+deadGlob+"'", "'"+rowsGlob+"'", base),
		} {
			if got := antiIDs(t, q); !reflect.DeepEqual(got, want) {
				t.Errorf("typed %v, %s: %v", typed, name, diffIDs(got, want))
			}
		}
	}
}
