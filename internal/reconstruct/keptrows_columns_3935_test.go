package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// stageChanged3935 stages a window that also changed the table's columns.
func stageChanged3935(t *testing.T, root, snapshot, create string, renamed *renamedColumnsPlan, added *addedColumnsPlan, page []query.ResultRow) {
	t.Helper()
	sink := newKeptSink(baseline.KeptStagingDir(root, snapshot), "mydb", "orders", create, []metadata.ColumnMeta{{Name: "id"}})
	sink.renamed, sink.added = renamed, added
	for i := range page {
		if err := sink.add(&page[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.close(); err != nil {
		t.Fatal(err)
	}
}

func keptRows3935(t *testing.T, root, columns string) string {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var got string
	if err := db.QueryRow(fmt.Sprintf("SELECT string_agg(concat_ws('/', %s), ' ' ORDER BY id) FROM read_parquet('%s', union_by_name = true)",
		columns, baseline.KeptGlob(root, "mydb", "orders"))).Scan(&got); err != nil {
		t.Fatal(err)
	}
	return got
}

// A row deleted after its table got a column keeps the value it had there;
// one deleted before has none.
func TestKeptRows_columnAddedInTheWindow_3935(t *testing.T) {
	root := t.TempDir()
	const create = "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `v` varchar(20) DEFAULT NULL,\n  `n` int DEFAULT '7',\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"
	after := deleteEvent3935(2, 2, 2, "b")
	after.RowBefore["n"] = float64(9)
	added := &addedColumnsPlan{Columns: []addedColumn{{Name: "n", Fill: float64(7)}}}
	stageChanged3935(t, root, "2026-01-01T00-00-00Z", create, nil, added, []query.ResultRow{deleteEvent3935(1, 1, 1, "a"), after})
	if _, err := CommitKeptRows(context.Background(), root, "2026-01-01T00-00-00Z"); err != nil {
		t.Fatal(err)
	}
	if got := keptRows3935(t, root, "id, v, coalesce(n::VARCHAR, 'null')"); got != "1/a/null 2/b/9" {
		t.Fatalf("kept %q", got)
	}
}

// A rename reaches the rows kept before it, with a DELETE in its window or
// without one, and a commit that is run again changes nothing.
func TestKeptRows_columnRenamed_3935(t *testing.T) {
	const s1, s2 = "2026-01-01T00-00-00Z", "2026-01-01T00-05-00Z"
	const create = "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `w` varchar(20) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"
	renamed := &renamedColumnsPlan{Columns: []renamedColumn{{From: "v", To: "w"}}}
	for name, c := range map[string]struct {
		page []query.ResultRow
		want string
	}{
		"with a delete":        {[]query.ResultRow{deleteEvent3935(3, 9, 3, "c")}, "1/a 2/b 3/c"},
		"a key deleted again":  {[]query.ResultRow{deleteEvent3935(3, 9, 2, "z")}, "1/a 2/z"},
		"with no delete":       {nil, "1/a 2/b"},
		"every key once again": {[]query.ResultRow{deleteEvent3935(3, 9, 1, "x"), deleteEvent3935(4, 9, 2, "y")}, "1/x 2/y"},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			stage3935(t, root, s1, []query.ResultRow{deleteEvent3935(1, 1, 1, "a"), deleteEvent3935(2, 2, 2, "b")})
			for _, s := range []string{s1, s2, s2} {
				if s == s2 {
					stageChanged3935(t, root, s2, create, renamed, nil, c.page)
				}
				if _, err := CommitKeptRows(context.Background(), root, s); err != nil {
					t.Fatal(err)
				}
			}
			if got := keptRows3935(t, root, "id, w"); got != c.want {
				t.Fatalf("kept %q, want %q", got, c.want)
			}
			if _, err := os.Stat(baseline.KeptStagingDir(root, s2)); !os.IsNotExist(err) {
				t.Fatalf("the staging folder is still there: %v", err)
			}
		})
	}
	// A table that never kept a row gets no folder from a rename.
	root := t.TempDir()
	stageChanged3935(t, root, s2, create, renamed, nil, nil)
	if _, err := CommitKeptRows(context.Background(), root, s2); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(baseline.KeptTableDir(root, "mydb", "orders")); !os.IsNotExist(err) {
		t.Fatalf("a folder for a table with no kept rows: %v", err)
	}
}

func TestKeptFileSelect_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(t.TempDir(), "f.kept")
	if _, err := db.Exec("COPY (SELECT 1 AS id, 2 AS a, 3 AS b) TO '" + path + "' (FORMAT parquet)"); err != nil {
		t.Fatal(err)
	}
	for want, renames := range map[string][]renamedColumn{
		"*":                     {{From: "x", To: "y"}},
		`"id", "a" AS "c", "b"`: {{From: "a", To: "c"}},
		`"id", "a" AS "b"`:      {{From: "a", To: "b"}},
		`"id", "a" AS "d", "b"`: {{From: "A", To: "c"}, {From: "c", To: "d"}}, // one after the other
	} {
		if got, err := keptFileSelect(context.Background(), db, path, renames, nil); err != nil || got != want {
			t.Errorf("%v: %s (%v), want %s", renames, got, err, want)
		}
	}
	got, err := keptFileSelect(context.Background(), db, path, []renamedColumn{{From: "a", To: "c"}}, map[string]string{"id": "INTEGER", "c": "VARCHAR", "b": "BIGINT"})
	if want := `"id", TRY_CAST("a" AS VARCHAR) AS "c", TRY_CAST("b" AS BIGINT) AS "b"`; err != nil || got != want {
		t.Errorf("types: %s (%v), want %s", got, err, want)
	}
}

// Rows read from the history fill what is missing and change nothing that was
// kept: a row kept before wins over the history's image of the same delete or
// of an earlier one, and the window's own row wins over both.
func TestKeptRows_historyYields_3935(t *testing.T) {
	const s1, s2 = "2026-01-01T00-00-00Z", "2026-01-01T00-05-00Z"
	root := t.TempDir()
	stage3935(t, root, s1, []query.ResultRow{deleteEvent3935(1, 10, 1, "kept"), deleteEvent3935(2, 10, 2, "kept"), deleteEvent3935(3, 10, 3, "kept")})
	if _, err := CommitKeptRows(context.Background(), root, s1); err != nil {
		t.Fatal(err)
	}
	sink := newKeptSink(baseline.KeptStagingDir(root, s2), "mydb", "orders", keptCreate3935, []metadata.ColumnMeta{{Name: "id"}})
	add := func(evs ...query.ResultRow) {
		for i := range evs {
			if err := sink.add(&evs[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	sink.seq = keptHistorySeq
	add(deleteEvent3935(1, 10, 1, "same delete"), deleteEvent3935(1, 5, 2, "older delete"), deleteEvent3935(4, 20, 3, "later delete"),
		deleteEvent3935(5, 20, 4, "missing"), deleteEvent3935(6, 20, 5, "history"))
	sink.seq = 0
	add(deleteEvent3935(6, 20, 5, "window"))
	if err := sink.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := CommitKeptRows(context.Background(), root, s2); err != nil {
		t.Fatal(err)
	}
	if got, want := keptRows3935(t, root, "id, v"), "1/kept 2/kept 3/later delete 4/missing 5/window"; got != want {
		t.Fatalf("kept %q, want %q", got, want)
	}
}

// A row read from the history can be from before, between or after the renames.
func TestRenameKeptColumns_3935(t *testing.T) {
	renames := []renamedColumn{{From: "A", To: "b"}, {From: "b", To: "c"}}
	for _, name := range []string{"a", "b", "c"} {
		row := map[string]any{"id": 1, name: "x"}
		renameKeptColumns(row, renames)
		if len(row) != 2 || row["c"] != "x" {
			t.Errorf("from %s: %v", name, row)
		}
	}
}
