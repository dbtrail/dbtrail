package reconstruct

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestMydumperWriter_dataFilesNameNoDatabase pins #3545: a data file never
// names the database, so a load into a scratch database (mysql scratch <
// file, myloader -B scratch) writes its rows there and not into the live
// table. With `shop`.`customers` in the INSERT, the schema file created the
// table in scratch and the rows went to shop.customers.
//
// Each case is a name shape that could leak the database back in: dots,
// backticks and capitals in either name, a table named like its schema, and a
// table rotated over several chunks (every chunk carries its own INSERT).
func TestMydumperWriter_dataFilesNameNoDatabase(t *testing.T) {
	cases := []struct {
		name, schema, table string
		wantPrefix          string
	}{
		{"plain", "shop", "customers", "INSERT INTO `customers` (`id`, `v`) VALUES\n"},
		{"capitals", "Shop", "Customers", "INSERT INTO `Customers` (`id`, `v`) VALUES\n"},
		{"dot in table", "shop", "cust.omers", "INSERT INTO `cust.omers` (`id`, `v`) VALUES\n"},
		{"backtick in both", "sh`op", "cu`st", "INSERT INTO `cu``st` (`id`, `v`) VALUES\n"},
		{"table named like its schema", "shop", "shop", "INSERT INTO `shop` (`id`, `v`) VALUES\n"},
		{"spaces", "my shop", "the customers", "INSERT INTO `the customers` (`id`, `v`) VALUES\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// A 1-byte chunk size rotates after every row: three chunk files.
			w, err := NewMydumperWriter(dir, tc.schema, tc.table, []string{"id", "v"}, 1)
			if err != nil {
				t.Fatalf("NewMydumperWriter: %v", err)
			}
			if err := w.WriteSchema("CREATE TABLE x (id INT PRIMARY KEY, v INT);\n"); err != nil {
				t.Fatalf("WriteSchema: %v", err)
			}
			for i := int64(1); i <= 3; i++ {
				if err := w.WriteRow([]any{i, i * 10}); err != nil {
					t.Fatalf("WriteRow: %v", err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			chunks := 0
			for _, name := range w.Files() {
				if strings.HasSuffix(name, "-schema.sql") {
					continue
				}
				chunks++
				// The file NAME still carries the database: myloader reads
				// it from there, and the restore over the original needs it.
				if !strings.HasPrefix(name, tc.schema+"."+tc.table+".") {
					t.Errorf("data file %q does not start with %q", name, tc.schema+"."+tc.table+".")
				}
				b, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				got := string(b)
				if !strings.HasPrefix(got, tc.wantPrefix) {
					t.Errorf("%s starts with %q, want %q", name, headLine3545(got), tc.wantPrefix)
				}
				if n := strings.Count(got, "INSERT INTO"); n != 1 {
					t.Errorf("%s has %d INSERT statements, want 1", name, n)
				}
				// No qualified name anywhere in the statement head.
				if head := headLine3545(got); strings.Contains(head, "`.`") {
					t.Errorf("%s names a database: %q", name, head)
				}
			}
			if chunks != 3 {
				t.Fatalf("got %d data files, want 3 (rotation): %v", chunks, w.Files())
			}
		})
	}
}

func headLine3545(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
