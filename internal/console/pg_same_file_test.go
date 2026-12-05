package console

import (
	"os"
	"path/filepath"
	"testing"
)

// pgSameFile is the file identity pgSameFloorStands compares: one file under two
// names is one, two files are two, and a name that is not a file is no file.
func TestPGSameFile(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.parquet")
	if err := os.WriteFile(a, []byte("rows"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "snap2", "a.parquet")
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(a, link); err != nil {
		t.Fatal(err)
	}
	copyOf := filepath.Join(dir, "copy.parquet")
	if err := os.WriteFile(copyOf, []byte("rows"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		a, b string
		want bool
	}{
		{"one file under two names", a, link, true},
		{"the same name", a, a, true},
		{"a copy with the same bytes", a, copyOf, false},
		{"a name with no file", a, filepath.Join(dir, "missing"), false},
		{"both missing", filepath.Join(dir, "x"), filepath.Join(dir, "x"), false},
		{"empty", "", "", false},
		{"a directory", dir, dir, false},
	} {
		if got := pgSameFile(c.a, c.b); got != c.want {
			t.Errorf("%s: pgSameFile = %v, want %v", c.name, got, c.want)
		}
	}
}
