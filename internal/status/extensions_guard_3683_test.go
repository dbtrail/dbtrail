package status

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestOnlyTheStatusCommandFillsExtensions (#3683): StatusData.Extensions
// describes the machine a command runs on, so only `bintrail status`
// (internal/cli/status.go) fills it. The console and the MCP status tool
// render StatusData too, from another machine than the one that would run
// the copy; a field filled there would describe the wrong host. This reads
// every non-test file of the module for an assignment to a field named
// Extensions or an Extensions key in a composite literal.
func TestOnlyTheStatusCommandFillsExtensions(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("module root not found at %s", root)
	}
	allowed := filepath.Join(root, "internal", "cli", "status.go")
	fset := token.NewFileSet()
	files, found := 0, 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == ".git" || n == "node_modules" || n == "testdata" || n == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return nil // not this guard's business
		}
		files++
		ast.Inspect(f, func(n ast.Node) bool {
			hit := false
			switch x := n.(type) {
			case *ast.AssignStmt:
				for _, l := range x.Lhs {
					if s, ok := l.(*ast.SelectorExpr); ok && s.Sel.Name == "Extensions" {
						hit = true
					}
				}
			case *ast.KeyValueExpr:
				if k, ok := x.Key.(*ast.Ident); ok && k.Name == "Extensions" {
					hit = true
				}
			}
			if hit {
				found++
				if path != allowed {
					t.Errorf("%s fills Extensions; only `bintrail status` may (it describes the machine the command runs on)", fset.Position(n.Pos()))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files < 500 || found != 1 {
		t.Fatalf("read %d files and found %d fillers; want the module and exactly the one in internal/cli/status.go", files, found)
	}
}
