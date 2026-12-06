package reconstruct

import (
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// schemaFilesMyloaderCannotRead returns the tables of a mydumper folder
// (as "<db>.<table>", sorted) whose schema file holds no CREATE TABLE
// myloader can read. Those are the changes-only tables written with an
// explanatory comment instead of a definition, and changes-only schema files
// an earlier version wrote into the same folder (the recorded statement as it
// was, which myloader does not take for a CREATE TABLE).
//
// What myloader 1.0.3 does with such a table (#3545): it creates nothing and
// loads the data file into the table of that name that is already there,
// with or without -o. A schema file that opens with anything other than
// baseline.ChangesOnlySchemaPrefix comes from a snapshot (mydumper's own
// text) and is readable.
func schemaFilesMyloaderCannotRead(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		name := e.Name()
		table, ok := strings.CutSuffix(name, "-schema.sql")
		if !ok || e.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(string(b), baseline.ChangesOnlySchemaPrefix) {
			continue
		}
		if !changesOnlySchemaReadable(string(b)) {
			out = append(out, table)
		}
	}
	sort.Strings(out)
	return out, nil
}

// changesOnlySchemaReadable says whether a changes-only schema file holds a
// definition in the shape myloader reads: after mydumperSchemaPreamble, a
// statement that starts with CREATE TABLE and a backticked name and ends the
// file with ";" at the end of a line.
func changesOnlySchemaReadable(content string) bool {
	return strings.Contains(content, mydumperSchemaPreamble+"CREATE TABLE `") &&
		strings.HasSuffix(content, ";\n")
}
