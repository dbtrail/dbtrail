package baseline

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A table with a column of a type a server extension defines (#3467) is left
// out of the snapshot. mydumper dumps such a value as text marked binary
// (`_binary "a0ee..."`), which reads back right, but capture leaves the table
// out (metadata.IsExtensionType), so an update would have nothing to lay over
// it: the table would sit in the copy, frozen at the read, or stop the update.
// Left out here, it is reported with the other tables the snapshot leaves out
// and the next update does not count it as a new table.

// extensionColumnsInSchema reads the columns of a mydumper schema file whose
// declared type is an extension type: the word after the column's name holds
// a dot (`u` vsql_uuid.uuid DEFAULT NULL). Read like parseSchemaFrom reads
// the column list: lines before the first key or the closing parenthesis.
func extensionColumnsInSchema(path string) ([]metadata.ExtensionColumn, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open schema file %s: %w", path, err)
	}
	defer f.Close()
	var out []metadata.ExtensionColumn
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 16<<20)
	inTable := false
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if !inTable {
			inTable = hasWordPrefix(strings.ToUpper(trimmed), "CREATE")
			continue
		}
		if strings.HasPrefix(trimmed, "PRIMARY") || strings.HasPrefix(trimmed, "UNIQUE") ||
			strings.HasPrefix(trimmed, "KEY") || strings.HasPrefix(trimmed, "CONSTRAINT") ||
			strings.HasPrefix(trimmed, ")") {
			break
		}
		name, rest, ok := readIdent(trimmed)
		if !ok {
			continue
		}
		rest = strings.TrimLeft(rest, " \t")
		end := strings.IndexAny(rest, " \t,(")
		if end < 0 {
			end = len(rest)
		}
		typ := strings.ReplaceAll(rest[:end], "`", "")
		if metadata.IsExtensionType(typ) {
			out = append(out, metadata.ExtensionColumn{Name: name, Type: typ})
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read schema file %s: %w", path, err)
	}
	return out, nil
}

// leaveOutExtensionTyped splits tables into those the snapshot keeps and
// those it leaves out for a column of an extension type. A schema file that
// cannot be read keeps its table: the conversion reads it again and reports
// the error there, where it always has.
func leaveOutExtensionTyped(tables []TableFiles) (kept []TableFiles, left []LeftOutTable) {
	kept = tables[:0:0]
	for _, t := range tables {
		cols, err := extensionColumnsInSchema(t.SchemaFile)
		if err != nil || len(cols) == 0 {
			kept = append(kept, t)
			continue
		}
		left = append(left, LeftOutTable{
			Table: t.Database + "." + t.Table,
			Reason: "it has a column of a type a server extension defines (" + metadata.DescribeExtensionColumns(cols) +
				"), which DBTrail does not capture or copy",
			Schema: t.Database,
			Name:   t.Table,
			ExtensionType: true,
		})
	}
	return kept, left
}
