package reconstruct

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// TestSchemaFileCreate pins the shape myloader 1.0.3 reads a CREATE TABLE in
// (#3545): the name between backticks, "(" after it, and ";" ending the last
// line. Measured: without the backticks myloader reads the name as (null),
// cannot drop it under -o and loads the rows into the table that is there.
func TestSchemaFileCreate(t *testing.T) {
	for _, tc := range []struct {
		name, in, table, want string
		ok                    bool
	}{
		{"unquoted", "CREATE TABLE newt (id INT PRIMARY KEY)", "newt", "CREATE TABLE `newt` (id INT PRIMARY KEY);\n", true},
		{"trailing semicolon and spaces", "CREATE TABLE newt (id INT) ENGINE=InnoDB ; \n", "newt", "CREATE TABLE `newt` (id INT) ENGINE=InnoDB;\n", true},
		{"backticked, capitals", "create table `NewT`(id INT)", "NewT", "CREATE TABLE `NewT`(id INT);\n", true},
		{"backtick in the name", "CREATE TABLE `ne``wt` (id INT)", "ne`wt", "CREATE TABLE `ne``wt` (id INT);\n", true},
		{"leading comment dropped", "/* app */ CREATE TABLE t (id INT)", "t", "CREATE TABLE `t` (id INT);\n", true},
		{"comment at the end gets the semicolon its own line", "CREATE TABLE t (id INT) -- note", "t", "CREATE TABLE `t` (id INT) -- note\n;\n", true},
		{"several lines", "CREATE TABLE t (\n  id INT,\n  PRIMARY KEY (id)\n)", "t", "CREATE TABLE `t` (\n  id INT,\n  PRIMARY KEY (id)\n);\n", true},

		{"LIKE", "CREATE TABLE t LIKE other", "t", "", false},
		{"AS SELECT with no column list", "CREATE TABLE t AS SELECT 1 AS a", "t", "", false},
		{"a line ending in ; inside", "CREATE TABLE t (id INT COMMENT 'a;\n')", "t", "", false},
		{"another table's name", "CREATE TABLE u (id INT)", "t", "", false},
		{"a database part left", "CREATE TABLE shop.t (id INT)", "t", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := schemaFileCreate(tc.in, tc.table)
			if ok != tc.ok || got != tc.want {
				t.Errorf("schemaFileCreate(%q, %q) = %q, %v; want %q, %v", tc.in, tc.table, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestSchemaFilesMyloaderCannotRead: the tables whose schema file leaves
// myloader nothing to create, which makes the run write the metadata file as
// _METADATA so that myloader refuses the folder (#3545). A snapshot table (mydumper's
// own text) and a changes-only table in mydumper's shape are readable; a
// changes-only placeholder and an older version's changes-only file are not.
func TestSchemaFilesMyloaderCannotRead(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	marker := changesOnlyMarker("shop", "x")
	write("shop.customers-schema.sql", "/*!40101 SET NAMES utf8mb4*/;\nCREATE TABLE `customers` (\n  `id` int\n);\n")
	write("shop.customers.00000.sql", "INSERT INTO `customers` VALUES (1);\n")
	write("shop.newt-schema.sql", marker+"-- note\n"+mydumperSchemaPreamble+"CREATE TABLE `newt` (id INT);\n")
	write("shop.nodef-schema.sql", binlogOnlySchemaPlaceholder("shop", "nodef"))
	write("shop.refs-schema.sql", binlogOnlySchemaPlaceholderUnrewritable("shop", "refs", crossDatabaseReferenceForm))
	write("shop.old-schema.sql", marker+"CREATE TABLE old (id INT)")
	write("shop.db-schema-create.sql", "CREATE DATABASE `shop`;\n")
	write("metadata", "[config]\n")

	got, err := schemaFilesMyloaderCannotRead(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"shop.nodef", "shop.old", "shop.refs"}; !slices.Equal(got, want) {
		t.Errorf("schemaFilesMyloaderCannotRead = %v, want %v", got, want)
	}
	if !changesOnlySchemaReadable(marker + mydumperSchemaPreamble + "CREATE TABLE `t` (id INT);\n") {
		t.Error("the shape reconstruct writes is not taken as readable")
	}
}
