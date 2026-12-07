package baseline

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The schema files mydumper 1.0.3 wrote from VillageSQL 8.4.11-0.0.8 in the
// #3467 measurement, verbatim, plus the shapes that must not be mistaken for
// an extension type.
const (
	vsqlItemsSchema = "/*!40101 SET NAMES utf8mb4*/;\n" +
		"/*!40014 SET FOREIGN_KEY_CHECKS=0*/;\n" +
		"CREATE TABLE `items` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `u` vsql_uuid.uuid DEFAULT NULL,\n" +
		"  `c` vsql_complex.COMPLEX DEFAULT NULL,\n" +
		"  `ip` vsql_network_address.INET DEFAULT NULL,\n" +
		"  `note` varchar(20) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;\n"
	vsqlUkeysSchema = "CREATE TABLE `ukeys` (\n" +
		"  `k` vsql_uuid.uuid NOT NULL,\n" +
		"  `v` int DEFAULT NULL,\n" +
		"  PRIMARY KEY (`k`)\n" +
		") ENGINE=InnoDB;\n"
	plainSchema = "CREATE TABLE `plain` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `a.b` int DEFAULT NULL,\n" +
		"  `e` enum('x.y','z') DEFAULT 'x.y',\n" +
		"  `d` decimal(10,2) DEFAULT '1.50',\n" +
		"  `u` uuid DEFAULT NULL,\n" +
		"  `s` varchar(10) DEFAULT 'a.b' COMMENT 'vsql_uuid.uuid',\n" +
		"  PRIMARY KEY (`id`),\n" +
		"  KEY `k` (`s`)\n" +
		") ENGINE=InnoDB;\n"
	quotedTypeSchema = "CREATE TABLE `q` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `u` `vsql_uuid`.`uuid`,\n" +
		"  PRIMARY KEY (`id`)\n" +
		");\n"
)

func writeSchema(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestExtensionColumnsInSchema_3467(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name, body string
		want       string
	}{
		{"shop.items-schema.sql", vsqlItemsSchema, "u vsql_uuid.uuid, c vsql_complex.COMPLEX, ip vsql_network_address.INET"},
		{"shop.ukeys-schema.sql", vsqlUkeysSchema, "k vsql_uuid.uuid"},
		{"shop.plain-schema.sql", plainSchema, ""},
		{"shop.q-schema.sql", quotedTypeSchema, "u vsql_uuid.uuid"},
	} {
		cols, err := extensionColumnsInSchema(writeSchema(t, dir, tc.name, tc.body))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var got []string
		for _, c := range cols {
			got = append(got, c.Name+" "+c.Type)
		}
		if strings.Join(got, ", ") != tc.want {
			t.Errorf("%s: extension columns = %q, want %q", tc.name, strings.Join(got, ", "), tc.want)
		}
	}
}

func TestLeaveOutExtensionTyped_3467(t *testing.T) {
	dir := t.TempDir()
	tables := []TableFiles{
		{Database: "shop", Table: "items", SchemaFile: writeSchema(t, dir, "shop.items-schema.sql", vsqlItemsSchema)},
		{Database: "shop", Table: "plain", SchemaFile: writeSchema(t, dir, "shop.plain-schema.sql", plainSchema)},
		{Database: "shop", Table: "ukeys", SchemaFile: writeSchema(t, dir, "shop.ukeys-schema.sql", vsqlUkeysSchema)},
		// Unreadable: kept, so the conversion reports its own error for it.
		{Database: "shop", Table: "gone", SchemaFile: filepath.Join(dir, "missing-schema.sql")},
	}
	kept, left := leaveOutExtensionTyped(tables)
	if len(kept) != 2 || kept[0].Table != "plain" || kept[1].Table != "gone" {
		t.Errorf("kept = %+v, want plain and gone", kept)
	}
	if len(left) != 2 {
		t.Fatalf("left out = %+v, want items and ukeys", left)
	}
	if l := left[0]; l.Table != "shop.items" || l.Schema != "shop" || l.Name != "items" ||
		!strings.Contains(l.Reason, "u vsql_uuid.uuid, c vsql_complex.COMPLEX, ip vsql_network_address.INET") {
		t.Errorf("items left out as %+v", l)
	}
	if l := left[1]; l.Name != "ukeys" || !strings.Contains(l.Reason, "k vsql_uuid.uuid") {
		t.Errorf("ukeys left out as %+v", l)
	}
}

// The wiring: Run leaves the table out of the published snapshot, reports it
// with its reason in TablesLeftOut, and still publishes the other tables. A
// dump holding only such tables is refused with the reason, not "no tables".
func TestRun_leavesOutExtensionTypedTables_3467(t *testing.T) {
	inputDir, outputDir := t.TempDir(), t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(inputDir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("metadata", sampleMetadata)
	write("shop.orders-schema.sql", sampleSchema)
	write("shop.orders.00000.sql", "INSERT INTO `orders` VALUES(1,10,'9.99','note','2025-01-01 00:00:00','2025-01-15');\n")
	write("shop.items-schema.sql", vsqlItemsSchema)
	write("shop.items.00000.sql", "INSERT INTO `items` VALUES(1,_binary \"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\",_binary \"(1.5,-2)\",_binary \"192.168.1.10\",\"one\");\n")

	stats, err := Run(context.Background(), Config{InputDir: inputDir, OutputDir: outputDir, Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.TablesProcessed != 1 {
		t.Errorf("TablesProcessed = %d, want 1 (orders)", stats.TablesProcessed)
	}
	if len(stats.TablesLeftOut) != 1 || stats.TablesLeftOut[0].Name != "items" ||
		!strings.Contains(stats.TablesLeftOut[0].Reason, "u vsql_uuid.uuid") {
		t.Errorf("TablesLeftOut = %+v, want shop.items with its columns", stats.TablesLeftOut)
	}
	var files []string
	_ = filepath.Walk(outputDir, func(p string, info os.FileInfo, err error) error {
		if err == nil && filepath.Ext(p) == ".parquet" {
			files = append(files, filepath.Base(p))
		}
		return nil
	})
	if len(files) != 1 || files[0] != "orders.parquet" {
		t.Errorf("published files = %v, want only orders.parquet", files)
	}

	only := t.TempDir()
	if err := os.WriteFile(filepath.Join(only, "metadata"), []byte(sampleMetadata), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(only, "shop.ukeys-schema.sql"), []byte(vsqlUkeysSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(only, "shop.ukeys.00000.sql"), []byte("INSERT INTO `ukeys` VALUES(_binary \"11111111-2222-3333-4444-555555555555\",1);\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = Run(context.Background(), Config{InputDir: only, OutputDir: t.TempDir(), Compression: "none", RowGroupSize: 100})
	if err == nil || !strings.Contains(err.Error(), "k vsql_uuid.uuid") {
		t.Errorf("a dump of only such tables = %v, want a refusal naming the column", err)
	}
}
