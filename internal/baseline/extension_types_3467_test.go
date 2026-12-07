package baseline

import (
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
