package baseline

import (
	"slices"
	"testing"
)

// #3741: the columns the file holds as bytes are listed for read routing,
// the BIT ones apart as well; text, numbers and JSON are not.
func TestBinaryColumns(t *testing.T) {
	cols, err := ParseSchemaText("CREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `b` blob,\n" +
		"  `lb` longblob,\n" +
		"  `f` binary(4) DEFAULT NULL,\n" +
		"  `V` VARBINARY(20) DEFAULT NULL,\n" +
		"  `bt` bit(12) DEFAULT NULL,\n" +
		"  `one` bit DEFAULT NULL,\n" +
		"  `g` geometry DEFAULT NULL,\n" +
		"  `p` point NOT NULL,\n" +
		"  `name` varchar(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,\n" +
		"  `tx` text,\n" +
		"  `j` json DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`)\n" +
		") ENGINE=InnoDB;\n")
	if err != nil {
		t.Fatal(err)
	}
	binary, bit := BinaryColumns(cols)
	if want := []string{"b", "lb", "f", "V", "bt", "one", "g", "p"}; !slices.Equal(binary, want) {
		t.Errorf("binary = %q, want %q", binary, want)
	}
	if want := []string{"bt", "one"}; !slices.Equal(bit, want) {
		t.Errorf("bit = %q, want %q", bit, want)
	}
}
