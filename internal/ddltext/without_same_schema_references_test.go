package ddltext

import "testing"

// TestWithoutSameSchemaReferences pins the second half of #3545: a recorded
// CREATE TABLE can say REFERENCES shop.customers(id). Loaded into a scratch
// database as it is, the copy gets a foreign key to the LIVE shop.customers,
// and from then on the live table refuses a DELETE or UPDATE of a referenced
// row (1451) and an ALTER of the referenced column (3780) for as long as the
// copy exists. The database part of a REFERENCES to the table's own database
// goes; a REFERENCES to another database, or one this cannot read, is refused.
func TestWithoutSameSchemaReferences(t *testing.T) {
	for _, tc := range []struct {
		name, in, want string
		ok             bool
		schema         string // "" is shop
	}{
		{"table constraint", "CREATE TABLE newt (cid INT, FOREIGN KEY (cid) REFERENCES shop.customers(id))",
			"CREATE TABLE newt (cid INT, FOREIGN KEY (cid) REFERENCES customers(id))", true},
		{"backticked", "CREATE TABLE `newt` (`cid` INT, CONSTRAINT `f` FOREIGN KEY (`cid`) REFERENCES `shop`.`customers` (`id`))",
			"CREATE TABLE `newt` (`cid` INT, CONSTRAINT `f` FOREIGN KEY (`cid`) REFERENCES `customers` (`id`))", true},
		{"lower case and spaces around the dot", "create table t (cid int, foreign key (cid) references `shop` . customers (id))",
			"create table t (cid int, foreign key (cid) references customers (id))", true},
		{"inline column reference", "CREATE TABLE t (cid INT REFERENCES shop.c(id))", "CREATE TABLE t (cid INT REFERENCES c(id))", true},
		{"two of them", "CREATE TABLE t (a INT, b INT, FOREIGN KEY (a) REFERENCES shop.x(id),\n FOREIGN KEY (b) REFERENCES `shop`.y(id))",
			"CREATE TABLE t (a INT, b INT, FOREIGN KEY (a) REFERENCES x(id),\n FOREIGN KEY (b) REFERENCES y(id))", true},
		{"a dot inside the quoted database", "CREATE TABLE t (c INT, FOREIGN KEY (c) REFERENCES `sh.op`.p(id))", "CREATE TABLE t (c INT, FOREIGN KEY (c) REFERENCES p(id))", true, "sh.op"},
		{"unqualified is kept", "CREATE TABLE t (c INT, FOREIGN KEY (c) REFERENCES p(id))", "CREATE TABLE t (c INT, FOREIGN KEY (c) REFERENCES p(id))", true},
		{"no reference", "CREATE TABLE t (id INT)", "CREATE TABLE t (id INT)", true},
		{"in a string it is no reference", "CREATE TABLE t (n VARCHAR(40) DEFAULT 'REFERENCES other.x(id)')",
			"CREATE TABLE t (n VARCHAR(40) DEFAULT 'REFERENCES other.x(id)')", true},
		{"in a comment it is no reference", "CREATE TABLE t (id INT) /* REFERENCES other.x(id) */ -- REFERENCES other.y\n",
			"CREATE TABLE t (id INT) /* REFERENCES other.x(id) */ -- REFERENCES other.y\n", true},
		{"a column named references", "CREATE TABLE t (`references` INT, c INT REFERENCES shop.p(id))",
			"CREATE TABLE t (`references` INT, c INT REFERENCES p(id))", true},

		// Refused: the copy would point at a live table of another database,
		// or the name cannot be read.
		{"another database", "CREATE TABLE newt (cid INT, FOREIGN KEY (cid) REFERENCES billing.accounts(id))", "", false},
		{"same name in other capitals is another database", "CREATE TABLE t (c INT REFERENCES SHOP.p(id))", "", false},
		{"one of two elsewhere", "CREATE TABLE t (a INT REFERENCES shop.x(id), b INT REFERENCES billing.y(id))", "", false},
		{"comment before the name", "CREATE TABLE t (c INT REFERENCES /* x */ shop.p(id))", "", false},
		{"inside an executable comment", "CREATE TABLE t (c INT /*!50100 REFERENCES billing.p(id) */)", "", false},
		{"unclosed comment", "CREATE TABLE t (c INT) /* REFERENCES", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := tc.schema
			if schema == "" {
				schema = "shop"
			}
			got, ok := WithoutSameSchemaReferences(tc.in, schema)
			if ok != tc.ok || got != tc.want {
				t.Errorf("WithoutSameSchemaReferences(%q, %q) = %q, %v; want %q, %v", tc.in, schema, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestSplitCreateTable: the name and the text after it, for the schema file a
// loader reads (#3545). Comments before CREATE go; a name with a database
// part, an executable comment before the name or another statement is refused.
func TestSplitCreateTable(t *testing.T) {
	for _, tc := range []struct {
		name, in, table, rest string
		ok                    bool
	}{
		{"plain", "CREATE TABLE newt (id INT)", "newt", " (id INT)", true},
		{"backticked with a backtick inside", "CREATE TABLE `ne``wt`(id INT)", "ne`wt", "(id INT)", true},
		{"leading comments dropped", "/* app */ -- x\nCREATE TABLE t (id INT);", "t", " (id INT);", true},
		{"capitals kept", "create table NewT (id INT)", "NewT", " (id INT)", true},
		{"database part", "CREATE TABLE shop.t (id INT)", "", "", false},
		{"executable comment before the name", "/*!40000 x */ CREATE TABLE t (id INT)", "", "", false},
		{"not a CREATE TABLE", "ALTER TABLE t ADD c INT", "", "", false},
		{"empty", "", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table, rest, ok := SplitCreateTable(tc.in)
			if ok != tc.ok || table != tc.table || rest != tc.rest {
				t.Errorf("SplitCreateTable(%q) = %q, %q, %v; want %q, %q, %v", tc.in, table, rest, ok, tc.table, tc.rest, tc.ok)
			}
		})
	}
}
