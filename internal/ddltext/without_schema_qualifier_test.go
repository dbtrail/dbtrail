package ddltext

import "testing"

// TestWithoutSchemaQualifier pins #3545 for the CREATE TABLE a changes-only
// reconstruct writes as a table's schema file: the statement is the one the
// application ran, so it can say CREATE TABLE shop.t. Loaded into a scratch
// database, that creates the table in shop, the live database. Only the
// database part of the name goes; everything else is kept byte for byte, and a
// name this cannot rewrite cleanly is refused rather than kept.
func TestWithoutSchemaQualifier(t *testing.T) {
	for _, tc := range []struct {
		name, in, want string
		ok             bool
	}{
		{"unquoted", "CREATE TABLE shop.NewT (id int)", "CREATE TABLE NewT (id int)", true},
		{"backticked", "CREATE TABLE `shop`.`NewT` (id int)", "CREATE TABLE `NewT` (id int)", true},
		{"capitals", "create table `SHOP`.`NewT` (id int)", "create table `NewT` (id int)", true},
		{"dot inside the quoted database", "CREATE TABLE `sh.op`.`t` (id int)", "CREATE TABLE `t` (id int)", true},
		{"backtick inside the quoted database", "CREATE TABLE `sh``op`.`t` (id int)", "CREATE TABLE `t` (id int)", true},
		{"spaces around the dot", "CREATE TABLE `shop` . `t` (id int)", "CREATE TABLE `t` (id int)", true},
		{"line breaks", "CREATE\n  TABLE\n\tshop.t\n(id int)", "CREATE\n  TABLE\n\tt\n(id int)", true},
		{"double quotes (ANSI_QUOTES)", `CREATE TABLE "shop"."t" (id int)`, `CREATE TABLE "t" (id int)`, true},
		{"leading comment kept", "/* app */ CREATE TABLE shop.t (id int)", "/* app */ CREATE TABLE t (id int)", true},
		{"a qualified LIKE source is not the name", "CREATE TABLE shop.t LIKE other.u", "CREATE TABLE t LIKE other.u", true},
		{"a dot later in the text is not the name", "CREATE TABLE t (d decimal(5,2) DEFAULT 1.5, c varchar(9) DEFAULT 'a.b')",
			"CREATE TABLE t (d decimal(5,2) DEFAULT 1.5, c varchar(9) DEFAULT 'a.b')", true},

		// No database in the name: kept as it is.
		{"no database", "CREATE TABLE t (id int)", "CREATE TABLE t (id int)", true},
		{"a quoted name with a dot is one name", "CREATE TABLE `a.b` (id int)", "CREATE TABLE `a.b` (id int)", true},
		{"same name as its database", "CREATE TABLE `shop` (id int)", "CREATE TABLE `shop` (id int)", true},
		{"not a CREATE TABLE", "ALTER TABLE shop.t ADD c int", "ALTER TABLE shop.t ADD c int", true},
		{"empty", "", "", true},

		// A database in the name that cannot be taken out cleanly: refused.
		{"comment between TABLE and the name", "CREATE TABLE /* x */ shop.t (id int)", "", false},
		{"comment between the database and the dot", "CREATE TABLE shop /* x */ .t (id int)", "", false},
		{"three parts", "CREATE TABLE a.b.c (id int)", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := WithoutSchemaQualifier(tc.in)
			if ok != tc.ok || got != tc.want {
				t.Errorf("WithoutSchemaQualifier(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
			}
		})
	}
}
