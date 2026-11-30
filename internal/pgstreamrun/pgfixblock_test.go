package pgstreamrun

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// sqlLines are the lines of script between the here-document's opening
// line and its delimiter.
func sqlLines(t *testing.T, script string) []string {
	t.Helper()
	var out []string
	in := false
	for _, l := range strings.Split(script, "\n") {
		switch {
		case strings.HasSuffix(l, "<<'"+fixDelimiter+"'"):
			in = true
		case l == fixDelimiter:
			in = false
		case in:
			out = append(out, l)
		}
	}
	return out
}

// rendered is renderFix's block and, joined, its notes and what follows it.
func rendered(in fixInput) (script, notes string) {
	f := renderFix(in)
	return f.Script, strings.Join(append(slices.Clone(f.Notes), f.After...), "\n")
}

// mustBashParse fails unless bash reads script as valid syntax.
func mustBashParse(t *testing.T, script string) {
	t.Helper()
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bash -n: %v\n%s\nscript:\n%s", err, out, script)
	}
}

func index(t *testing.T, s, sub string) int {
	t.Helper()
	i := strings.Index(s, sub)
	if i < 0 {
		t.Fatalf("lacks %q:\n%s", sub, s)
	}
	return i
}

// The case the guide's own block covers, as a new publication: one plain
// table below FULL that the role cannot read, written byte for byte.
func TestRenderFix_newPublicationExact(t *testing.T) {
	in := fixInput{Database: "shop", Role: "dbtrail", Publication: "bintrail_pub", Version: 160004,
		Candidates: []pgcapture.FixCandidate{{Schema: "public", Table: "orders", Identity: "d", NoSelect: true}}}
	f := renderFix(in)
	script, covers := f.Script, f.Covers
	want := "PGDATABASE='shop' psql -X -v ON_ERROR_STOP=1 --single-transaction <<'DBTRAIL_FIX'\n" +
		"GRANT SELECT ON TABLE \"public\".\"orders\" TO \"dbtrail\";\n" +
		"CREATE PUBLICATION \"bintrail_pub\" FOR TABLE\n" +
		"  \"public\".\"orders\";\n" +
		"ALTER TABLE \"public\".\"orders\" REPLICA IDENTITY FULL;\n" +
		"DBTRAIL_FIX\n"
	if script != want {
		t.Fatalf("script:\n%s\nwant:\n%s", script, want)
	}
	if !slices.Equal(covers, []string{"Publication coverage", readAccessCheck}) {
		t.Errorf("covers = %v", covers)
	}
	mustBashParse(t, script)
}

// Names with capitals, spaces and quotes of both kinds, a schema with a
// space, a partitioned table with a partition in another schema, a
// publication and a role with odd names, and a database with a quote.
func TestRenderFix_newPublicationOddNamesAndPartitions(t *testing.T) {
	in := fixInput{Database: "it's db", Role: `cap "x"`, Publication: "My Pub", Version: 170000,
		Candidates: []pgcapture.FixCandidate{
			{Schema: "public", Table: "Orders", Identity: "f"},
			{Schema: "Sales Dept", Table: `order "items" it's $x`, Identity: "n", NoUsage: true, NoSelect: true},
			{Schema: "public", Table: "ev", Partitioned: true, Identity: "d", Leaves: []pgcapture.FixLeaf{
				{Schema: "Other Sch", Table: "ev 2026", Identity: "d", NoUsage: true, NoSelect: true},
				{Schema: "public", Table: "ev2025", Identity: "f"},
			}},
		}}
	script, _ := rendered(in)
	mustBashParse(t, script)
	for _, w := range []string{
		`PGDATABASE='it'\''s db' psql`,
		`GRANT USAGE ON SCHEMA "Sales Dept" TO "cap ""x""";`,
		`GRANT USAGE ON SCHEMA "Other Sch" TO "cap ""x""";`,
		`GRANT SELECT ON TABLE "Sales Dept"."order ""items"" it's $x" TO "cap ""x""";`,
		`GRANT SELECT ON TABLE "Other Sch"."ev 2026" TO "cap ""x""";`,
		"CREATE PUBLICATION \"My Pub\" FOR TABLE\n  \"public\".\"Orders\",\n  \"Sales Dept\".\"order \"\"items\"\" it's $x\",\n  \"public\".\"ev\";",
		`ALTER TABLE "Sales Dept"."order ""items"" it's $x" REPLICA IDENTITY FULL;`,
		`ALTER TABLE "public"."ev" REPLICA IDENTITY FULL;`,
		`ALTER TABLE "Other Sch"."ev 2026" REPLICA IDENTITY FULL;`,
	} {
		index(t, script, w)
	}
	// At FULL already: no statement.
	for _, no := range []string{`ALTER TABLE "public"."Orders"`, `ALTER TABLE "public"."ev2025"`, `ON TABLE "public"."ev"`, "publish_generated_columns"} {
		if strings.Contains(script, no) {
			t.Errorf("has %q:\n%s", no, script)
		}
	}
	// Grants, then the publication, then FULL.
	if !(index(t, script, "GRANT USAGE") < index(t, script, "CREATE PUBLICATION") && index(t, script, "CREATE PUBLICATION") < index(t, script, "ALTER TABLE")) {
		t.Errorf("out of order:\n%s", script)
	}
}

// More than 20 tables: every statement, none cut (a block that is run as it
// is printed cannot say "the same for the others").
func TestRenderFix_manyTablesNothingCut(t *testing.T) {
	var cands []pgcapture.FixCandidate
	var ids []pgcapture.TableIdentity
	var unread []pgcapture.UnreadableTable
	for i := range 45 {
		cands = append(cands, pgcapture.FixCandidate{Schema: fmt.Sprintf("s%02d", i), Table: fmt.Sprintf("t%02d", i), Identity: "d", NoUsage: true, NoSelect: true})
		ids = append(ids, pgcapture.TableIdentity{Schema: fmt.Sprintf("s%02d", i), Table: fmt.Sprintf("t%02d", i), Identity: "d"})
		unread = append(unread, pgcapture.UnreadableTable{Schema: fmt.Sprintf("s%02d", i), Table: fmt.Sprintf("t%02d", i), NoUsage: true, NoSelect: true})
	}
	for _, in := range []fixInput{
		{Database: "d", Role: "r", Publication: "p", Version: 160000, Candidates: cands},
		{Database: "d", Role: "r", Publication: "p", Version: 160000, Shape: pgcapture.PublicationShape{Exists: true}, Identities: ids,
			Access: pgcapture.ReadAccess{Role: "r", Tables: 45, Unreadable: unread}},
	} {
		script, _ := rendered(in)
		if n := strings.Count(script, "REPLICA IDENTITY FULL;"); n != 45 {
			t.Errorf("FULL statements: %d, want 45", n)
		}
		if n := strings.Count(script, "GRANT USAGE ON SCHEMA"); n != 45 {
			t.Errorf("USAGE statements: %d, want 45", n)
		}
		// Past 10 tables without SELECT, one statement per schema, as the
		// check gives it; none cut.
		if n := strings.Count(script, "GRANT SELECT ON ALL TABLES IN SCHEMA"); n != 45 {
			t.Errorf("SELECT statements: %d, want 45", n)
		}
		if strings.Contains(script, "more schema") || strings.Contains(script, "the other") {
			t.Errorf("cut:\n%s", script)
		}
		mustBashParse(t, script)
	}
}

// PostgreSQL 18: a STORED generated column is published by the new
// publication (WITH), and another publication that leaves it out publishes
// it too, before FULL. A VIRTUAL one keeps its table out, said in a line.
// On 17 the option does not exist and is never written.
func TestRenderFix_generatedColumnsByVersion(t *testing.T) {
	cands := []pgcapture.FixCandidate{
		{Schema: "public", Table: "sto", Identity: "d", Stored: []string{"total"}},
		{Schema: "public", Table: "vir", Identity: "d", Virtual: []string{"v1"}},
		{Schema: "public", Table: "plain", Identity: "d"},
	}
	stored := []pgcapture.StoredUnpublished{{Publication: "other pub", Schema: "public", Table: "sto"}, {Publication: "x", Schema: "public", Table: "untouched"}}
	in := fixInput{Database: "d", Role: "r", Publication: "p", Version: 180001, Candidates: cands, Stored: stored}
	script, notes := rendered(in)
	mustBashParse(t, script)
	index(t, script, "  WITH (publish_generated_columns = stored);")
	index(t, script, `ALTER PUBLICATION "other pub" SET (publish_generated_columns = stored);`)
	if strings.Contains(script, `"x" SET`) {
		t.Errorf("a publication of a table the block does not touch is changed:\n%s", script)
	}
	if index(t, script, `ALTER PUBLICATION "other pub"`) > index(t, script, `ALTER TABLE "public"."sto"`) {
		t.Errorf("FULL before the other publication publishes the column:\n%s", script)
	}
	for _, l := range sqlLines(t, script) {
		if strings.Contains(l, `"vir"`) {
			t.Errorf("the VIRTUAL table is in the SQL: %s", l)
		}
	}
	index(t, notes, `Left out of the publication: "public"."vir" has a VIRTUAL generated column ("v1")`)

	in.Version = 170000
	script, notes = rendered(in)
	if strings.Contains(script, "publish_generated_columns") {
		t.Errorf("PostgreSQL 17 has no publish_generated_columns:\n%s", script)
	}
}

// A DEFERRABLE key keeps its table out of a new publication, with what to
// decide; a name with a line break is never written into the SQL.
func TestRenderFix_newPublicationLeftOut(t *testing.T) {
	in := fixInput{Database: "d", Role: "r", Publication: "p", Version: 160000, Candidates: []pgcapture.FixCandidate{
		{Schema: "public", Table: "def", Identity: "d", DeferrableKey: "def_pkey"},
		{Schema: "public", Table: "two\nlines", Identity: "d"},
		{Schema: "public", Table: "pt", Partitioned: true, Identity: "d", Leaves: []pgcapture.FixLeaf{{Schema: "public", Table: "bad\rleaf", Identity: "d"}}},
		{Schema: "public", Table: "ok", Identity: "d"},
	}}
	script, notes := rendered(in)
	mustBashParse(t, script)
	index(t, notes, `Left out of the publication: "public"."def" has a DEFERRABLE primary key ("def_pkey")`)
	index(t, notes, `Left out of the publication: "public"."two?lines"`)
	index(t, notes, `Left out of the publication: "public"."pt"`)
	if strings.Contains(script, "DROP") || strings.Contains(script, "ADD PRIMARY KEY") {
		t.Errorf("a statement that rebuilds the key:\n%s", script)
	}
	if got := sqlLines(t, script); !slices.Equal(got, []string{`CREATE PUBLICATION "p" FOR TABLE`, `  "public"."ok";`, `ALTER TABLE "public"."ok" REPLICA IDENTITY FULL;`}) {
		t.Errorf("SQL = %q", got)
	}
	for _, l := range strings.Split(strings.TrimSuffix(script, "\n"), "\n") {
		if strings.ContainsAny(l, "\r") {
			t.Errorf("a control character in a line: %q", l)
		}
	}
}

// No table to publish: no SQL at all, and a line that says so.
func TestRenderFix_newPublicationNoTable(t *testing.T) {
	for _, in := range []fixInput{
		{Database: "d", Role: "r", Publication: "p", Version: 160000},
		{Database: "d", Role: "r", Publication: "p", Version: 160000, Schemas: "sales",
			Candidates: []pgcapture.FixCandidate{{Schema: "public", Table: "def", Identity: "d", DeferrableKey: "k"}}},
	} {
		script, notes := rendered(in)
		if strings.Contains(script, "psql") {
			t.Errorf("SQL with no table:\n%s", script)
		}
		index(t, notes, `does not exist, and the database has no table`)
		if in.Schemas != "" {
			index(t, notes, "in the schemas sales (--schemas)")
		}
	}
}

// An existing publication: what it publishes is completed, tables are put
// at FULL (each publication that leaves out a STORED column first), and
// what it filters is left to decide. FOR ALL TABLES or FOR TABLES IN SCHEMA
// is never given ADD TABLE.
func TestRenderFix_existingPublication(t *testing.T) {
	in := fixInput{Database: "d", Role: "r", Publication: "p", Version: 180000,
		Shape: pgcapture.PublicationShape{Exists: true, MissingOps: []string{"delete"}, NoTruncate: true, Restricted: []string{"public.flt"}},
		Identities: []pgcapture.TableIdentity{
			{Schema: "public", Table: "sto", Identity: "d"},
			{Schema: "public", Table: "vir", Identity: "d"},
			{Schema: "public", Table: "pt", Identity: "f", PartitionsBelowFull: []string{`"Other Sch"."pt 1"`}},
		},
		Generated: []pgcapture.UnpublishedGenerated{
			{Schema: "public", Table: "sto", Column: "g", Publication: "p"},
			{Schema: "public", Table: "vir", Column: "v", Virtual: true, Publication: "p"},
		},
		GeneratedAtFull: []pgcapture.UnpublishedGenerated{
			{Schema: "public", Table: "atfull", Column: "g", Publication: "q"},
			{Schema: "public", Table: "atfullv", Column: "v", Virtual: true, Publication: "q"},
		},
		Deferrable: []pgcapture.DeferrableKey{{Schema: "public", Table: "def", Constraint: "def_pkey"}},
	}
	f := renderFix(in)
	script, covers, notes := f.Script, f.Covers, strings.Join(f.Notes, "\n")
	mustBashParse(t, script)
	got := sqlLines(t, script)
	want := []string{
		`ALTER PUBLICATION "p" SET (publish = 'insert, update, delete, truncate');`,
		`ALTER PUBLICATION "p" SET (publish_generated_columns = stored);`,
		`ALTER PUBLICATION "q" SET (publish_generated_columns = stored);`,
		`ALTER TABLE "public"."sto" REPLICA IDENTITY FULL;`,
		`ALTER TABLE "Other Sch"."pt 1" REPLICA IDENTITY FULL;`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("SQL:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for _, w := range []string{
		`Decide: the publication "p" publishes public.flt with a row filter or a column list`,
		`Decide: "public"."vir" has a VIRTUAL generated column ("v")`,
		`take the table out of the publication "p".`,
		`Decide, now: your application cannot UPDATE or DELETE rows of "public"."atfullv"`,
		`Decide: "public"."def" has a DEFERRABLE primary key ("def_pkey")`,
	} {
		index(t, notes, w)
	}
	for _, no := range []string{"ADD TABLE", "CREATE PUBLICATION", "DROP", "ADD PRIMARY KEY"} {
		if strings.Contains(script, no) {
			t.Errorf("the block has %q:\n%s", no, script)
		}
	}
	for _, c := range []string{"Publication coverage", truncateCheck, replicaIdentityCheck, identityKeyCheck, generatedColumnsCheck, deferrableKeysCheck} {
		if !slices.Contains(covers, c) {
			t.Errorf("covers %v lacks %q", covers, c)
		}
	}
}

// A publication, role or database whose name has a line break could end the
// here-document early and have the shell run what follows: no block at all.
// Such a name in a comment (a column, a constraint) stays in its line.
func TestRenderFix_lineBreakInNamesNeverReachesTheShell(t *testing.T) {
	evil := "x\nDBTRAIL_FIX\ntouch /tmp/owned\n"
	ok := fixInput{Database: "d", Role: "r", Publication: "p", Version: 180000, Candidates: []pgcapture.FixCandidate{
		{Schema: "public", Table: "t", Identity: "d", Stored: []string{"g"}, NoSelect: true},
		{Schema: "public", Table: "vir", Identity: "d", Virtual: []string{evil}},
		{Schema: "public", Table: "def", Identity: "d", DeferrableKey: evil},
	}}
	script, notes := rendered(ok)
	for _, l := range strings.Split(notes, "\n") {
		if strings.HasPrefix(l, "touch") {
			t.Errorf("a name's line break reached a note:\n%s", notes)
		}
	}
	for _, l := range strings.Split(script, "\n") {
		if strings.HasPrefix(l, "touch") {
			t.Errorf("a name's line break reached the shell:\n%s", script)
		}
	}
	if len(sqlLines(t, script)) == 0 {
		t.Fatalf("no SQL:\n%s", script)
	}
	for what, in := range map[string]func(*fixInput){
		"database":    func(in *fixInput) { in.Database = evil },
		"role":        func(in *fixInput) { in.Role = evil },
		"publication": func(in *fixInput) { in.Publication = evil },
		"another publication": func(in *fixInput) {
			in.Stored = []pgcapture.StoredUnpublished{{Publication: evil, Schema: "public", Table: "t"}}
		},
	} {
		c := ok
		in(&c)
		if script, _ := rendered(c); script != "" {
			t.Errorf("%s with a line break: a block is given:\n%s", what, script)
		}
	}
}

// Every other character a pasted line cannot hold keeps its table out, and a
// name that is the here-document's delimiter, or has the shell's and SQL's
// special characters, is written quoted inside it and nowhere else.
func TestRenderFix_hostileTableNames(t *testing.T) {
	for _, r := range []rune{'\n', '\r', '\t', 0x1b, 0x7f, 0x85, 0x9b, 0x2028, 0x2029, '!'} {
		name := "a" + string(r) + "b"
		in := fixInput{Database: "d", Role: "r", Publication: "p", Version: 160000, Candidates: []pgcapture.FixCandidate{
			{Schema: "public", Table: name, Identity: "d"}, {Schema: "public", Table: "ok", Identity: "d"}}}
		script, notes := rendered(in)
		if strings.ContainsRune(strings.ReplaceAll(script, "\n", ""), r) || !strings.Contains(script, `"public"."ok"`) {
			t.Errorf("%U: script:\n%s", r, script)
		}
		index(t, notes, "has a character that cannot be pasted")
		if strings.ContainsRune(notes, r) && r != '\n' && r != '!' {
			t.Errorf("%U is in the notes: %q", r, notes)
		}
		// The same for a table of a publication that exists.
		in = fixInput{Database: "d", Role: "r", Publication: "p", Version: 160000, Shape: pgcapture.PublicationShape{Exists: true},
			Identities: []pgcapture.TableIdentity{{Schema: "public", Table: name, Identity: "d"}, {Schema: "public", Table: "ok", Identity: "d"}},
			Access:     pgcapture.ReadAccess{Role: "r", Unreadable: []pgcapture.UnreadableTable{{Schema: "public", Table: name, NoSelect: true}}}}
		script, _ = rendered(in)
		if got := sqlLines(t, script); !slices.Equal(got, []string{`ALTER TABLE "public"."ok" REPLICA IDENTITY FULL;`}) {
			t.Errorf("%U: SQL = %q", r, got)
		}
	}
	for _, name := range []string{fixDelimiter, "a$(touch x)", "a`touch x`", "a;touch x", `a'b"c\d`, "# x", ":pw", `\q`} {
		in := fixInput{Database: "d", Role: "r", Publication: "p", Version: 160000, Candidates: []pgcapture.FixCandidate{
			{Schema: "public", Table: name, Identity: "d"}, {Schema: "public", Table: "d" + name, Identity: "d", DeferrableKey: name}}}
		f := renderFix(in)
		mustBashParse(t, f.Script)
		q := `"public"."` + strings.ReplaceAll(name, `"`, `""`) + `"`
		if got := sqlLines(t, f.Script); !slices.Equal(got, []string{`CREATE PUBLICATION "p" FOR TABLE`, "  " + q + ";", "ALTER TABLE " + q + " REPLICA IDENTITY FULL;"}) {
			t.Errorf("%q: SQL = %q", name, got)
		}
		if name != fixDelimiter && strings.Count(f.Script, strings.ReplaceAll(name, `"`, `""`)) != 2 {
			t.Errorf("%q outside the SQL:\n%s", name, f.Script)
		}
		if strings.Contains(strings.Join(f.After, ""), name) {
			t.Errorf("%q in what follows the block: %q", name, f.After)
		}
	}
}

// Everything right: nothing.
func TestRenderFix_nothingToFix(t *testing.T) {
	script, covers := renderFix(fixInput{Database: "d", Role: "r", Publication: "p", Version: 160000, Shape: pgcapture.PublicationShape{Exists: true}})
	if script != "" || len(covers) != 0 {
		t.Errorf("script %q covers %v", script, covers)
	}
}

// wal_level on one's own server: ALTER SYSTEM, and the restart as a comment
// (it is an outage, on the server's machine).
func TestRenderFix_walLevelSelfHosted(t *testing.T) {
	in := fixInput{Database: "shop", Role: "r", Publication: "p", Version: 160000, Shape: pgcapture.PublicationShape{Exists: true},
		WalNotLogical: true, Kind: pgcapture.SourceSelfHosted}
	f := renderFix(in)
	script, covers := f.Script, f.Covers
	want := "PGDATABASE='shop' psql -X -c \"ALTER SYSTEM SET wal_level = 'logical'\"\n"
	if script != want {
		t.Fatalf("script:\n%s\nwant:\n%s", script, want)
	}
	if len(f.After) != 1 || !strings.HasSuffix(f.After[0], "sudo systemctl restart postgresql") {
		t.Errorf("after = %q", f.After)
	}
	if !slices.Equal(covers, []string{"wal_level = logical"}) {
		t.Errorf("covers = %v", covers)
	}
	mustBashParse(t, script)
}

// RDS and Aurora: the parameter group, with the name and the region read
// from the endpoint when it is one, the version from the server; the
// reboot as a comment.
func TestRenderFix_walLevelManaged(t *testing.T) {
	base := fixInput{Database: "d", Role: "r", Publication: "p", Version: 160004, Shape: pgcapture.PublicationShape{Exists: true}, WalNotLogical: true}

	rds := base
	rds.Kind, rds.Host = pgcapture.SourceRDS, "MyDB.abc123xyz.us-west-2.rds.amazonaws.com"
	script, notes := rendered(rds)
	mustBashParse(t, script)
	for _, w := range []string{"DB='mydb'\n", "--region us-west-2 --db-instance-identifier \"$DB\"", "--db-parameter-group-family postgres16 "} {
		index(t, script, w)
	}
	if strings.Contains(script, "--apply-immediately") {
		t.Errorf("applies the instance's other pending changes too:\n%s", script)
	}
	if strings.Contains(script, "reboot-db-instance") {
		t.Errorf("a reboot that runs on paste:\n%s", script)
	}
	index(t, notes, "aws rds wait db-instance-available")

	unknown := base
	unknown.Kind, unknown.Host = pgcapture.SourceRDS, "10.0.0.5"
	script, notes = rendered(unknown)
	mustBashParse(t, script)
	if !strings.HasPrefix(script, "DB=''\n") {
		t.Errorf("script:\n%s", script)
	}
	index(t, notes, "aws rds describe-db-instances --query")
	if strings.Contains(script, "--region") {
		t.Errorf("a region that was not read:\n%s", script)
	}

	cl := base
	cl.Kind, cl.Host, cl.Version = pgcapture.SourceAurora, "shopc.cluster-ro-abc.eu-west-1.rds.amazonaws.com", 170002
	script, notes = rendered(cl)
	mustBashParse(t, script)
	for _, w := range []string{"CL='shopc'\n", "aurora-postgresql17", "--region eu-west-1", "modify-db-cluster-parameter-group"} {
		index(t, script, w)
	}
	inst := cl
	inst.Host = "shop-instance-1.abc.eu-west-1.rds.amazonaws.com"
	script, notes = rendered(inst)
	index(t, script, "CL=$(aws rds describe-db-instances --region eu-west-1 --db-instance-identifier 'shop-instance-1' --query 'DBInstances[0].DBClusterIdentifier' --output text)")

	for kind, w := range map[pgcapture.SourceKind]string{pgcapture.SourceCloudSQL: "cloudsql.logical_decoding", pgcapture.SourceAzure: "Azure Database for PostgreSQL"} {
		m := base
		m.Kind = kind
		script, notes := rendered(m)
		if script != "" || !strings.Contains(notes, w) {
			t.Errorf("%s: %q %q", kind, script, notes)
		}
	}
}

// Every line of a block outside its SQL either is a comment or starts a
// known command: pasted whole, no line of prose runs.
func TestRenderFix_everyLineRuns(t *testing.T) {
	inputs := []fixInput{
		{Database: "d", Role: "r", Publication: "p", Version: 180000, WalNotLogical: true, Kind: pgcapture.SourceAurora,
			Candidates: []pgcapture.FixCandidate{{Schema: "a", Table: "b", Identity: "d", DeferrableKey: "k"}, {Schema: "a", Table: "c", Identity: "d"}}},
		{Database: "d", Role: "r", Publication: "p", Version: 160000, WalNotLogical: true, Kind: pgcapture.SourceRDS, Host: "x.y.us-east-1.rds.amazonaws.com",
			Shape: pgcapture.PublicationShape{Exists: true, Restricted: []string{"a.b"}}},
		{Database: "d", Role: "r", Publication: "p", Version: 160000, WalNotLogical: true, Kind: pgcapture.SourceSelfHosted},
	}
	starts := []string{"PGDATABASE=", "DB=", "CL=", "G=$(aws ", "case \"$G\" in", "  aws ", "    aws ", "esac", "[ -n \"$G\" ] && aws "}
	for _, in := range inputs {
		script, _ := rendered(in)
		mustBashParse(t, script)
		inSQL := false
		for _, l := range strings.Split(strings.TrimSuffix(script, "\n"), "\n") {
			switch {
			case strings.HasSuffix(l, "<<'"+fixDelimiter+"'"):
				inSQL = true
				continue
			case l == fixDelimiter:
				inSQL = false
				continue
			case inSQL:
				continue
			}
			if !slices.ContainsFunc(starts, func(s string) bool { return strings.HasPrefix(l, s) }) {
				t.Errorf("a line that is not a known command: %q", l)
			}
		}
	}
}

// The AWS lines run as written: against a stand-in for the aws command,
// an instance on a default parameter group gets DBTrail's own group,
// attached, with logical replication on; one with a group of its own has
// that group changed in place. Nothing reboots.
func TestRenderFix_awsLinesRun(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash")
	}
	in := fixInput{Database: "d", Role: "r", Publication: "p", Version: 160000, Shape: pgcapture.PublicationShape{Exists: true},
		WalNotLogical: true, Kind: pgcapture.SourceRDS, Host: "mydb.abc.us-west-2.rds.amazonaws.com"}
	script, _ := rendered(in)
	for group, want := range map[string][]string{
		"default.postgres16": {
			"rds describe-db-instances --region us-west-2 --db-instance-identifier mydb --query DBInstances[0].DBParameterGroups[0].DBParameterGroupName --output text",
			"rds describe-db-parameter-groups --region us-west-2 --db-parameter-group-name dbtrail-logical",
			"rds create-db-parameter-group --region us-west-2 --db-parameter-group-name dbtrail-logical --db-parameter-group-family postgres16 --description DBTrail: logical replication",
			"rds modify-db-instance --region us-west-2 --db-instance-identifier mydb --db-parameter-group-name dbtrail-logical",
			"rds modify-db-parameter-group --region us-west-2 --db-parameter-group-name dbtrail-logical --parameters ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot",
		},
		"shop-params": {
			"rds describe-db-instances --region us-west-2 --db-instance-identifier mydb --query DBInstances[0].DBParameterGroups[0].DBParameterGroupName --output text",
			"rds modify-db-parameter-group --region us-west-2 --db-parameter-group-name shop-params --parameters ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot",
		},
	} {
		dir := t.TempDir()
		log := filepath.Join(dir, "calls")
		// The stand-in logs each call, one argument per space; it answers
		// the group's name to the first describe, and "not found" (1) to
		// the describe of DBTrail's group.
		fake := "#!/bin/bash\necho \"$*\" >> " + log + "\n" +
			"case \"$2\" in describe-db-instances) echo " + group + ";; describe-db-parameter-groups) exit 1;; esac\n"
		if err := os.WriteFile(filepath.Join(dir, "aws"), []byte(fake), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("bash", "-c", script)
		cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", group, err, out)
		}
		b, err := os.ReadFile(log)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Split(strings.TrimSpace(string(b)), "\n"); !slices.Equal(got, want) {
			t.Errorf("%s: calls\n%s\nwant\n%s", group, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
}

func TestShQuote(t *testing.T) {
	for in, want := range map[string]string{"": "''", "shop": "'shop'", "it's": `'it'\''s'`, "a b$c`d": "'a b$c`d'"} {
		if got := shQuote(in); got != want {
			t.Errorf("shQuote(%q) = %s, want %s", in, got, want)
		}
		out, err := exec.Command("bash", "-c", "printf %s "+shQuote(in)).Output()
		if err != nil || string(out) != in {
			t.Errorf("bash reads %s as %q (%v), want %q", shQuote(in), out, err, in)
		}
	}
}

// A block is given only with the remedy of a check that failed, and covers
// only the checks that failed or warned.
func TestKeepFix(t *testing.T) {
	script := "PGDATABASE='d' psql -X <<'DBTRAIL_FIX'\nGRANT ...;\nDBTRAIL_FIX\n"
	covers := []string{readAccessCheck, replicaIdentityCheck}
	// A lost slot failed; the block holds the grants alone, which warned.
	if got := keepFix(FixBlock{Script: script, Covers: covers}, map[string]bool{"Replication slot health": true}, map[string]bool{readAccessCheck: true}); got.Script != "" {
		t.Errorf("a block for a warning alone: %+v", got)
	}
	got := keepFix(FixBlock{Script: script, Covers: covers}, map[string]bool{replicaIdentityCheck: true}, map[string]bool{readAccessCheck: true})
	if got.Script != script || !slices.Equal(got.Covers, covers) {
		t.Errorf("got %+v", got)
	}
	got = keepFix(FixBlock{Script: script, Covers: covers}, map[string]bool{replicaIdentityCheck: true}, nil)
	if !slices.Equal(got.Covers, []string{replicaIdentityCheck}) {
		t.Errorf("covers a check that passed: %v", got.Covers)
	}
	if got := keepFix(FixBlock{Notes: []string{"Decide: this."}, Covers: covers}, map[string]bool{replicaIdentityCheck: true}, nil); got.Script != "" || got.Covers != nil {
		t.Errorf("nothing to run, and checks covered: %+v", got)
	}
}
