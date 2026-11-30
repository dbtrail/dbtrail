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
	script, covers := renderFix(in)
	want := "# The publication \"bintrail_pub\" does not exist. The block creates it with every table of the database outside PostgreSQL's own schemas and extensions: take out the lines of any table you do not want recorded.\n" +
		"PGDATABASE='shop' psql -X -v ON_ERROR_STOP=1 --single-transaction <<'DBTRAIL_FIX'\n" +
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
	script, _ := renderFix(in)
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
		script, _ := renderFix(in)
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
	script, _ := renderFix(in)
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
	index(t, script, `# Left out of the publication: "public"."vir" has a VIRTUAL generated column ("v1")`)

	in.Version = 170000
	script, _ = renderFix(in)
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
	script, _ := renderFix(in)
	mustBashParse(t, script)
	index(t, script, `# Left out of the publication: "public"."def" has a DEFERRABLE primary key ("def_pkey")`)
	index(t, script, `# Left out of the publication: "public"."two?lines"`)
	index(t, script, `# Left out of the publication: "public"."pt"`)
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
		script, _ := renderFix(in)
		if strings.Contains(script, "psql") {
			t.Errorf("SQL with no table:\n%s", script)
		}
		index(t, script, `does not exist, and the database has no table`)
		if in.Schemas != "" {
			index(t, script, "in the schemas sales (--schemas)")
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
	script, covers := renderFix(in)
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
		`# Decide: the publication "p" publishes public.flt with a row filter or a column list`,
		`# Decide: "public"."vir" has a VIRTUAL generated column ("v")`,
		`ALTER PUBLICATION "p" DROP TABLE "public"."vir";`,
		`# Decide, now: your application cannot UPDATE or DELETE rows of "public"."atfullv"`,
		`# Decide: "public"."def" has a DEFERRABLE primary key ("def_pkey")`,
	} {
		index(t, script, w)
	}
	if strings.Contains(script, "ADD TABLE") || strings.Contains(script, "CREATE PUBLICATION") {
		t.Errorf("an existing publication is given ADD TABLE or CREATE:\n%s", script)
	}
	for _, c := range []string{"Publication coverage", truncateCheck, replicaIdentityCheck, identityKeyCheck, generatedColumnsCheck, deferrableKeysCheck} {
		if !slices.Contains(covers, c) {
			t.Errorf("covers %v lacks %q", covers, c)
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
// (it is an outage, on the server's machine). The WAL bound rides with it.
func TestRenderFix_walLevelSelfHosted(t *testing.T) {
	in := fixInput{Database: "shop", Role: "r", Publication: "p", Version: 160000, Shape: pgcapture.PublicationShape{Exists: true},
		WalNotLogical: true, KeepUnlimited: true, Kind: pgcapture.SourceSelfHosted}
	script, covers := renderFix(in)
	want := "PGDATABASE='shop' psql -X -c \"ALTER SYSTEM SET wal_level = 'logical'\" -c \"ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'\"\n" +
		"# PostgreSQL reads wal_level when it starts. Restart it on the machine where it runs, when it can stop for a few seconds, for example:\n" +
		"#   sudo systemctl restart postgresql\n"
	if script != want {
		t.Fatalf("script:\n%s\nwant:\n%s", script, want)
	}
	if !slices.Equal(covers, []string{"max_slot_wal_keep_size", "wal_level = logical"}) {
		t.Errorf("covers = %v", covers)
	}
	mustBashParse(t, script)

	in.WalNotLogical = false
	script, _ = renderFix(in)
	if want := "PGDATABASE='shop' psql -X -c \"ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'\" -c \"SELECT pg_reload_conf()\"\n"; script != want {
		t.Errorf("the bound alone:\n%s\nwant:\n%s", script, want)
	}
}

// RDS and Aurora: the parameter group, with the name and the region read
// from the endpoint when it is one, the version from the server; the
// reboot as a comment.
func TestRenderFix_walLevelManaged(t *testing.T) {
	base := fixInput{Database: "d", Role: "r", Publication: "p", Version: 160004, Shape: pgcapture.PublicationShape{Exists: true}, WalNotLogical: true}

	rds := base
	rds.Kind, rds.Host, rds.KeepUnlimited = pgcapture.SourceRDS, "MyDB.abc123xyz.us-west-2.rds.amazonaws.com", true
	script, covers := renderFix(rds)
	mustBashParse(t, script)
	for _, w := range []string{"DB='mydb'\n", "--region us-west-2 --db-instance-identifier \"$DB\"", "--db-parameter-group-family postgres16 ",
		"ParameterName=max_slot_wal_keep_size,ParameterValue=10240", "#   aws rds wait db-instance-available"} {
		index(t, script, w)
	}
	if !slices.Contains(covers, "max_slot_wal_keep_size") {
		t.Errorf("covers %v", covers)
	}
	for _, l := range strings.Split(script, "\n") {
		if strings.Contains(l, "reboot-db-instance") && !strings.HasPrefix(l, "#") {
			t.Errorf("a reboot that runs on paste: %s", l)
		}
	}

	unknown := base
	unknown.Kind, unknown.Host = pgcapture.SourceRDS, "10.0.0.5"
	script, _ = renderFix(unknown)
	mustBashParse(t, script)
	index(t, script, "\nDB=''\n")
	index(t, script, "#   aws rds describe-db-instances --query")
	if strings.Contains(script, "--region") || strings.Contains(script, "max_slot_wal_keep_size") {
		t.Errorf("a region or a bound that was not read:\n%s", script)
	}

	cl := base
	cl.Kind, cl.Host, cl.Version = pgcapture.SourceAurora, "shopc.cluster-ro-abc.eu-west-1.rds.amazonaws.com", 170002
	script, _ = renderFix(cl)
	mustBashParse(t, script)
	for _, w := range []string{"CL='shopc'\n", "aurora-postgresql17", "--region eu-west-1", "modify-db-cluster-parameter-group"} {
		index(t, script, w)
	}
	inst := cl
	inst.Host = "shop-instance-1.abc.eu-west-1.rds.amazonaws.com"
	script, _ = renderFix(inst)
	index(t, script, "CL=$(aws rds describe-db-instances --region eu-west-1 --db-instance-identifier 'shop-instance-1' --query 'DBInstances[0].DBClusterIdentifier' --output text)")

	// The bound alone on a parameter group is not the block's.
	keep := base
	keep.WalNotLogical, keep.KeepUnlimited, keep.Kind = false, true, pgcapture.SourceRDS
	if script, covers := renderFix(keep); script != "" || len(covers) != 0 {
		t.Errorf("the bound alone on RDS: %q %v", script, covers)
	}

	for kind, w := range map[pgcapture.SourceKind]string{pgcapture.SourceCloudSQL: "cloudsql.logical_decoding", pgcapture.SourceAzure: "Azure Database for PostgreSQL"} {
		m := base
		m.Kind = kind
		script, _ := renderFix(m)
		if !strings.HasPrefix(script, "# ") || !strings.Contains(script, w) || strings.Count(script, "\n") != 1 {
			t.Errorf("%s:\n%s", kind, script)
		}
	}
}

// Every line of a block outside its SQL either is a comment or starts a
// known command: pasted whole, no line of prose runs.
func TestRenderFix_everyLineRunsOrIsAComment(t *testing.T) {
	inputs := []fixInput{
		{Database: "d", Role: "r", Publication: "p", Version: 180000, WalNotLogical: true, KeepUnlimited: true, Kind: pgcapture.SourceAurora,
			Candidates: []pgcapture.FixCandidate{{Schema: "a", Table: "b", Identity: "d", DeferrableKey: "k"}, {Schema: "a", Table: "c", Identity: "d"}}},
		{Database: "d", Role: "r", Publication: "p", Version: 160000, WalNotLogical: true, Kind: pgcapture.SourceRDS, Host: "x.y.us-east-1.rds.amazonaws.com",
			Shape: pgcapture.PublicationShape{Exists: true, Restricted: []string{"a.b"}}},
		{Database: "d", Role: "r", Publication: "p", Version: 160000, WalNotLogical: true, Kind: pgcapture.SourceSelfHosted},
	}
	starts := []string{"# ", "PGDATABASE=", "DB=", "CL=", "G=$(aws ", "case \"$G\" in", "  aws ", "    aws ", "esac", "[ -n \"$G\" ] && aws "}
	for _, in := range inputs {
		script, _ := renderFix(in)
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
				t.Errorf("a line that is neither a comment nor a known command: %q", l)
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
		WalNotLogical: true, KeepUnlimited: true, Kind: pgcapture.SourceRDS, Host: "mydb.abc.us-west-2.rds.amazonaws.com"}
	script, _ := renderFix(in)
	for group, want := range map[string][]string{
		"default.postgres16": {
			"rds describe-db-instances --region us-west-2 --db-instance-identifier mydb --query DBInstances[0].DBParameterGroups[0].DBParameterGroupName --output text",
			"rds describe-db-parameter-groups --region us-west-2 --db-parameter-group-name dbtrail-logical",
			"rds create-db-parameter-group --region us-west-2 --db-parameter-group-name dbtrail-logical --db-parameter-group-family postgres16 --description DBTrail: logical replication",
			"rds modify-db-instance --region us-west-2 --db-instance-identifier mydb --db-parameter-group-name dbtrail-logical --apply-immediately",
			"rds modify-db-parameter-group --region us-west-2 --db-parameter-group-name dbtrail-logical --parameters ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot ParameterName=max_slot_wal_keep_size,ParameterValue=10240,ApplyMethod=pending-reboot",
		},
		"shop-params": {
			"rds describe-db-instances --region us-west-2 --db-instance-identifier mydb --query DBInstances[0].DBParameterGroups[0].DBParameterGroupName --output text",
			"rds modify-db-parameter-group --region us-west-2 --db-parameter-group-name shop-params --parameters ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot ParameterName=max_slot_wal_keep_size,ParameterValue=10240,ApplyMethod=pending-reboot",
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
	script := "PGDATABASE='d' psql -X -c \"ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'\" -c \"SELECT pg_reload_conf()\"\n"
	covers := []string{"max_slot_wal_keep_size", replicaIdentityCheck}
	// A lost slot failed; the block holds the bound alone, which warned.
	if got := keepFix(script, covers)(map[string]bool{"Replication slot health": true}, map[string]bool{"max_slot_wal_keep_size": true}); got.Script != "" {
		t.Errorf("a block for a warning alone: %+v", got)
	}
	got := keepFix(script, covers)(map[string]bool{replicaIdentityCheck: true}, map[string]bool{"max_slot_wal_keep_size": true})
	if got.Script != script || !slices.Equal(got.Covers, covers) {
		t.Errorf("got %+v", got)
	}
	got = keepFix(script, covers)(map[string]bool{replicaIdentityCheck: true}, nil)
	if !slices.Equal(got.Covers, []string{replicaIdentityCheck}) {
		t.Errorf("covers a check that passed: %v", got.Covers)
	}
	for _, none := range []string{"\n", "", "# Decide: this.\n# And that.\n"} {
		if got := keepFix(none, covers)(map[string]bool{replicaIdentityCheck: true}, nil); got.Script != "" {
			t.Errorf("a block with no line that runs (%q): %+v", none, got)
		}
	}
}
