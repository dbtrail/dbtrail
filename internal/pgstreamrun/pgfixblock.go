package pgstreamrun

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// FixBlock is what `server add --flavor postgres` prints, when a check
// failed, in place of one remedy per check: one block to paste in a
// terminal that fixes, in the right order, what the checks found, made for
// this database from what was read on it. DBTrail runs none of it: the
// checks only read, and the block is for the person to run (validate, don't
// create).
type FixBlock struct {
	// Script is the block, empty when there is none to give. It holds
	// commands whose words are fixed, the SQL of a quoted here-document, and
	// no shell comment: zsh runs a line that starts with # as a command, and
	// a table's name is whatever a user of the database made it.
	Script string
	// Notes are what the block leaves to the person, as text to read, never
	// to paste; with no Script, why none could be made. After is what to do
	// once the block ran, and holds no name of the catalog.
	Notes, After []string
	// Covers names the checks whose remedy is in Script.
	Covers []string
}

// fixDelimiter ends the block's here-document. No line of SQL the block
// writes can be it: every one starts with a statement's keyword, or two
// spaces, and no name with a line break in it is written at all.
const fixDelimiter = "DBTRAIL_FIX"

// fixMinVersion is the oldest server the block is made for: the queries it
// needs (pg_publication_tables.attnames among them) are PostgreSQL 15's.
const fixMinVersion = 150000

// errFixTooOld: no block is made for a server older than fixMinVersion.
var errFixTooOld = errors.New("the server is older than PostgreSQL 15")

// fixInput is everything the block is made from. renderFix is pure over it.
type fixInput struct {
	Database, Role, Publication, Host string
	Version                           int
	// Schemas is the server's --schemas as given ("" = every schema).
	Schemas string

	WalNotLogical bool
	// Kind and Host are read only when WalNotLogical.
	Kind pgcapture.SourceKind

	Shape pgcapture.PublicationShape

	// For a publication that exists: what the checks read.
	Identities      []pgcapture.TableIdentity
	Generated       []pgcapture.UnpublishedGenerated // of Identities
	GeneratedAtFull []pgcapture.UnpublishedGenerated // of the tables at FULL
	Deferrable      []pgcapture.DeferrableKey
	Access          pgcapture.ReadAccess

	// For a publication that does not exist: the tables it would list.
	Candidates []pgcapture.FixCandidate
	Stored     []pgcapture.StoredUnpublished
}

// collectFix reads what renderFix needs, over the checks' connection. Read
// only, as the checks are.
func collectFix(ctx context.Context, conn *pgx.Conn, cfg PGDoctorConfig, filters event.Filters, walNotLogical bool) (fixInput, error) {
	in := fixInput{Publication: cfg.Publication, Schemas: strings.TrimSpace(cfg.Schemas), WalNotLogical: walNotLogical}
	if err := conn.QueryRow(ctx, `SELECT current_database()::text, current_user::text,
		current_setting('server_version_num')::int`).Scan(&in.Database, &in.Role, &in.Version); err != nil {
		return in, err
	}
	if in.Version < fixMinVersion {
		return in, errFixTooOld
	}
	var err error
	if in.Shape, err = pgcapture.QueryPublicationShape(ctx, conn, cfg.Publication); err != nil {
		return in, err
	}
	if !in.Shape.Exists {
		all, err := pgcapture.QueryFixCandidates(ctx, conn)
		if err != nil {
			return in, err
		}
		for _, c := range all {
			if filters.Matches(c.Schema, c.Table) {
				in.Candidates = append(in.Candidates, c)
			}
		}
		if in.Stored, err = pgcapture.QueryStoredUnpublished(ctx, conn); err != nil {
			return in, err
		}
	} else {
		var genErr error
		if in.Identities, in.Generated, genErr, err = readIdentities(ctx, conn, cfg.Publication, filters); err != nil {
			return in, err
		}
		if genErr != nil {
			return in, genErr
		}
		atFull, err := pgcapture.QueryUnpublishedGenerated(ctx, conn, cfg.Publication)
		if err != nil {
			return in, err
		}
		in.GeneratedAtFull = generatedInScope(atFull, filters)
		if in.Deferrable, err = pgcapture.QueryDeferrableKeys(ctx, conn, cfg.Publication); err != nil {
			return in, err
		}
		if in.Access, err = pgcapture.QueryReadAccess(ctx, conn, cfg.Publication, filters); err != nil {
			return in, err
		}
	}
	if in.WalNotLogical {
		if in.Kind, err = pgcapture.QuerySourceKind(ctx, conn); err != nil {
			return in, err
		}
		if pc, perr := pgconn.ParseConfig(cfg.QueryDSN); perr == nil {
			in.Host = pc.Host
		}
	}
	return in, nil
}

// unpasteable is a character a line of the block cannot hold: a line break
// or another control character (a pasted line would end there, or the
// terminal would act on it), Unicode's own line and paragraph breaks, and !,
// which an interactive shell expands from its history, in a here-document
// too.
func unpasteable(r rune) bool {
	return unicode.IsControl(r) || r == '\u2028' || r == '\u2029' || r == '!' || r == utf8.RuneError
}

// cannotPaste reports a name with such a character in it: the block writes no
// such name. Pure.
func cannotPaste(names ...string) bool {
	for _, n := range names {
		if strings.ContainsFunc(n, unpasteable) {
			return true
		}
	}
	return false
}

// oneLine is a text as one line of a terminal.
func oneLine(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return '?'
		}
		return r
	}, s)
}

// shQuote quotes s for a POSIX shell.
func shQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func qualified(schema, table string) string { return pgx.Identifier{schema, table}.Sanitize() }

// fixParts are the block's pieces, in the order they are written.
type fixParts struct {
	decide []string // what DBTrail leaves to the person: text, not in the block
	grants []string
	pubSet []string // what an existing publication publishes
	create string
	full   []string
	server []string // shell lines after the SQL
	after  []string // what to do once the block ran: text, not in the block
	covers map[string]bool
}

// renderFix makes the block from in. Pure: every case of it is tested
// without a server.
func renderFix(in fixInput) FixBlock {
	p := fixParts{covers: map[string]bool{}}
	if in.Shape.Exists {
		p.existingPublication(in)
	} else {
		p.newPublication(in)
	}
	p.serverSettings(in)

	// A name with a line break could end the here-document early, and what
	// follows it would run in the shell. Tables with such a name are left out
	// above; a publication, role or database with one gets no block at all,
	// so each check says its own remedy.
	for _, part := range [][]string{{in.Database, in.Role, in.Publication}, p.grants, p.pubSet, p.full} {
		if cannotPaste(part...) {
			return FixBlock{}
		}
	}

	for i, d := range p.decide {
		p.decide[i] = oneLine(d)
	}
	var b strings.Builder
	if len(p.grants)+len(p.pubSet)+len(p.full) > 0 || p.create != "" {
		fmt.Fprintf(&b, "PGDATABASE=%s psql -X -v ON_ERROR_STOP=1 --single-transaction <<'%s'\n", shQuote(in.Database), fixDelimiter)
		for _, part := range [][]string{p.grants, p.pubSet, {p.create}, p.full} {
			for _, s := range part {
				if s != "" {
					b.WriteString(s + "\n")
				}
			}
		}
		b.WriteString(fixDelimiter + "\n")
	}
	for _, s := range p.server {
		b.WriteString(s + "\n")
	}
	var covers []string
	for name := range p.covers {
		covers = append(covers, name)
	}
	slices.Sort(covers)
	return FixBlock{Script: b.String(), Notes: p.decide, After: p.after, Covers: covers}
}

// pubName is the server's publication, quoted.
func pubName(in fixInput) string { return pgx.Identifier{in.Publication}.Sanitize() }

func (p *fixParts) newPublication(in fixInput) {
	const coverage = "Publication coverage"
	p.covers[coverage] = true
	p.covers[readAccessCheck] = true
	var include []pgcapture.FixCandidate
	for _, c := range in.Candidates {
		name := qualified(c.Schema, c.Table)
		leafOdd := false
		for _, l := range c.Leaves {
			leafOdd = leafOdd || cannotPaste(l.Schema, l.Table)
		}
		switch {
		case cannotPaste(c.Schema, c.Table) || leafOdd:
			p.decide = append(p.decide, fmt.Sprintf("Left out of the publication: %s, because its name, or the name of one of its partitions, has a character that cannot be pasted in a terminal. Add it by hand if it is to be recorded.", name))
		case in.Version >= pgGenerated18 && len(c.Virtual) > 0:
			p.decide = append(p.decide, fmt.Sprintf("Left out of the publication: %s has a VIRTUAL generated column (%s). No publication can publish one, and on PostgreSQL 18 your application could not UPDATE or DELETE its rows once DBTrail records the table. To record it, make the column STORED, then add the table to the publication.", name, quotedList(c.Virtual)))
		case c.DeferrableKey != "":
			p.decide = append(p.decide, fmt.Sprintf("Left out of the publication: %s has a DEFERRABLE primary key (%s), which can hold one value twice inside a transaction, and DBTrail keeps its copy by key. Decide: make the key NOT DEFERRABLE and add the table to the publication, or leave it unrecorded.",
				name, pgx.Identifier{c.DeferrableKey}.Sanitize()))
		default:
			include = append(include, c)
		}
	}
	where := "outside the schemas of PostgreSQL itself and its extensions"
	if in.Schemas != "" {
		where = "in the schemas " + in.Schemas + " (--schemas)"
	}
	if len(include) == 0 {
		p.decide = append(p.decide, fmt.Sprintf("The publication %s does not exist, and the database has no table %s for it to hold. Create the tables first, or check --schemas, then run this command again.", pubName(in), where))
		return
	}
	p.decide = append(p.decide, fmt.Sprintf("The publication %s does not exist. The block creates it with every table of the database %s: take out the lines of any table you do not want recorded.", pubName(in), where))

	var acc pgcapture.ReadAccess
	acc.Role = in.Role
	tables := map[genKey]bool{}
	stored := false
	var list []string
	for _, c := range include {
		list = append(list, "  "+qualified(c.Schema, c.Table))
		tables[genKey{c.Schema, c.Table}] = true
		stored = stored || len(c.Stored) > 0
		if c.Identity != "f" {
			p.full = append(p.full, "ALTER TABLE "+qualified(c.Schema, c.Table)+" REPLICA IDENTITY FULL;")
		}
		if !c.Partitioned {
			if c.NoUsage || c.NoSelect {
				acc.Unreadable = append(acc.Unreadable, pgcapture.UnreadableTable{Schema: c.Schema, Table: c.Table, NoUsage: c.NoUsage, NoSelect: c.NoSelect})
			}
			continue
		}
		// What the publication lists, and the copy reads, are the
		// partitions.
		for _, l := range c.Leaves {
			tables[genKey{l.Schema, l.Table}] = true
			if l.Identity != "f" {
				p.full = append(p.full, "ALTER TABLE "+qualified(l.Schema, l.Table)+" REPLICA IDENTITY FULL;")
			}
			if l.NoUsage || l.NoSelect {
				acc.Unreadable = append(acc.Unreadable, pgcapture.UnreadableTable{Schema: l.Schema, Table: l.Table, NoUsage: l.NoUsage, NoSelect: l.NoSelect})
			}
		}
	}
	if len(acc.Unreadable) > 0 {
		p.grant(acc)
	}
	// Another publication that leaves out a STORED generated column of one
	// of these tables blocks the application's UPDATE and DELETE on it, on
	// PostgreSQL 18, as soon as the table is at FULL.
	for _, s := range in.Stored {
		if in.Version >= pgGenerated18 && tables[genKey{s.Schema, s.Table}] && s.Publication != in.Publication {
			p.pubSet = appendNew(p.pubSet, "ALTER PUBLICATION "+pgx.Identifier{s.Publication}.Sanitize()+" SET (publish_generated_columns = stored);")
		}
	}
	with := ""
	if in.Version >= pgGenerated18 && stored {
		with = "\n  WITH (publish_generated_columns = stored)"
	}
	p.create = "CREATE PUBLICATION " + pubName(in) + " FOR TABLE\n" + strings.Join(list, ",\n") + with + ";"
}

// pgGenerated18 is the first server_version_num with VIRTUAL generated
// columns and publish_generated_columns.
const pgGenerated18 = 180000

func quotedList(cols []string) string {
	q := make([]string, len(cols))
	for i, c := range cols {
		q[i] = pgx.Identifier{c}.Sanitize()
	}
	return strings.Join(q, ", ")
}

func (p *fixParts) existingPublication(in fixInput) {
	const coverage = "Publication coverage"
	if len(in.Shape.MissingOps) > 0 || in.Shape.NoTruncate {
		p.pubSet = append(p.pubSet, pgcapture.TruncateFixStatement(in.Publication))
		p.covers[truncateCheck] = true
		if len(in.Shape.MissingOps) > 0 {
			p.covers[coverage] = true
		}
	}
	if len(in.Shape.Restricted) > 0 {
		p.covers[coverage] = true
		p.decide = append(p.decide, fmt.Sprintf("Decide: the publication %s publishes %s with a row filter or a column list, so DBTrail would receive only part of their changes. Publishing them whole changes what every subscriber of the publication receives, so the block does not do it. Either list them again without WHERE or a column list (ALTER PUBLICATION %s SET TABLE ...), or use another publication for DBTrail.",
			pubName(in), strings.Join(in.Shape.Restricted, ", "), pubName(in)))
	}

	// Tables below FULL, and the partitions below it.
	var ids []pgcapture.TableIdentity
	for _, t := range in.Identities {
		if cannotPaste(t.Schema, t.Table) || slices.ContainsFunc(t.PartitionsBelowFull, func(s string) bool { return cannotPaste(s) }) {
			p.decide = append(p.decide, fmt.Sprintf("Not in the block: %s is not at REPLICA IDENTITY FULL, and its name, or the name of one of its partitions, has a character that cannot be pasted in a terminal. Run ALTER TABLE ... REPLICA IDENTITY FULL on it by hand.", quotedTable(t)))
			continue
		}
		ids = append(ids, t)
	}
	if len(in.Identities) > 0 {
		p.covers[replicaIdentityCheck] = true
		p.covers[identityKeyCheck] = true
	}
	g := splitGenerated(in.Generated)
	stmts, _, _ := notFullStatements(ids, g)
	for _, s := range stmts {
		if strings.HasPrefix(s, "ALTER PUBLICATION ") {
			p.pubSet = appendNew(p.pubSet, s)
		} else {
			p.full = append(p.full, s)
		}
	}
	for _, t := range ids {
		k := genKey{t.Schema, t.Table}
		if len(g.virtualCols[k]) == 0 {
			continue
		}
		p.decide = append(p.decide, fmt.Sprintf("Decide: %s has a VIRTUAL generated column (%s), which no publication can publish, so the block leaves it as it is: at REPLICA IDENTITY FULL, PostgreSQL 18 would refuse the UPDATE and DELETE your application runs on it. Either make the column STORED, or take the table out of the publication %s.",
			quotedTable(t), quotedList(g.virtualCols[k]), quotedList(g.virtualPubs[k])))
	}

	// Tables at FULL whose generated column a publication leaves out: on
	// PostgreSQL 18 the application cannot UPDATE or DELETE their rows now.
	if len(in.GeneratedAtFull) > 0 {
		p.covers[generatedColumnsCheck] = true
		var blocked []string
		for _, c := range in.GeneratedAtFull {
			if c.Virtual {
				blocked = appendNew(blocked, qualified(c.Schema, c.Table))
				continue
			}
			p.pubSet = appendNew(p.pubSet, "ALTER PUBLICATION "+pgx.Identifier{c.Publication}.Sanitize()+" SET (publish_generated_columns = stored);")
		}
		for _, t := range blocked {
			p.decide = append(p.decide, fmt.Sprintf("Decide, now: your application cannot UPDATE or DELETE rows of %s. It is at REPLICA IDENTITY FULL and has a VIRTUAL generated column, which no publication can publish. Either make the column STORED, or put the table back at REPLICA IDENTITY DEFAULT (if it has a primary key) and take it out of the publications.", t))
		}
	}

	if len(in.Deferrable) > 0 {
		p.covers[deferrableKeysCheck] = true
		for _, k := range in.Deferrable {
			name := qualified(k.Schema, k.Table)
			con := pgx.Identifier{k.Constraint}.Sanitize()
			p.decide = append(p.decide, fmt.Sprintf("Decide: %s has a DEFERRABLE primary key (%s), which can hold one value twice inside a transaction, and DBTrail keeps its copy by key. Either make it NOT DEFERRABLE, or take the table out of the publication %s.",
				name, con, pubName(in)))
		}
	}

	var acc pgcapture.ReadAccess
	acc.Role = in.Access.Role
	for _, t := range in.Access.Unreadable {
		if cannotPaste(t.Schema, t.Table) {
			p.decide = append(p.decide, fmt.Sprintf("Not in the block: the role %s cannot read %s, whose name has a character that cannot be pasted in a terminal. Grant it SELECT by hand.", pgx.Identifier{acc.Role}.Sanitize(), qualified(t.Schema, t.Table)))
			continue
		}
		acc.Unreadable = append(acc.Unreadable, t)
	}
	if len(in.Access.Unreadable) > 0 {
		p.covers[readAccessCheck] = true
	}
	if len(acc.Unreadable) > 0 {
		p.grant(acc)
	}
}

// grant writes the grants acc lacks.
func (p *fixParts) grant(acc pgcapture.ReadAccess) {
	p.grants = acc.GrantsAll()
	if acc.WholeSchemas() {
		p.decide = append(p.decide, "The block grants SELECT on every table of each schema it names, because DBTrail cannot read many of them. For less, write one GRANT SELECT per table in its place.")
	}
}

// rdsHostRE reads an Amazon RDS endpoint: the instance's name (or the
// cluster's, with the cluster- label) and the region.
var rdsHostRE = regexp.MustCompile(`^([a-z][a-z0-9-]*)\.(cluster-(?:ro-|custom-)?)?[a-z0-9]+\.([a-z0-9-]+)\.rds\.amazonaws\.com(?:\.cn)?\.?$`)

// serverSettings writes the part of the block that is not SQL in one
// transaction: settings of the server, which ALTER SYSTEM (or, on RDS and
// Aurora, the parameter group) changes. A restart or a reboot is a short
// outage, often on another machine, so it is written as text to follow
// when the server can stop, never as a line that runs on paste.
func (p *fixParts) serverSettings(in fixInput) {
	if !in.WalNotLogical {
		return
	}
	p.covers["wal_level = logical"] = true
	switch in.Kind {
	case pgcapture.SourceRDS, pgcapture.SourceAurora:
		p.awsLines(in)
	case pgcapture.SourceCloudSQL:
		p.after = append(p.after, "Google Cloud SQL: turn on the flag cloudsql.logical_decoding of the instance, which restarts it. With gcloud, list the other flags of the instance too: --database-flags replaces them all.")
	case pgcapture.SourceAzure:
		p.after = append(p.after, "Azure Database for PostgreSQL: set the server parameter wal_level to logical, then restart the server.")
	default:
		p.server = append(p.server,
			"PGDATABASE="+shQuote(in.Database)+` psql -X -c "ALTER SYSTEM SET wal_level = 'logical'"`)
		p.after = append(p.after, "PostgreSQL reads wal_level when it starts. Restart it on the machine where it runs, when it can stop for a few seconds, for example: sudo systemctl restart postgresql")
	}
}

// awsLines turns on logical replication in the parameter group of an RDS
// instance or an Aurora cluster: the group the server has, unless it is a
// default one (default groups cannot be changed), in which case a group of
// DBTrail's own is made and attached. The reboot is text to follow. An RDS
// instance takes its new group at once without --apply-immediately, which
// would also apply every change left for its maintenance window.
func (p *fixParts) awsLines(in fixInput) {
	aurora := in.Kind == pgcapture.SourceAurora
	name, cluster, region := "", false, ""
	if m := rdsHostRE.FindStringSubmatch(strings.ToLower(in.Host)); m != nil {
		name, cluster, region = m[1], m[2] != "", m[3]
	}
	reg := ""
	if region != "" {
		reg = " --region " + region
	}
	major := in.Version / 10000
	params := `"ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot"`
	s := &p.server
	if !aurora {
		p.decide = append(p.decide, "Amazon RDS: logical replication is turned on in the parameter group of the instance, so the block has aws commands too. Run it where the AWS command line works for your account.")
		if name == "" {
			p.decide = append(p.decide, "Put the name of the instance between the quotes of DB=''. This lists the instances with their addresses: aws rds describe-db-instances --query 'DBInstances[].[DBInstanceIdentifier,Endpoint.Address]' --output text")
			*s = append(*s, "DB=''")
		} else {
			*s = append(*s, "DB="+shQuote(name))
		}
		*s = append(*s,
			`G=$(aws rds describe-db-instances`+reg+` --db-instance-identifier "$DB" --query 'DBInstances[0].DBParameterGroups[0].DBParameterGroupName' --output text)`,
			`case "$G" in default.*)`,
			`  aws rds describe-db-parameter-groups`+reg+` --db-parameter-group-name dbtrail-logical >/dev/null 2>&1 ||`,
			fmt.Sprintf(`    aws rds create-db-parameter-group%s --db-parameter-group-name dbtrail-logical --db-parameter-group-family postgres%d --description "DBTrail: logical replication"`, reg, major),
			`  aws rds modify-db-instance`+reg+` --db-instance-identifier "$DB" --db-parameter-group-name dbtrail-logical >/dev/null && G=dbtrail-logical ;;`,
			`esac`,
			`[ -n "$G" ] && aws rds modify-db-parameter-group`+reg+` --db-parameter-group-name "$G" --parameters `+params)
		p.after = append(p.after, `It takes effect when the instance reboots, a short outage. When it can stop for a moment, in the same terminal: aws rds wait db-instance-available`+reg+` --db-instance-identifier "$DB" && aws rds reboot-db-instance`+reg+` --db-instance-identifier "$DB"`)
		return
	}
	p.decide = append(p.decide, "Amazon Aurora: logical replication is turned on in the parameter group of the cluster, so the block has aws commands too. Run it where the AWS command line works for your account.")
	switch {
	case name != "" && cluster:
		*s = append(*s, "CL="+shQuote(name))
	case name != "":
		*s = append(*s, `CL=$(aws rds describe-db-instances`+reg+` --db-instance-identifier `+shQuote(name)+` --query 'DBInstances[0].DBClusterIdentifier' --output text)`)
	default:
		p.decide = append(p.decide, "Put the name of the cluster between the quotes of CL=''. This lists the clusters with their addresses: aws rds describe-db-clusters --query 'DBClusters[].[DBClusterIdentifier,Endpoint]' --output text")
		*s = append(*s, "CL=''")
	}
	*s = append(*s,
		`G=$(aws rds describe-db-clusters`+reg+` --db-cluster-identifier "$CL" --query 'DBClusters[0].DBClusterParameterGroup' --output text)`,
		`case "$G" in default.*)`,
		`  aws rds describe-db-cluster-parameter-groups`+reg+` --db-cluster-parameter-group-name dbtrail-logical >/dev/null 2>&1 ||`,
		fmt.Sprintf(`    aws rds create-db-cluster-parameter-group%s --db-cluster-parameter-group-name dbtrail-logical --db-parameter-group-family aurora-postgresql%d --description "DBTrail: logical replication"`, reg, major),
		`  aws rds modify-db-cluster`+reg+` --db-cluster-identifier "$CL" --db-cluster-parameter-group-name dbtrail-logical --apply-immediately >/dev/null && G=dbtrail-logical ;;`,
		`esac`,
		`[ -n "$G" ] && aws rds modify-db-cluster-parameter-group`+reg+` --db-cluster-parameter-group-name "$G" --parameters `+params)
	p.after = append(p.after, `It takes effect when the instances of the cluster reboot, a short outage. When it can stop for a moment, reboot the writer, then each reader: aws rds reboot-db-instance`+reg+` --db-instance-identifier <instance>`)
}

// fixFor makes the block of a report with a failure, over the checks'
// connection. failing names the checks that failed or warned; a block is
// given only when it holds the remedy of at least one that failed.
func fixFor(ctx context.Context, conn *pgx.Conn, cfg PGDoctorConfig, filters event.Filters, walNotLogical bool, failed, warned map[string]bool) FixBlock {
	in, err := collectFix(ctx, conn, cfg, filters, walNotLogical)
	if errors.Is(err, errFixTooOld) {
		return FixBlock{}
	}
	if err != nil {
		return FixBlock{Notes: []string{"DBTrail could not put the fixes together in one block (" + oneLine(err.Error()) + "), so each check says its own."}}
	}
	return keepFix(renderFix(in), failed, warned)
}

// keepFix keeps, of the checks a block covers, the ones that failed or
// warned, and the block only when it holds the remedy of one that failed
// (a block for a warning alone, under a failure it does not fix, would read
// as the fix of that failure) and has something to run (each check then says
// its own remedy, which says more). Pure.
func keepFix(f FixBlock, failed, warned map[string]bool) FixBlock {
	var kept []string
	anyFailed := false
	for _, c := range f.Covers {
		if failed[c] || warned[c] {
			kept = append(kept, c)
			anyFailed = anyFailed || failed[c]
		}
	}
	if !anyFailed || f.Script == "" {
		return FixBlock{}
	}
	f.Covers = kept
	return f
}
