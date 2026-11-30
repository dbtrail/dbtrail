package pgcapture

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
)

// What `server add` reads to print one block that fixes a source's setup
// (pgstreamrun's fix block). Every query here only reads the catalog: the
// block is printed for a person to run, and DBTrail runs none of it.

// FixLeaf is a partition of a FixCandidate that is not partitioned itself.
type FixLeaf struct {
	Schema, Table string
	// Identity is pg_class.relreplident of the partition.
	Identity string
	// NoUsage and NoSelect: what the session's role lacks to read it, as
	// ReadAccess says it (UnreadableTable).
	NoUsage, NoSelect bool
}

// FixCandidate is a table a publication that does not exist yet would list:
// an ordinary or partitioned table at the top of its tree, logged, not owned
// by an extension, in a schema that is not PostgreSQL's own.
type FixCandidate struct {
	Schema, Table string
	Partitioned   bool
	// Identity is pg_class.relreplident: "d" default, "n" nothing, "f" full,
	// "i" index.
	Identity          string
	NoUsage, NoSelect bool
	// DeferrableKey names the primary-key constraint when it is DEFERRABLE.
	DeferrableKey string
	// Stored and Virtual name the generated columns of each kind (VIRTUAL
	// exists from PostgreSQL 18 on).
	Stored, Virtual []string
	// Leaves are the partitions a publication of the table lists, for a
	// partitioned one.
	Leaves []FixLeaf
}

// The privilege expression of readAccessQuery, for relation c in namespace n.
const fixSelectExpr = `COALESCE(has_table_privilege(c.oid, 'SELECT'), true)
	       OR (EXISTS (SELECT 1 FROM pg_attribute a
	                   WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '')
	           AND NOT EXISTS (SELECT 1 FROM pg_attribute a
	                   WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
	                     AND NOT COALESCE(has_column_privilege(c.oid, a.attnum, 'SELECT'), true)))`

// fixScope keeps the tables a new publication would list: ordinary and
// partitioned, at the top of their tree, logged (PostgreSQL refuses an
// UNLOGGED or TEMPORARY table in a publication), not part of an extension,
// and outside PostgreSQL's own schemas.
const fixScope = `c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relpersistence = 'p'
	  AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname !~ '^pg_'
	  AND NOT EXISTS (SELECT 1 FROM pg_depend d
	                  WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')`

const fixCandidatesQuery = `
	SELECT n.nspname::text, c.relname::text, c.relkind = 'p', c.relreplident::text,
	       COALESCE(has_schema_privilege(n.oid, 'USAGE'), true),
	       ` + fixSelectExpr + `,
	       COALESCE((SELECT con.conname::text FROM pg_constraint con
	                 WHERE con.conrelid = c.oid AND con.contype = 'p' AND con.condeferrable LIMIT 1), ''),
	       COALESCE((SELECT array_agg(a.attname::text ORDER BY a.attnum) FROM pg_attribute a
	                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = 's'), '{}')::text[],
	       COALESCE((SELECT array_agg(a.attname::text ORDER BY a.attnum) FROM pg_attribute a
	                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = 'v'), '{}')::text[]
	FROM pg_class c
	JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE ` + fixScope + `
	ORDER BY 1, 2`

// fixLeavesQuery lists, for each partitioned table fixScope keeps, its
// partitions that are not partitioned themselves: what a publication of the
// table lists in pg_publication_tables (measured on PostgreSQL 16 and 18,
// each partition under its own schema).
const fixLeavesQuery = `
	SELECT n.nspname::text, rc.relname::text, ln.nspname::text, c.relname::text, c.relreplident::text,
	       COALESCE(has_schema_privilege(ln.oid, 'USAGE'), true),
	       ` + fixSelectExpr + `
	FROM pg_class rc
	JOIN pg_namespace n ON n.oid = rc.relnamespace
	CROSS JOIN LATERAL pg_partition_tree(rc.oid) t
	JOIN pg_class c ON c.oid = t.relid
	JOIN pg_namespace ln ON ln.oid = c.relnamespace
	WHERE rc.relkind = 'p' AND NOT rc.relispartition AND rc.relpersistence = 'p'
	  AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname !~ '^pg_'
	  AND NOT EXISTS (SELECT 1 FROM pg_depend d
	                  WHERE d.classid = 'pg_class'::regclass AND d.objid = rc.oid AND d.deptype = 'e')
	  AND t.isleaf AND t.relid <> rc.oid
	ORDER BY 1, 2, 3, 4`

// QueryFixCandidates lists the tables a new publication would list, with
// what the block needs to know of each: its replica identity and its
// partitions', what the session's role may read, a deferrable primary key,
// and its generated columns. Read only.
func QueryFixCandidates(ctx context.Context, conn *pgx.Conn) ([]FixCandidate, error) {
	rows, err := conn.Query(ctx, fixCandidatesQuery)
	if err != nil {
		return nil, fmt.Errorf("pgcapture: listing the tables a publication would hold: %w", err)
	}
	var out []FixCandidate
	index := map[[2]string]int{}
	for rows.Next() {
		var c FixCandidate
		var usage, sel bool
		if err := rows.Scan(&c.Schema, &c.Table, &c.Partitioned, &c.Identity, &usage, &sel, &c.DeferrableKey, &c.Stored, &c.Virtual); err != nil {
			rows.Close()
			return nil, fmt.Errorf("pgcapture: listing the tables a publication would hold: %w", err)
		}
		c.NoUsage, c.NoSelect = !usage, !sel
		index[[2]string{c.Schema, c.Table}] = len(out)
		out = append(out, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgcapture: listing the tables a publication would hold: %w", err)
	}
	leaves, err := conn.Query(ctx, fixLeavesQuery)
	if err != nil {
		return nil, fmt.Errorf("pgcapture: listing the partitions a publication would hold: %w", err)
	}
	defer leaves.Close()
	for leaves.Next() {
		var rs, rt string
		var l FixLeaf
		var usage, sel bool
		if err := leaves.Scan(&rs, &rt, &l.Schema, &l.Table, &l.Identity, &usage, &sel); err != nil {
			return nil, fmt.Errorf("pgcapture: listing the partitions a publication would hold: %w", err)
		}
		l.NoUsage, l.NoSelect = !usage, !sel
		// A partitioned table created between the two queries is not in
		// out: its partitions are left with it.
		if i, ok := index[[2]string{rs, rt}]; ok {
			out[i].Leaves = append(out[i].Leaves, l)
		}
	}
	if err := leaves.Err(); err != nil {
		return nil, fmt.Errorf("pgcapture: listing the partitions a publication would hold: %w", err)
	}
	return out, nil
}

// StoredUnpublished is a table that a publication lists while leaving out
// one of its STORED generated columns.
type StoredUnpublished struct {
	Publication, Schema, Table string
}

// QueryStoredUnpublished lists, across every publication, the tables whose
// STORED generated columns the publication does not publish. On PostgreSQL
// 18 such a table refuses the application's UPDATE and DELETE once it is at
// REPLICA IDENTITY FULL, whichever publication leaves the column out. Empty
// before 18, which has no such rule.
func QueryStoredUnpublished(ctx context.Context, conn *pgx.Conn) ([]StoredUnpublished, error) {
	var version int
	if err := conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		return nil, fmt.Errorf("pgcapture: reading server_version_num: %w", err)
	}
	if version < pgGeneratedRuleVersion {
		return nil, nil
	}
	rows, err := conn.Query(ctx, `
		SELECT DISTINCT pt.pubname::text, pt.schemaname::text, pt.tablename::text
		FROM pg_publication_tables pt
		JOIN pg_namespace n ON n.nspname = pt.schemaname
		JOIN pg_class c ON c.relname = pt.tablename AND c.relnamespace = n.oid
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = 's'
		WHERE NOT (a.attname = ANY (pt.attnames))
		ORDER BY 1, 2, 3`)
	if err != nil {
		return nil, fmt.Errorf("pgcapture: reading the generated columns publications leave out: %w", err)
	}
	defer rows.Close()
	var out []StoredUnpublished
	for rows.Next() {
		var s StoredUnpublished
		if err := rows.Scan(&s.Publication, &s.Schema, &s.Table); err != nil {
			return nil, fmt.Errorf("pgcapture: reading the generated columns publications leave out: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgcapture: reading the generated columns publications leave out: %w", err)
	}
	return out, nil
}

// PublicationShape is what the fix block needs to know of a publication.
type PublicationShape struct {
	Exists bool
	// MissingOps names the row operations among insert, update and delete it
	// does not publish.
	MissingOps []string
	NoTruncate bool
	// Restricted names, as schema.table, the tables it publishes with a row
	// filter or a column list.
	Restricted []string
}

// QueryPublicationShape reads publication's catalog row and its restricted
// tables. Read only.
func QueryPublicationShape(ctx context.Context, conn *pgx.Conn, publication string) (PublicationShape, error) {
	var s PublicationShape
	var ins, upd, del, trunc bool
	err := conn.QueryRow(ctx, `SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_publication WHERE pubname = $1`, publication).Scan(&ins, &upd, &del, &trunc)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, nil
	}
	if err != nil {
		return s, fmt.Errorf("pgcapture: reading publication %q: %w", publication, err)
	}
	s.Exists = true
	s.MissingOps = missingPublishedOps(ins, upd, del)
	s.NoTruncate = !trunc
	restricted, err := publicationRestrictedTables(ctx, conn, publication)
	if err != nil {
		return s, err
	}
	for _, r := range restricted {
		s.Restricted = append(s.Restricted, r.name)
	}
	sort.Strings(s.Restricted)
	return s, nil
}

// SourceKind is where the source runs, as its catalog says it. Each signal
// is a role or a function the provider creates, or a setting it adds; a
// server with none of them is taken as one's own.
type SourceKind string

const (
	SourceSelfHosted SourceKind = "self-hosted"
	SourceRDS        SourceKind = "rds"
	SourceAurora     SourceKind = "aurora"
	SourceCloudSQL   SourceKind = "cloudsql"
	SourceAzure      SourceKind = "azure"
)

// QuerySourceKind reads which provider the source is on. Aurora is asked
// first: it has the RDS roles too.
func QuerySourceKind(ctx context.Context, conn *pgx.Conn) (SourceKind, error) {
	var aurora, rds, cloudsql, azure bool
	err := conn.QueryRow(ctx, `SELECT
		EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'aurora_version' AND pronamespace = 'pg_catalog'::regnamespace),
		current_setting('rds.logical_replication', true) IS NOT NULL
		  OR EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rds_superuser'),
		EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cloudsqlsuperuser'),
		EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'azure_pg_admin')`).Scan(&aurora, &rds, &cloudsql, &azure)
	if err != nil {
		return "", fmt.Errorf("pgcapture: reading where the source runs: %w", err)
	}
	switch {
	case aurora:
		return SourceAurora, nil
	case rds:
		return SourceRDS, nil
	case cloudsql:
		return SourceCloudSQL, nil
	case azure:
		return SourceAzure, nil
	}
	return SourceSelfHosted, nil
}

// GrantsAll is Grants with nothing cut: every statement, for a block that
// is run as it is printed. Pure.
func (a ReadAccess) GrantsAll() []string { return a.grants(-1) }
