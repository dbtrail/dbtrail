package pgcapture

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// FixTable is a table, or a partition of one, as the fix block of `server
// add` (pgstreamrun.FixFor) needs to know it.
type FixTable struct {
	Schema, Table         string
	RootSchema, RootTable string // the table at the top of its partition tree, itself for any other
	Published             bool   // by the server's publication
	Full                  bool
	NoUsage, NoSelect     bool
	// LeftOut is why the block must not touch the table's partition tree;
	// empty when it can. Anything here is for the person to decide: at REPLICA
	// IDENTITY FULL PostgreSQL would refuse the application's UPDATE and
	// DELETE, or another reader of the table would receive something else.
	LeftOut string
}

const fixTablesQuery = `
WITH other AS MATERIALIZED (SELECT DISTINCT schemaname, tablename FROM pg_publication_tables WHERE pubname <> $1),
mine AS MATERIALIZED (SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1),
rel AS MATERIALIZED (
	SELECT c.oid, n.nspname, c.relname, c.relpersistence, COALESCE(pg_partition_root(c.oid)::oid, c.oid) AS root,
	       c.relreplident = 'f' AS isfull, (n.nspname, c.relname) IN (SELECT schemaname, tablename FROM mine) AS published,
	       NOT COALESCE(has_schema_privilege(n.oid, 'USAGE'), true) AS nousage,
	       NOT COALESCE(has_table_privilege(c.oid, 'SELECT'), true) AS noselect,
	       CASE
	       WHEN EXISTS (SELECT 1 FROM pg_publication_rel r WHERE r.prrelid = c.oid AND (r.prattrs IS NOT NULL OR r.prqual IS NOT NULL))
	         THEN 'a publication has it with a column list or a row filter'
	       WHEN (n.nspname, c.relname) IN (SELECT schemaname, tablename FROM other)
	         OR EXISTS (SELECT 1 FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid WHERE r.prrelid = c.oid AND p.pubname <> $1)
	         THEN 'another publication has it, so what its readers receive would change'
	       WHEN current_setting('server_version_num')::int >= 180000
	         AND EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated <> '')
	         THEN 'it has a generated column, with which PostgreSQL 18 can refuse the UPDATE and DELETE of the application'
	       WHEN EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p' AND k.condeferrable)
	         THEN 'its primary key is DEFERRABLE'
	       WHEN EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_class ch ON ch.oid = i.inhrelid
	                    WHERE c.oid IN (i.inhparent, i.inhrelid) AND NOT ch.relispartition)
	         THEN 'it is part of a table inheritance (INHERITS)'
	       WHEN c.relkind = 'p' AND NOT EXISTS (SELECT 1 FROM pg_index x WHERE x.indrelid = c.oid AND x.indisprimary)
	         THEN 'it is partitioned and has no primary key, so PostgreSQL would refuse UPDATE and DELETE on each new partition'
	       WHEN c.relkind = 'p' AND EXISTS (SELECT 1 FROM pg_partition_tree(c.oid) t JOIN pg_class l ON l.oid = t.relid
	                                        WHERE l.relkind NOT IN ('r', 'p') OR l.relpersistence <> 'p')
	         THEN 'one of its partitions is foreign or unlogged'
	       END AS leftout
	FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE c.relkind IN ('r', 'p') AND n.nspname <> 'information_schema' AND n.nspname !~ '^pg_'
	  AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e'))
SELECT r.nspname::text, r.relname::text, t.nspname::text, t.relname::text, r.published, r.isfull, r.nousage, r.noselect,
       COALESCE(min(r.leftout) OVER (PARTITION BY r.root), '')
FROM rel r JOIN rel t ON t.oid = r.root
WHERE t.relpersistence = 'p'
ORDER BY 3, 4, r.oid <> r.root, 1, 2`

// QueryFixTables lists the database's tables and partitions, logged and
// outside PostgreSQL's own schemas and extensions, each tree's root first.
// It only reads the catalog.
func QueryFixTables(ctx context.Context, conn *pgx.Conn, publication string) ([]FixTable, error) {
	rows, err := conn.Query(ctx, fixTablesQuery, publication)
	if err != nil {
		return nil, fmt.Errorf("pgcapture: listing the tables to capture: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[FixTable])
}

// QueryOwnServer reports whether nothing in the catalog says the source is a
// provider's (RDS, Aurora, Cloud SQL, Azure). Each sign is a role or a setting
// the provider makes.
func QueryOwnServer(ctx context.Context, conn *pgx.Conn) (bool, error) {
	var own bool
	err := conn.QueryRow(ctx, `SELECT current_setting('rds.logical_replication', true) IS NULL
		AND NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN ('rds_superuser', 'rdsadmin', 'cloudsqlsuperuser', 'azure_pg_admin'))`).Scan(&own)
	return own, err
}
