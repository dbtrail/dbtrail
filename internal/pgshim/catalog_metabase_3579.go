package pgshim

import (
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// The catalog statements Metabase 0.57 sends as it syncs a PostgreSQL
// database (#3579), seen on the test box (testdata/catalog_3579_metabase.sql):
// the ones its PostgreSQL JDBC driver (42.7, newer than the one #2769 saw)
// writes for DatabaseMetaData, and the ones Metabase writes itself. They are
// answered from the copy's catalog like the others (catalog.go): never sent
// to the source, and never refused for the words in them.

// jdbcColumnRows answers JDBC's getColumns: m[0] the conditions on the
// schema and the table, m[1] an optional LIKE on the column.
func jdbcColumnRows(v *catalogView, m []string) ([][]any, *pgErr) {
	f, perr := relFilterOf(strings.TrimPrefix(strings.TrimSpace(m[0]), "and "))
	if perr != nil {
		return nil, perr
	}
	colRe, perr := optionalLike(m[1], "attname")
	if perr != nil {
		return nil, perr
	}
	var out [][]any
	for i := range v.rels {
		r := &v.rels[i]
		if r.kind != 'r' || !f.keep(v, r) {
			continue
		}
		for n, c := range r.table.Columns {
			if colRe != nil && !colRe.MatchString(c.Name) {
				continue
			}
			t, info, _ := typeOf(c)
			out = append(out, []any{r.schema, r.name, c.Name, t.oid, c.NotNull, int(t.typmod), info.length, -1, n + 1,
				nullIfEmpty(c.Identity), nil, nullIfEmpty(c.Default), nil, uint32(0), byte('b')})
		}
	}
	return out, nil
}

// withDatabase is rows with the database's name in front of each.
func withDatabase(v *catalogView, rows [][]any) [][]any {
	for i, r := range rows {
		rows[i] = append([]any{v.database}, r...)
	}
	return rows
}

// literalList reads a list of string literals separated by commas ('a',
// 'b'): what Metabase's IN ($n) is once its arguments are written in. ok is
// false for anything else.
func literalList(w string) ([]string, bool) {
	w = strings.TrimSpace(w)
	if w == "" {
		return nil, false
	}
	var out []string
	for {
		m := literalHead.FindStringSubmatch(w)
		if m == nil {
			return nil, false
		}
		out = append(out, unquote(m[1]))
		w = strings.TrimSpace(w[len(m[0]):])
		if w == "" {
			return out, true
		}
		if w[0] != ',' {
			return nil, false
		}
		w = w[1:]
	}
}

var literalHead = regexp.MustCompile(`^\s*` + litRe + `\s*`)

// mustBe refuses a statement whose fixed argument is not the one Metabase
// sends: the answer is built for that value alone. The argument is one
// string literal whose value is want, or want written as a number: a
// literal whose value carries quotes of its own around ^pg_ is not ^pg_.
func mustBe(arg, want string) *pgErr {
	if arg == want || singleLiteral.MatchString(arg) && unquote(arg) == want {
		return nil
	}
	return catalogRefusal
}

var singleLiteral = regexp.MustCompile(`^` + litRe + `$`)

// metabaseSystemSchemas is the condition Metabase writes for the schemas
// whose columns and foreign keys it does not read (c.table_schema !~
// '^information_schema|catalog_history|pg_'): applied as PostgreSQL applies
// it, the last two alternatives anywhere in the name (app_pg_data is out).
var metabaseSystemSchemas = regexp.MustCompile(`^information_schema|catalog_history|pg_`)

// metabaseTables is the copy's tables whose schema is in the list, by schema
// and name.
func metabaseTables(v *catalogView, schemas []string) []*catalogRel {
	in := map[string]bool{}
	for _, s := range schemas {
		in[s] = true
	}
	var out []*catalogRel
	for i := range v.rels {
		if r := &v.rels[i]; r.kind == 'r' && in[r.schema] {
			out = append(out, r)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].schema != out[j].schema {
			return out[i].schema < out[j].schema
		}
		return out[i].name < out[j].name
	})
	return out
}

// attnumPairs reads pgjdbc's list of (table OID, column number) pairs:
// select 16385 as oid, 1 as attnum union all select 16385, 2 ...
var (
	attnumFirst = regexp.MustCompile(`^select (\d+) as oid, ?(\d+) as attnum`)
	attnumMore  = regexp.MustCompile(`^ union all select (\d+), ?(\d+)`)
	oidList     = regexp.MustCompile(`^\d+(?:, ?\d+)*$`)
)

func attnumPairs(w string) ([][2]uint32, bool) {
	m := attnumFirst.FindStringSubmatch(w)
	if m == nil {
		return nil, false
	}
	var out [][2]uint32
	for {
		oid, ok1 := oidArg(m[1])
		n, ok2 := oidArg(m[2])
		if !ok1 || !ok2 || n < 1 || n > 1<<15-1 {
			return nil, false
		}
		out = append(out, [2]uint32{oid, n})
		w = w[len(m[0]):]
		if w == "" {
			return out, true
		}
		if m = attnumMore.FindStringSubmatch(w); m == nil {
			return nil, false
		}
	}
}

// sameOIDs reports whether list, pgjdbc's "c.oid in (...)", names exactly the
// tables of its pairs: the two parts are written from one list of columns.
func sameOIDs(pairs [][2]uint32, list string) bool {
	if !oidList.MatchString(list) {
		return false
	}
	want := map[uint32]bool{}
	for _, p := range pairs {
		want[p[0]] = true
	}
	got := map[uint32]bool{}
	for _, s := range strings.Split(list, ",") {
		oid, ok := oidArg(strings.TrimSpace(s))
		if !ok || !want[oid] {
			return false
		}
		got[oid] = true
	}
	return len(got) == len(want)
}

// columnByAttnum is the column of r at attnum as the source numbers it (its
// snapshot's Ordinal), nil when there is none the copy shows: a column the
// server hides is not one.
func columnByAttnum(r *catalogRel, attnum int) (CatalogColumn, bool) {
	if rec := r.table.Recorded; rec != nil && recordsOrdinals(r.table) {
		for _, rc := range rec.Columns {
			if rc.Ordinal != attnum {
				continue
			}
			// The name exactly as the source recorded it: the copy's own
			// matching (pgCopyCatalog) folds case, and a column it names
			// otherwise gets no row here, which says nothing of it rather
			// than something of another column.
			for _, c := range r.table.Columns {
				if c.Name == rc.Name {
					return c, true
				}
			}
			return CatalogColumn{}, false
		}
		return CatalogColumn{}, false
	}
	// No position recorded: the source's number for a column also counts
	// the dropped and the hidden ones, so it names none for certain here, and
	// no row is the answer (pgjdbc then knows nothing more of the column).
	return CatalogColumn{}, false
}

// recordsOrdinals says whether the snapshot recorded where each column sits.
func recordsOrdinals(t *CatalogTable) bool {
	for _, c := range t.Recorded.Columns {
		if c.Ordinal != 0 {
			return true
		}
	}
	return false
}

// autoIncrement is what Metabase and pgjdbc call an auto-increment column:
// an identity column, or one whose default takes a sequence's next value.
func autoIncrement(c CatalogColumn) bool {
	return c.Identity != "" || strings.Contains(c.Default, "nextval(")
}

// metabaseTablesStmt is the list of the tables of the schemas Metabase syncs,
// with the row estimate written as its version writes it and fixed the
// arguments before the schemas. The copy keeps no comment and no row
// estimate: both are NULL.
func metabaseTablesStmt(name, estimate string, fixed ...string) *catalogStmt {
	return &catalogStmt{name: name,
		text: `SELECT "n"."nspname" AS "schema", "c"."relname" AS "name", CASE "c"."relkind" WHEN 'r' THEN 'TABLE' WHEN 'p' THEN 'PARTITIONED TABLE' WHEN 'v' THEN 'VIEW' WHEN 'f' THEN 'FOREIGN TABLE' WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE NULL END AS "type", "d"."description" AS "description", ` + estimate + ` AS "estimated_row_count" FROM "pg_catalog"."pg_class" AS "c" INNER JOIN "pg_catalog"."pg_namespace" AS "n" ON "c"."relnamespace" = "n"."oid" LEFT JOIN "pg_catalog"."pg_description" AS "d" ON ("c"."oid" = "d"."objoid") AND ("d"."objsubid" = $n) AND ("d"."classoid" = 'pg_class'::regclass) LEFT JOIN "pg_stat_user_tables" AS "stat" ON ("n"."nspname" = "stat"."schemaname") AND ("c"."relname" = "stat"."relname") WHERE ("c"."relnamespace" = "n"."oid") AND ("n"."nspname" !~ $s) AND ("n"."nspname" <> $s) AND c.relkind in ('r', 'p', 'v', 'f', 'm') AND ("n"."nspname" IN ($w)) ORDER BY "type" ASC, "schema" ASC, "name" ASC`,
		cols: []catCol{{"schema", oidName}, {"name", oidName}, {"type", oidText}, {"description", oidText}, {"estimated_row_count", oidInt8}},
		rows: func(v *catalogView, m []string) ([][]any, *pgErr) {
			for i, want := range fixed {
				if perr := mustBe(m[i], want); perr != nil {
					return nil, perr
				}
			}
			schemas, ok := literalList(m[len(fixed)])
			if !ok {
				return nil, catalogRefusal
			}
			var out [][]any
			for _, r := range metabaseTables(v, schemas) {
				if strings.HasPrefix(r.schema, "pg_") || r.schema == "information_schema" {
					continue
				}
				out = append(out, []any{r.schema, r.name, "TABLE", nil, nil})
			}
			return out, nil
		},
	}
}

// metabaseColumnsStmt is the columns of the tables of the schemas Metabase
// syncs, and of their materialized views (the copy has none); byTable when
// the statement also lists the tables, once for each half.
func metabaseColumnsStmt(name, text string, byTable bool) *catalogStmt {
	return &catalogStmt{name: name,
		text: text,
		cols: []catCol{{"name", oidName}, {"database-type", oidText}, {"database-position", oidInt4}, {"table-schema", oidName}, {"table-name", oidName}, {"pk?", oidBool},
			{"field-comment", oidText}, {"database-required", oidBool}, {"database-default", oidVarchar}, {"database-is-auto-increment", oidBool}, {"database-is-generated", oidBool}, {"database-is-nullable", oidBool}},
		rows: func(v *catalogView, m []string) ([][]any, *pgErr) {
			if perr := mustBe(m[0], "ALWAYS"); perr != nil {
				return nil, perr
			}
			// m[1:] is the schemas (and the tables) of the first half, then the
			// same of the materialized views' half, whose list only has to read.
			lists := make([][]string, 0, 4)
			for _, w := range m[1:] {
				l, ok := literalList(w)
				if !ok {
					return nil, catalogRefusal
				}
				lists = append(lists, l)
			}
			var out [][]any
			for _, r := range metabaseTables(v, lists[0]) {
				if byTable && !slices.Contains(lists[1], r.name) {
					continue
				}
				if metabaseSystemSchemas.MatchString(r.schema) {
					continue
				}
				pk := map[string]bool{}
				for _, k := range r.table.PrimaryKey {
					pk[k] = true
				}
				for n, c := range r.table.Columns {
					_, info, _ := typeOf(c)
					auto := autoIncrement(c)
					required := (c.Default == "" || strings.EqualFold(c.Default, "null")) && c.NotNull && !auto
					out = append(out, []any{c.Name, info.name, sourcePosition(r, c.Name, n+1) - 1, r.schema, r.name, pk[c.Name], nil, required, nullIfEmpty(c.Default), auto, false, !c.NotNull})
				}
			}
			return out, nil
		},
	}
}

func metabaseCatalogStmts() []*catalogStmt {
	return []*catalogStmt{
		// ---- the PostgreSQL JDBC driver 42.7 (Metabase 0.57) ----
		{name: "JDBC 42.7 getSchemas",
			text: `SELECT nspname AS "TABLE_SCHEM", current_database() AS "TABLE_CATALOG" FROM pg_catalog.pg_namespace WHERE nspname <> 'pg_toast' AND (nspname !~ '^pg_temp_' OR nspname = (pg_catalog.current_schemas(true))[1]) AND (nspname !~ '^pg_toast_temp_' OR nspname = replace((pg_catalog.current_schemas(true))[1], 'pg_temp_', 'pg_toast_temp_'))$w ORDER BY "TABLE_SCHEM"`,
			cols: []catCol{{"TABLE_SCHEM", oidName}, {"TABLE_CATALOG", oidName}},
			rows: func(v *catalogView, m []string) ([][]any, *pgErr) {
				re, perr := optionalLike(m[0], "nspname")
				if perr != nil {
					return nil, perr
				}
				var out [][]any
				for _, sc := range v.schemas {
					if re == nil || re.MatchString(sc) {
						out = append(out, []any{sc, v.database})
					}
				}
				return out, nil
			}},
		{name: "JDBC 42.7 getColumns",
			text: `SELECT * FROM (SELECT current_database() AS current_database, n.nspname,c.relname,a.attname,a.atttypid,a.attnotnull OR (t.typtype = 'd' AND t.typnotnull) AS attnotnull,a.atttypmod,a.attlen,t.typtypmod,row_number() OVER (PARTITION BY a.attrelid ORDER BY a.attnum) AS attnum, nullif(a.attidentity, '') as attidentity,nullif(a.attgenerated, '') as attgenerated,pg_catalog.pg_get_expr(def.adbin, def.adrelid) AS adsrc,dsc.description,t.typbasetype,t.typtype FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_class c ON (c.relnamespace = n.oid) JOIN pg_catalog.pg_attribute a ON (a.attrelid=c.oid) JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid) LEFT JOIN pg_catalog.pg_attrdef def ON (a.attrelid=def.adrelid AND a.attnum = def.adnum) LEFT JOIN pg_catalog.pg_description dsc ON (c.oid=dsc.objoid AND a.attnum = dsc.objsubid) LEFT JOIN pg_catalog.pg_class dc ON (dc.oid=dsc.classoid AND dc.relname='pg_class') LEFT JOIN pg_catalog.pg_namespace dn ON (dc.relnamespace=dn.oid AND dn.nspname='pg_catalog') WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 AND NOT a.attisdropped$w) c WHERE true$w ORDER BY nspname,c.relname,attnum`,
			cols: []catCol{{"current_database", oidName}, {"nspname", oidName}, {"relname", oidName}, {"attname", oidName}, {"atttypid", oidOID}, {"attnotnull", oidBool}, {"atttypmod", oidInt4}, {"attlen", oidInt2}, {"typtypmod", oidInt4},
				{"attnum", oidInt8}, {"attidentity", oidChar}, {"attgenerated", oidChar}, {"adsrc", oidText}, {"description", oidText}, {"typbasetype", oidOID}, {"typtype", oidChar}},
			rows: func(v *catalogView, m []string) ([][]any, *pgErr) {
				rows, perr := jdbcColumnRows(v, m)
				return withDatabase(v, rows), perr
			}},
		{name: "JDBC 42.7 getPrimaryKeys",
			text: `SELECT        result.TABLE_CAT AS "TABLE_CAT",        result.TABLE_SCHEM AS "TABLE_SCHEM",        result.TABLE_NAME AS "TABLE_NAME",        result.COLUMN_NAME AS "COLUMN_NAME",        result.KEY_SEQ AS "KEY_SEQ",        result.PK_NAME AS "PK_NAME"FROM      (SELECT current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM,   ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME,   (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, ci.relname AS PK_NAME,   information_schema._pg_expandarray(i.indkey) AS KEYS, a.attnum AS A_ATTNUM, i.indnkeyatts as KEY_COUNT FROM pg_catalog.pg_class ct   JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid)   JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid)   JOIN pg_catalog.pg_index i ON ( a.attrelid = i.indrelid)   JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) WHERE true$w AND i.indisprimary  ) result where  result.A_ATTNUM = (result.KEYS).x AND result.KEY_SEQ <= KEY_COUNT  ORDER BY result.table_name, result.pk_name, result.key_seq`,
			cols: []catCol{{"TABLE_CAT", oidName}, {"TABLE_SCHEM", oidName}, {"TABLE_NAME", oidName}, {"COLUMN_NAME", oidName}, {"KEY_SEQ", oidInt4}, {"PK_NAME", oidName}},
			rows: func(v *catalogView, m []string) ([][]any, *pgErr) {
				f, perr := relFilterOf(strings.TrimPrefix(strings.TrimSpace(m[0]), "and "))
				if perr != nil {
					return nil, perr
				}
				var out [][]any
				for i := range v.rels {
					r := &v.rels[i]
					if r.kind != 'r' || !f.keep(v, r) {
						continue
					}
					for k, c := range r.table.PrimaryKey {
						out = append(out, []any{v.database, r.schema, r.name, c, k + 1, pkeyName(r.table)})
					}
				}
				sort.SliceStable(out, func(i, j int) bool { return out[i][2].(string) < out[j][2].(string) })
				return out, nil
			}},
		// The columns of a row a statement answered with a table's OID in
		// its row description (ResultSetMetaData's nullability and
		// auto-increment): the answers the source gives carry one.
		{name: "JDBC 42.7 result columns",
			text: `SELECT c.oid, a.attnum, a.attname, c.relname, n.nspname, a.attnotnull OR (t.typtype = 'd' AND t.typnotnull), a.attidentity != '' OR pg_catalog.pg_get_expr(d.adbin, d.adrelid) LIKE '%nextval(%' FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON (c.relnamespace = n.oid) JOIN pg_catalog.pg_attribute a ON (c.oid = a.attrelid) JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid) LEFT JOIN pg_catalog.pg_attrdef d ON (d.adrelid = a.attrelid AND d.adnum = a.attnum) JOIN ($w) vals ON (c.oid = vals.oid AND a.attnum = vals.attnum) where c.oid in ($w)`,
			cols: []catCol{{"oid", oidOID}, {"attnum", oidInt2}, {"attname", oidName}, {"relname", oidName}, {"nspname", oidName}, {"?column?", oidBool}, {"?column?", oidBool}},
			rows: func(v *catalogView, m []string) ([][]any, *pgErr) {
				pairs, ok := attnumPairs(m[0])
				if !ok || !sameOIDs(pairs, m[1]) {
					return nil, catalogRefusal
				}
				var out [][]any
				for _, p := range pairs {
					r := v.relByOID(strconv.FormatUint(uint64(p[0]), 10))
					if r == nil || r.kind != 'r' {
						continue
					}
					c, ok := columnByAttnum(r, int(p[1]))
					if !ok {
						continue
					}
					out = append(out, []any{r.oid, int(p[1]), c.Name, r.name, r.schema, c.NotNull, autoIncrementOrNull(c)})
				}
				return out, nil
			}},

		// ---- Metabase's own ----
		// Which tables the user may read, write and delete from: the port's
		// user reads every table of the copy, and writes none.
		{name: "Metabase table privileges",
			text: metabaseTablePrivileges,
			cols: []catCol{{"role", oidText}, {"schema", oidName}, {"table", oidName}, {"update", oidBool}, {"select", oidBool}, {"insert", oidBool}, {"delete", oidBool}},
			rows: func(v *catalogView, _ []string) ([][]any, *pgErr) {
				var out [][]any
				for _, r := range metabaseTables(v, v.schemas) {
					out = append(out, []any{nil, r.schema, r.name, false, true, false, false})
				}
				return out, nil
			}},
		metabaseTablesStmt("Metabase tables", `"stat"."n_live_tup"`, "0", "^pg_", "information_schema"),
		// Metabase 0.66 sends the same statement with a row estimate of 0 read
		// as unknown.
		metabaseTablesStmt("Metabase 0.66 tables", `NULLIF("stat"."n_live_tup", $n)`, "0", "0", "^pg_", "information_schema"),
		none("Metabase enum types", `SELECT nspname, typname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE t.oid IN (SELECT DISTINCT enumtypid FROM pg_enum e)`,
			catCol{"nspname", oidName}, catCol{"typname", oidName}),
		metabaseColumnsStmt("Metabase columns", metabaseColumns, false),
		// Metabase 0.66 asks for the comments of the materialized views' columns
		// too, and sends the statement again for the columns of one table: that one is
		// tried first, for the other's list of schemas would take in its tables.
		metabaseColumnsStmt("Metabase 0.66 columns of tables", metabaseColumns066Tables, true),
		metabaseColumnsStmt("Metabase 0.66 columns", metabaseColumns066, false),
		// The foreign keys of the schemas it syncs: the copy keeps none.
		schemaListed(none("Metabase foreign keys", `SELECT "fk_ns"."nspname" AS "fk-table-schema", "fk_table"."relname" AS "fk-table-name", "fk_column"."attname" AS "fk-column-name", "pk_ns"."nspname" AS "pk-table-schema", "pk_table"."relname" AS "pk-table-name", "pk_column"."attname" AS "pk-column-name" FROM "pg_constraint" AS "c" INNER JOIN "pg_class" AS "fk_table" ON "c"."conrelid" = "fk_table"."oid" INNER JOIN "pg_namespace" AS "fk_ns" ON "c"."connamespace" = "fk_ns"."oid" INNER JOIN "pg_attribute" AS "fk_column" ON "c"."conrelid" = "fk_column"."attrelid" INNER JOIN "pg_class" AS "pk_table" ON "c"."confrelid" = "pk_table"."oid" INNER JOIN "pg_namespace" AS "pk_ns" ON "pk_table"."relnamespace" = "pk_ns"."oid" INNER JOIN "pg_attribute" AS "pk_column" ON "c"."confrelid" = "pk_column"."attrelid" WHERE fk_ns.nspname !~ '^information_schema|catalog_history|pg_' AND ("c"."contype" = 'f'::char) AND ("fk_column"."attnum" = ANY(c.conkey)) AND ("pk_column"."attnum" = ANY(c.confkey)) AND ("fk_ns"."nspname" IN ($w)) ORDER BY "fk-table-schema" ASC, "fk-table-name" ASC`,
			catCol{"fk-table-schema", oidName}, catCol{"fk-table-name", oidName}, catCol{"fk-column-name", oidName}, catCol{"pk-table-schema", oidName}, catCol{"pk-table-name", oidName}, catCol{"pk-column-name", oidName})),
	}
}

const metabaseTablePrivileges = `with table_privileges as (
	 select
	   NULL as role,
	   t.schemaname as schema,
	   t.objectname as table,
	   pg_catalog.has_any_column_privilege(current_user, '"' || replace(t.schemaname, '"', '""') || '"' || '.' || '"' || replace(t.objectname, '"', '""') || '"',  'update') as update,
	   pg_catalog.has_any_column_privilege(current_user, '"' || replace(t.schemaname, '"', '""') || '"' || '.' || '"' || replace(t.objectname, '"', '""') || '"',  'select') as select,
	   pg_catalog.has_any_column_privilege(current_user, '"' || replace(t.schemaname, '"', '""') || '"' || '.' || '"' || replace(t.objectname, '"', '""') || '"',  'insert') as insert,
	   pg_catalog.has_table_privilege(     current_user, '"' || replace(t.schemaname, '"', '""') || '"' || '.' || '"' || replace(t.objectname, '"', '""') || '"',  'delete') as delete
	 from (
	   select schemaname, tablename as objectname from pg_catalog.pg_tables
	   union
	   select schemaname, viewname as objectname from pg_catalog.pg_views
	   union
	   select schemaname, matviewname as objectname from pg_catalog.pg_matviews
	 ) t
	 where t.schemaname !~ '^pg_'
	   and t.schemaname <> 'information_schema'
	   and pg_catalog.has_schema_privilege(current_user, t.schemaname, 'usage')
	)
	select t.*
	from table_privileges t`

const metabaseColumns = `SELECT "c"."column_name" AS "name", CASE WHEN "c"."udt_schema" IN ('public', 'pg_catalog') THEN FORMAT('%s', "c"."udt_name") ELSE FORMAT('"%s"."%s"', "c"."udt_schema", "c"."udt_name") END AS "database-type", "c"."ordinal_position" - 1 AS "database-position", "c"."table_schema" AS "table-schema", "c"."table_name" AS "table-name", "pk"."column_name" IS NOT NULL AS "pk?", COL_DESCRIPTION(CAST(CAST(FORMAT('%I.%I', CAST("c"."table_schema" AS TEXT), CAST("c"."table_name" AS TEXT)) AS REGCLASS) AS OID), "c"."ordinal_position") AS "field-comment", (("column_default" IS NULL) OR (LOWER("column_default") = 'null')) AND ("is_nullable" = 'NO') AND NOT ((("column_default" IS NOT NULL) AND ("column_default" LIKE '%nextval(%')) OR ("is_identity" <> 'NO')) AS "database-required", "column_default" AS "database-default", (("column_default" IS NOT NULL) AND ("column_default" LIKE '%nextval(%')) OR ("is_identity" <> 'NO') AS "database-is-auto-increment", "is_generated" = $s AS "database-is-generated", "is_nullable" = 'YES' AS "database-is-nullable" FROM "information_schema"."columns" AS "c" LEFT JOIN (SELECT "tc"."table_schema", "tc"."table_name", "kc"."column_name" FROM "information_schema"."table_constraints" AS "tc" INNER JOIN "information_schema"."key_column_usage" AS "kc" ON ("tc"."constraint_name" = "kc"."constraint_name") AND ("tc"."table_schema" = "kc"."table_schema") AND ("tc"."table_name" = "kc"."table_name") WHERE "tc"."constraint_type" = 'PRIMARY KEY') AS "pk" ON ("c"."table_schema" = "pk"."table_schema") AND ("c"."table_name" = "pk"."table_name") AND ("c"."column_name" = "pk"."column_name") WHERE c.table_schema !~ '^information_schema|catalog_history|pg_' AND ("c"."table_schema" IN ($w)) UNION ALL SELECT "pa"."attname" AS "name", CASE WHEN "ptn"."nspname" IN ('public', 'pg_catalog') THEN FORMAT('%s', "pt"."typname") ELSE FORMAT('"%s"."%s"', "ptn"."nspname", "pt"."typname") END AS "database-type", "pa"."attnum" - 1 AS "database-position", "pn"."nspname" AS "table-schema", "pc"."relname" AS "table-name", FALSE AS "pk?", NULL AS "field-comment", FALSE AS "database-required", NULL AS "database-default", FALSE AS "database-is-auto-increment", FALSE AS "database-is-generated", FALSE AS "database-is-nullable" FROM "pg_catalog"."pg_class" AS "pc" INNER JOIN "pg_catalog"."pg_namespace" AS "pn" ON "pn"."oid" = "pc"."relnamespace" INNER JOIN "pg_catalog"."pg_attribute" AS "pa" ON "pa"."attrelid" = "pc"."oid" INNER JOIN "pg_catalog"."pg_type" AS "pt" ON "pt"."oid" = "pa"."atttypid" INNER JOIN "pg_catalog"."pg_namespace" AS "ptn" ON "ptn"."oid" = "pt"."typnamespace" WHERE ("pc"."relkind" = 'm') AND ("pa"."attnum" >= 1) AND ("pn"."nspname" IN ($w)) ORDER BY "table-schema" ASC, "table-name" ASC, "database-position" ASC`

var (
	metabaseColumns066 = strings.Replace(metabaseColumns, `NULL AS "field-comment"`, `COL_DESCRIPTION("pc"."oid", "pa"."attnum") AS "field-comment"`, 1)

	metabaseColumns066Tables = strings.NewReplacer(
		`("c"."table_schema" IN ($w))`, `("c"."table_schema" IN ($w)) AND ("c"."table_name" IN ($w))`,
		`("pn"."nspname" IN ($w))`, `("pn"."nspname" IN ($w)) AND ("pc"."relname" IN ($w))`,
	).Replace(metabaseColumns066)
)

// schemaListed answers st as before only when its one argument is a list of
// schemas that reads: anything else is refused by name.
func schemaListed(st *catalogStmt) *catalogStmt {
	answer := st.rows
	st.rows = func(v *catalogView, m []string) ([][]any, *pgErr) {
		if _, ok := literalList(m[0]); !ok {
			return nil, catalogRefusal
		}
		return answer(v, m)
	}
	return st
}

// sourcePosition is a column's number on the source (attnum, which counts
// the dropped columns before it, as information_schema's ordinal_position
// does), as its snapshot recorded it; fallback when it recorded none.
func sourcePosition(r *catalogRel, name string, fallback int) int {
	if rec := r.table.Recorded; rec != nil {
		for _, rc := range rec.Columns {
			if rc.Name == name && rc.Ordinal > 0 {
				return rc.Ordinal
			}
		}
	}
	return fallback
}

// autoIncrementOrNull is the lookup's last column as PostgreSQL answers it:
// true for an identity column or a default that takes a sequence's next
// value, and NULL for a column with neither (its missing default makes the
// OR NULL).
func autoIncrementOrNull(c CatalogColumn) any {
	if c.Identity == "" && c.Default == "" {
		return nil
	}
	return autoIncrement(c)
}
