package pgshim

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// Metabase's sync (#3579): every catalog statement it was seen sending
// (testdata/catalog_3579_metabase.sql) is recognized and answered from the
// copy's catalog, never sent to the copy's engine nor to the source.

func metabaseStatements(t *testing.T) []string {
	t.Helper()
	return capturedStatements(t, "testdata/catalog_3579_metabase.sql", 9)
}

func capturedStatements(t *testing.T, file string, want int) []string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for i, block := range strings.Split(string(b), "\n====\n") {
		if i == 0 {
			continue // the header
		}
		if s := strings.TrimSpace(block); s != "" {
			out = append(out, s)
		}
	}
	if len(out) != want {
		t.Fatalf("%d captured statements, want %d", len(out), want)
	}
	return out
}

// metabaseCatalog is a copy shaped like the one Metabase synced: public's
// orders with a recorded shape (its columns' places on the source, the
// third one hidden from the copy), and a table in another schema.
func metabaseCatalog() []CatalogTable {
	return []CatalogTable{
		{Schema: "public", Name: "orders", OID: 16399, PrimaryKey: []string{"id"},
			Columns: []CatalogColumn{
				{Name: "id", Type: "BIGINT", NotNull: true, Default: "nextval('orders_id_seq'::regclass)"},
				{Name: "customer_id", Type: "INTEGER", NotNull: true},
				{Name: "total", Type: "DECIMAL(10,2)", NotNull: true},
				{Name: "created_at", Type: "TIMESTAMP WITH TIME ZONE"},
			},
			Recorded: &baseline.PGRelation{OID: 16399, Columns: []baseline.PGColumn{
				{Name: "id", Ordinal: 1}, {Name: "customer_id", Ordinal: 2}, {Name: "secret", Ordinal: 3},
				{Name: "total", Ordinal: 5}, {Name: "created_at", Ordinal: 6},
			}}},
		{Schema: "public", Name: "customers", OID: 16385, PrimaryKey: []string{"id"},
			Columns: []CatalogColumn{{Name: "id", Type: "INTEGER", NotNull: true, Identity: "d"}, {Name: "name", Type: "VARCHAR", NotNull: true, Default: "'x'::text"}}},
		{Schema: "sales", Name: "items", OID: 16390, PrimaryKey: []string{"sku"},
			Columns: []CatalogColumn{{Name: "sku", Type: "VARCHAR", NotNull: true}}},
	}
}

func answerOf(t *testing.T, v *catalogView, q string) (string, [][]any) {
	t.Helper()
	st, m := matchCatalog(catalogCanon(q))
	if st == nil {
		t.Fatalf("not recognized:\n%s", catalogCanon(q))
	}
	rows, perr := st.rows(v, m)
	if perr != nil {
		t.Fatalf("%s refused: %s", st.name, perr.msg)
	}
	return st.name, rows
}

func rowsText(rows [][]any) string {
	var out []string
	for _, r := range rows {
		cells := make([]string, len(r))
		for i, c := range r {
			if c == nil {
				cells[i] = "NULL"
			} else {
				cells[i] = string(catalogCell(c))
			}
		}
		out = append(out, strings.Join(cells, "|"))
	}
	return strings.Join(out, "\n")
}

func TestCatalog_metabaseStatementsAnswered_3579(t *testing.T) {
	v := testCatalogViewOf(metabaseCatalog())
	want := []string{
		// getSchemas: the copy's schemas, with the database.
		"public|orders\nsales|orders",
		// The privileges: read, never written.
		"NULL|public|customers|f|t|f|f\nNULL|public|orders|f|t|f|f\nNULL|sales|items|f|t|f|f",
		// public's tables, no comment and no row estimate.
		"public|customers|TABLE|NULL|NULL\npublic|orders|TABLE|NULL|NULL",
		// No enum.
		"",
		// public's columns: type, place on the source (orders' third is hidden,
		// its fourth dropped), key, required, default, auto-increment.
		"id|int4|0|public|customers|t|NULL|f|NULL|t|f|f\n" +
			"name|text|1|public|customers|f|NULL|f|'x'::text|f|f|f\n" +
			"id|int8|0|public|orders|t|NULL|f|nextval('orders_id_seq'::regclass)|t|f|f\n" +
			"customer_id|int4|1|public|orders|f|NULL|t|NULL|f|f|f\n" +
			"total|numeric|4|public|orders|f|NULL|t|NULL|f|f|f\n" +
			"created_at|timestamptz|5|public|orders|f|NULL|f|NULL|f|f|t",
		// getColumns of orders, with the database in front.
		"orders|public|orders|id|20|t|-1|8|-1|1|NULL|NULL|nextval('orders_id_seq'::regclass)|NULL|0|b\n" +
			"orders|public|orders|customer_id|23|t|-1|4|-1|2|NULL|NULL|NULL|NULL|0|b\n" +
			"orders|public|orders|total|1700|t|655366|-1|-1|3|NULL|NULL|NULL|NULL|0|b\n" +
			"orders|public|orders|created_at|1184|f|-1|8|-1|4|NULL|NULL|NULL|NULL|0|b",
		// getPrimaryKeys of orders.
		"orders|public|orders|id|1|orders_pkey",
		// No foreign key.
		"",
		// The result's columns by their places on the source: 3 is the
		// column the server hides, and has no row.
		"16399|1|id|orders|public|t|t\n16399|2|customer_id|orders|public|t|NULL\n16399|5|total|orders|public|t|NULL\n16399|6|created_at|orders|public|f|NULL",
	}
	for i, q := range metabaseStatements(t) {
		name, rows := answerOf(t, v, q)
		if got := rowsText(rows); got != want[i] {
			t.Errorf("%s:\n got %q\nwant %q", name, got, want[i])
		}
	}
}

// What the answer is built for alone: other arguments, or a list it cannot
// read, refuse the statement by name rather than answer it otherwise.
func TestCatalog_metabaseRefusesOtherArguments_3579(t *testing.T) {
	v := testCatalogViewOf(metabaseCatalog())
	stmts := metabaseStatements(t)
	tables, columns, fks, lookup := stmts[2], stmts[4], stmts[7], stmts[8]
	for _, q := range []string{
		strings.Replace(tables, `"objsubid" =  0 `, `"objsubid" =  1 `, 1),
		strings.Replace(tables, `!~  '^pg_' `, `!~  '^x' `, 1),
		strings.Replace(tables, `<>  'information_schema' `, `<>  'public' `, 1),
		strings.Replace(tables, `IN ( 'public' )`, `IN ( public )`, 1),
		strings.Replace(columns, `=  'ALWAYS' `, `=  'NEVER' `, 1),
		strings.Replace(lookup, `UNION ALL SELECT 16399, 2`, `UNION ALL SELECT 16399, x`, 1),
		strings.Replace(lookup, `where c.oid in (16399)`, `where c.oid in (16399, x)`, 1),
		strings.Replace(lookup, `SELECT 16399 AS oid , 1 AS attnum`, `SELECT 16399 AS oid , 99999 AS attnum`, 1),
		strings.Replace(lookup, `SELECT 16399 AS oid , 1 AS attnum`, `SELECT 16399 AS oid , 0 AS attnum`, 1),
		strings.Replace(lookup, `where c.oid in (16399)`, `where c.oid in (16385)`, 1),
		strings.Replace(lookup, `where c.oid in (16399)`, `where c.oid in (16399, 16385)`, 1),
		strings.Replace(tables, `!~  '^pg_' `, `!~  '''^pg_''' `, 1),
		strings.Replace(tables, `!~  '^pg_' `, `!~  '^pg_' || 'x' `, 1),
		strings.Replace(fks, `IN ( 'public' )`, `IN ( public )`, 1),
	} {
		if q == tables || q == columns || q == fks || q == lookup {
			t.Fatalf("a case left the statement as captured:\n%s", q)
		}
		st, m := matchCatalog(catalogCanon(q))
		if st == nil {
			continue // not recognized is refused by name too
		}
		if _, perr := st.rows(v, m); perr == nil {
			t.Errorf("%s answered:\n%s", st.name, catalogCanon(q))
		}
	}
	// Two schemas, as Metabase lists them when it syncs both.
	_, rows := answerOf(t, v, strings.Replace(tables, `IN ( 'public' )`, `IN ( 'public' ,  'sales' )`, 1))
	if got := rowsText(rows); got != "public|customers|TABLE|NULL|NULL\npublic|orders|TABLE|NULL|NULL\nsales|items|TABLE|NULL|NULL" {
		t.Errorf("two schemas: %q", got)
	}
}

func TestLiteralList_3579(t *testing.T) {
	for in, want := range map[string]string{
		"'public'":             "public",
		" 'public' , 'sales' ": "public,sales",
		"'it''s'":              "it's",
		"":                     "!",
		"public":               "!",
		"'a',":                 "!",
		"'a',,'b'":             "!",
		"'a' 'b'":              "!",
	} {
		got, ok := literalList(in)
		s := strings.Join(got, ",")
		if !ok {
			s = "!"
		}
		if s != want {
			t.Errorf("%q: %q, want %q", in, s, want)
		}
	}
}

// Over the wire, as pgjdbc sends Metabase's table list: the extended
// protocol with its arguments bound, and the copy is asked nothing.
func TestCatalog_metabaseOverTheWire_3579(t *testing.T) {
	l := &catalogLogin{tables: metabaseCatalog()}
	addr := serveAddrCfg(t, Config{Login: l.login})
	for name, mode := range extendedModes {
		t.Run(name, func(t *testing.T) {
			cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://app:%s@%s/orders?sslmode=disable", portPassword, addr))
			if err != nil {
				t.Fatal(err)
			}
			cfg.DefaultQueryExecMode = mode
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, err := pgx.ConnectConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(context.Background())
			q := strings.NewReplacer(`=  0 `, `= $1`, `!~  '^pg_' `, `!~ $2`, `<>  'information_schema' `, `<> $3`, `IN ( 'public' )`, `IN ($4)`).
				Replace(metabaseStatements(t)[2])
			rows, err := conn.Query(ctx, q, int32(0), "^pg_", "information_schema", "public")
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for rows.Next() {
				var schema, name, typ string
				var desc *string
				var est *int64
				if err := rows.Scan(&schema, &name, &typ, &desc, &est); err != nil {
					t.Fatal(err)
				}
				got = append(got, schema+"."+name+":"+typ)
			}
			if rows.Err() != nil || strings.Join(got, ",") != "public.customers:TABLE,public.orders:TABLE" {
				t.Fatalf("tables %v %v", got, rows.Err())
			}
			// The privileges, whose WITH names columns update and delete.
			var n int
			if err := conn.QueryRow(ctx, "SELECT count(*) FROM ("+metabaseStatements(t)[1]+") x").Scan(&n); err == nil {
				t.Fatalf("a statement around the privileges was answered: %d", n)
			}
			r2, err := conn.Query(ctx, metabaseStatements(t)[1])
			if err != nil {
				t.Fatal(err)
			}
			for r2.Next() {
				n++
			}
			if r2.Err() != nil || n != 3 {
				t.Fatalf("privileges: %d rows, %v", n, r2.Err())
			}
		})
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.ran) != 0 {
		t.Fatalf("a catalog statement reached the copy: %q", l.ran)
	}
}

// A schema Metabase's own condition keeps out (table_schema !~
// '^information_schema|catalog_history|pg_', the last two alternatives
// anywhere in the name) has no column listed, as PostgreSQL lists none.
func TestCatalog_metabaseColumnsKeepOutWhatPostgreSQLDoes_3579(t *testing.T) {
	tables := append(metabaseCatalog(), CatalogTable{Schema: "app_pg_data", Name: "t", OID: 16500,
		Columns: []CatalogColumn{{Name: "id", Type: "INTEGER"}}})
	v := testCatalogViewOf(tables)
	q := strings.ReplaceAll(metabaseStatements(t)[4], `IN ( 'public' )`, `IN ( 'app_pg_data' ,  'sales' )`)
	_, rows := answerOf(t, v, q)
	if got := rowsText(rows); got != "sku|text|0|sales|items|t|NULL|t|NULL|f|f|f" {
		t.Errorf("columns: %q", got)
	}
}

// Metabase 0.66 writes two of them in another way and asks for the columns of
// one table at a time as well (#3946): the answers are those 0.57 gets.
func TestCatalog_metabase066_3946(t *testing.T) {
	v := testCatalogViewOf(metabaseCatalog())
	old := metabaseStatements(t)
	stmts := capturedStatements(t, "testdata/catalog_3946_metabase.sql", 3)
	for i, was := range []int{2, 4} {
		_, got := answerOf(t, v, stmts[i])
		_, want := answerOf(t, v, old[was])
		if rowsText(got) != rowsText(want) || len(got) == 0 {
			t.Errorf("statement %d:\n%s\nwant\n%s", i+1, rowsText(got), rowsText(want))
		}
	}
	_, all := answerOf(t, v, stmts[1])
	_, one := answerOf(t, v, stmts[2])
	var want [][]any
	for _, r := range all {
		if r[4] == "orders" {
			want = append(want, r)
		}
	}
	if rowsText(one) != rowsText(want) || len(one) == 0 {
		t.Errorf("the columns of orders:\n%s\nwant\n%s", rowsText(one), rowsText(want))
	}
}
