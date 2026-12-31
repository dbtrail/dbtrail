package shim

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Statements a client library sends on its own on a connection the copies
// answer alone (a group of servers, or <server>@copy). SQLAlchemy sends
// ROLLBACK as it connects, so a refusal there meant it could not connect at
// all (#3957).

// txControlRE is BEGIN, START TRANSACTION, COMMIT or ROLLBACK, whole. On a
// connection that only reads the copy they have nothing to do. ROLLBACK TO
// SAVEPOINT and COMMIT RELEASE are not among them: one names a savepoint
// that was never made, and the other asks for the connection to be closed.
var txControlRE = regexp.MustCompile(`(?is)^\s*(?:/\*[^!+].*?\*/\s*)*(?:` +
	`begin(?:\s+work)?` +
	`|start\s+transaction(?:\s+(?:with\s+consistent\s+snapshot|read\s+only|read\s+write)(?:\s*,\s*(?:with\s+consistent\s+snapshot|read\s+only|read\s+write))*)?` +
	`|(?:commit|rollback)(?:\s+work)?(?:\s+and\s+no\s+chain)?(?:\s+no\s+release)?` +
	`)\s*;?\s*$`)

// showFullTablesRE is SHOW FULL TABLES [FROM db], which SQLAlchemy lists a
// database's tables with.
var showFullTablesRE = regexp.MustCompile("(?is)^\\s*show\\s+full\\s+tables(?:\\s+(?:from|in)\\s+(`[^`]+`|[^\\s;`]+))?\\s*;?\\s*$")

// showFullTablesSQL is SHOW FULL TABLES for the copy: its own SHOW TABLES,
// so it lists the same and refuses a database that is not there. The copy's
// tables are views over its files, but they are the source's tables and are
// listed as such; the events view, which no source has, is a view.
func showFullTablesSQL(schema string) string {
	kind := "BASE TABLE"
	if strings.EqualFold(schema, "main") {
		kind = "VIEW"
	}
	return `SELECT name AS ` + quoteDuckIdent("Tables_in_"+schema) + `, '` + kind + `' AS "Table_type" FROM (SHOW TABLES FROM ` + quoteDuckIdent(schema) + `)`
}

// nameRE is one name as a client writes it, quoted or not.
const nameRE = "(?:`(?:[^`]|``)+`|[^\\s;`.]+)"

// describeTableRE is a statement that describes one table: SHOW CREATE
// TABLE, or DESCRIBE and SHOW COLUMNS with nothing after the name.
var describeTableRE = regexp.MustCompile(`(?is)^\s*(?:/\*[^!+].*?\*/\s*)*(show\s+create\s+table|describe|desc|show\s+(?:columns|fields)\s+(?:from|in))\s+` +
	`(?:(` + nameRE + `)\s*\.\s*)?(` + nameRE + `)(?:\s+(?:from|in)\s+(` + nameRE + `))?\s*;?\s*$`)

func unquoteName(s string) string {
	if strings.HasPrefix(s, "`") {
		return strings.ReplaceAll(strings.Trim(s, "`"), "``", "`")
	}
	return s
}

// describeTable answers a statement that describes one table on a
// connection the copies answer alone; ok is false for any other statement.
//
// SHOW CREATE TABLE is how SQLAlchemy, and so pandas, reads a table's
// columns and keys (#3958). It is written here: the columns are the ones a
// statement on the copy reads, each with the type this port sends it as, and
// the primary key and NOT NULL are the source's, from the index. So a hidden
// column is not in it, and what the copy does not have (indexes, foreign
// keys, defaults) is not either.
//
// A table that is not there is MySQL's 1146 for all of them: a client asks
// whether a table exists by describing it, and tells "no" by that number.
func (h *Handler) describeTable(currentDB, qstr string) (res *mysql.Result, ok bool, err error) {
	m := describeTableRE.FindStringSubmatch(qstr)
	if m == nil {
		return nil, false, nil
	}
	create := strings.EqualFold(strings.Join(strings.Fields(m[1]), " "), "show create table")
	schema, table := unquoteName(m[2]), unquoteName(m[3])
	if m[4] != "" {
		if create || schema != "" {
			return nil, false, nil
		}
		schema = unquoteName(m[4])
	}
	if schema == "" {
		schema = currentDB
	}
	runIn := currentDB
	switch {
	case h.group != nil:
		// By its name alone, in its database: that is how a group tells a
		// table none of its servers has, which is not there, from one that
		// only some have, which it refuses naming who lacks it.
		qstr, runIn = "DESCRIBE "+quoteDuckIdent(table), schema
	case create && schema != "":
		qstr = "DESCRIBE " + quoteDuckIdent(schema) + "." + quoteDuckIdent(table)
	case create:
		qstr = "DESCRIBE " + quoteDuckIdent(table)
	}
	res, err = h.runFreeSQL(runIn, qstr)
	var myErr *mysql.MyError
	if errors.As(err, &myErr) && strings.HasPrefix(myErr.Message, "Catalog Error: Table with name ") {
		return nil, true, mysql.NewError(mysql.ER_NO_SUCH_TABLE, fmt.Sprintf("Table '%s.%s' doesn't exist", schema, table))
	}
	if err != nil || !create {
		return res, true, err
	}
	res, err = h.createTableResult(res, schema, table)
	return res, true, err
}

// createTableResult is the answer to SHOW CREATE TABLE, from the copy's
// DESCRIBE of the table.
func (h *Handler) createTableResult(described *mysql.Result, schema, table string) (*mysql.Result, error) {
	var meta *metadata.TableMeta
	if h.group == nil && h.resolverFn != nil {
		// Over a group no key is one: two servers may hold the same.
		r, err := h.resolverCache.get(time.Now, resolverCacheTTL, h.resolverFn, h.logger)
		if err == nil {
			meta, err = r.Resolve(schema, table)
		}
		if err != nil {
			h.logger.Debug("show create table: answered with no primary key", "schema", schema, "table", table, "err", err)
			meta = nil
		}
	}
	notNull := map[string]bool{}
	if meta != nil {
		for _, c := range meta.Columns {
			notNull[c.Name] = c.IsNullable == "NO" || c.IsPK
		}
	}
	quote := func(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }
	var defs []string
	shown := map[string]bool{}
	for _, row := range described.RowDatas {
		vals, err := row.ParseText(described.Fields, nil)
		if err != nil {
			return nil, fmt.Errorf("show create table: read the copy's columns: %w", err)
		}
		if len(vals) < 2 {
			return nil, fmt.Errorf("show create table: the copy described a column with %d values", len(vals))
		}
		name, typ := string(vals[0].AsString()), string(vals[1].AsString())
		shown[name] = true
		def := "  " + quote(name) + " " + mysqlTypeName(typ)
		if notNull[name] || h.group != nil && name == GroupServerColumn {
			def += " NOT NULL"
		} else {
			def += " NULL DEFAULT NULL"
		}
		defs = append(defs, def)
	}
	if meta != nil && len(meta.PKColumns) > 0 {
		var key []string
		for _, c := range meta.PKColumns {
			if shown[c] {
				key = append(key, quote(c))
			}
		}
		if len(key) == len(meta.PKColumns) {
			defs = append(defs, "  PRIMARY KEY ("+strings.Join(key, ",")+")")
		}
	}
	text := "CREATE TABLE " + quote(table) + " (\n" + strings.Join(defs, ",\n") + "\n)"
	rs, err := mysql.BuildSimpleTextResultset([]string{"Table", "Create Table"}, [][]any{{table, text}})
	if err != nil {
		return nil, err
	}
	return &mysql.Result{Status: described.Status, Resultset: rs}, nil
}

// mysqlTypeName is the MySQL type a column of the copy is sent as
// (applyDuckType), as a table's definition writes it.
func mysqlTypeName(duckType string) string {
	base, nested := duckBaseType(duckType)
	switch {
	case nested:
		return "json"
	case sqlsandbox.BinaryType(duckType):
		return "longblob"
	case strings.HasPrefix(base, "DECIMAL"):
		if i := strings.IndexByte(duckType, '('); i >= 0 {
			return "decimal" + strings.ReplaceAll(duckType[i:], " ", "")
		}
		return "decimal(18,3)" // the copy's DECIMAL with none written
	case strings.HasPrefix(base, "TIMESTAMP"):
		return "datetime(6)"
	}
	if name, ok := map[string]string{
		"TINYINT": "tinyint", "SMALLINT": "smallint", "INTEGER": "int", "BIGINT": "bigint",
		"UTINYINT": "tinyint unsigned", "USMALLINT": "smallint unsigned", "UINTEGER": "int unsigned", "UBIGINT": "bigint unsigned",
		"HUGEINT": "decimal(38,0)", "FLOAT": "float", "REAL": "float", "DOUBLE": "double", "BOOLEAN": "tinyint(1)",
		"DATE": "date", "TIME": "time(6)",
	}[base]; ok {
		return name
	}
	return "longtext"
}
