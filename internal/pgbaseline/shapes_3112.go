package pgbaseline

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
)

// SourceTable is one table a snapshot taken now would hold, with its columns
// as the source's catalog has them now.
type SourceTable struct {
	Schema, Table string
	// OID is the table's pg_class OID: another one under the same name is
	// another table (dropped and created again).
	OID uint32
	// Columns are the columns a snapshot file would store (live, not
	// dropped, not generated), in attnum order. Only Name, TypeOID, TypeMod
	// and Ordinal (attnum) are set: what tells one list of columns from
	// another.
	Columns []baseline.PGColumn
	// RelFileNode is pg_class.relfilenode now (#3533): a different one than
	// a file recorded means the table was rewritten since that file's rows
	// were read. 0 for a partitioned parent.
	RelFileNode uint32
	// Missing is, for each column PostgreSQL keeps a "missing value" for
	// (pg_attribute.atthasmissing: added with a constant default and not
	// rewritten since), that value as text (#3533): what every row older
	// than the ADD holds. Absent for every other column. nil when the
	// source could not say (the read was refused): then no column's
	// value is known.
	Missing map[string]MissingValue
}

// MissingValue is what pg_attribute holds for a column added with a
// constant default (#3533): the value rows older than the ADD read, as the
// one element of attmissingval rendered by array_out. Text is that element
// unquoted; OK is false when the rendering could not be read as exactly one
// element (then the value is not known).
type MissingValue struct {
	Text string
	OK   bool
}

// ShapesOfNextRun is TablesOfNextRun with each table's columns (#3112): the
// tables a snapshot taken now would hold, by the same discovery, and what the
// catalog says their columns are at this moment.
//
// It is what a snapshot update asks before it publishes. PostgreSQL's change
// stream describes a table only when it next carries a change of it, so a
// change of columns that no write followed is recorded nowhere else. One
// short-lived plain connection, one read-only transaction so the list of
// tables and the columns are of the same moment, and catalog reads only:
// nothing is written or created on the source. The caller bounds it with ctx.
//
// A table with no column left to store is not listed with an empty list: it
// is listed with none, and the caller sees the difference from its file.
func ShapesOfNextRun(ctx context.Context, queryDSN, publication string, filters event.Filters) ([]SourceTable, error) {
	conn, err := pgx.Connect(ctx, queryDSN)
	if err != nil {
		return nil, fmt.Errorf("pgbaseline: connect to list the publication's tables: %w", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("pgbaseline: start the read of the publication's tables: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// Discovery warns about partitioned tables each time it runs; a snapshot
	// says that once, and this is asked at every update.
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	tables, err := discoverTables(ctx, conn, publication, filters, quiet)
	if err != nil {
		return nil, err
	}
	tables, _ = splitStorable(tables, quiet)
	out := make([]SourceTable, len(tables))
	at := make(map[uint32]int, len(tables))
	oids := make([]uint32, len(tables))
	for i, t := range tables {
		out[i] = SourceTable{Schema: t.Schema, Table: t.Table, OID: t.OID, RelFileNode: t.RelFileNode}
		at[t.OID] = i
		oids[i] = t.OID
	}
	if len(oids) == 0 {
		return out, nil
	}
	// The columns loadColumns keeps for a snapshot's file, for every table
	// at once.
	rows, err := conn.Query(ctx, `
		SELECT a.attrelid, a.attname, a.atttypid, a.atttypmod, a.attnum,
		       format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attidentity::text, a.atthasmissing,
		       COALESCE(pg_get_expr(d.adbin, d.adrelid), '')
		FROM pg_attribute a
		LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE a.attrelid = ANY($1::oid[])
		  AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
		ORDER BY a.attrelid, a.attnum`, oids)
	if err != nil {
		return nil, fmt.Errorf("pgbaseline: listing the columns of the publication's tables: %w", err)
	}
	type missingAt struct {
		oid  uint32
		name string
	}
	var withMissing []missingAt
	for rows.Next() {
		var oid uint32
		var c baseline.PGColumn
		var hasMissing bool
		if err := rows.Scan(&oid, &c.Name, &c.TypeOID, &c.TypeMod, &c.Ordinal, &c.Type, &c.NotNull, &c.Identity, &hasMissing, &c.Default); err != nil {
			rows.Close()
			return nil, fmt.Errorf("pgbaseline: scanning the columns of the publication's tables: %w", err)
		}
		i, ok := at[oid]
		if !ok {
			rows.Close()
			return nil, fmt.Errorf("pgbaseline: the catalog returned columns of a table (OID %d) that was not asked for", oid)
		}
		out[i].Columns = append(out[i].Columns, c)
		if hasMissing {
			withMissing = append(withMissing, missingAt{oid, c.Name})
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgbaseline: listing the columns of the publication's tables: %w", err)
	}
	// The missing values, last and apart (#3533): a source that refuses
	// to show attmissingval to this account still answers everything
	// above, and then no column's value is known (Missing stays nil).
	for i := range out {
		out[i].Missing = map[string]MissingValue{}
	}
	for _, m := range withMissing {
		var text *string
		err := conn.QueryRow(ctx, `SELECT attmissingval::text FROM pg_attribute WHERE attrelid = $1 AND attname = $2 AND atthasmissing`, m.oid, m.name).Scan(&text)
		if err != nil {
			slog.Warn("could not read the value PostgreSQL keeps for rows older than a column's ADD; columns added since a copy was read are then not filled in",
				"oid", m.oid, "column", m.name, "error", err)
			for i := range out {
				out[i].Missing = nil
			}
			return out, nil
		}
		v := MissingValue{}
		if text != nil {
			v.Text, v.OK = ParseOneElementArray(*text)
		}
		out[at[m.oid]].Missing[m.name] = v
	}
	return out, nil
}

// ParseOneElementArray reads the text array_out gives for a one-element,
// one-dimension array ("{5}", "{\"a b\"}") back into the element's own text,
// the type's output function's. ok is false for anything else: more or
// fewer elements, a NULL element, nested braces, bounds ("[1:1]={5}"), or
// a quote it cannot close. Built-in scalar types only reach it (the caller
// refuses others), whose elements carry no braces of their own.
func ParseOneElementArray(s string) (string, bool) {
	if len(s) < 3 || s[0] != '{' || s[len(s)-1] != '}' {
		return "", false
	}
	body := s[1 : len(s)-1]
	if body == "" {
		return "", false
	}
	if body[0] != '"' {
		// Unquoted: no comma, quote, backslash, brace or space, and not
		// the NULL marker (array_out quotes an element spelled NULL).
		if strings.ContainsAny(body, ",\"\\{} \t\n\r") || strings.EqualFold(body, "NULL") {
			return "", false
		}
		return body, true
	}
	var b strings.Builder
	for i := 1; i < len(body); i++ {
		switch c := body[i]; c {
		case '\\':
			if i+1 >= len(body) {
				return "", false
			}
			i++
			b.WriteByte(body[i])
		case '"':
			if i != len(body)-1 {
				return "", false
			}
			return b.String(), true
		default:
			b.WriteByte(c)
		}
	}
	return "", false
}
