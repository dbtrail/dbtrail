package console

import (
	"context"
	"database/sql"

	"github.com/dbtrail/dbtrail/internal/query"
)

// Schema changes after a snapshot cut by id (#3497).
//
// A tail read by id goes on when capture's connection moves to a cluster node
// that numbers its binlog files lower; before #3497 that move dropped every
// tail. Broken places schema changes after a cut by binlog position, and a
// TRUNCATE run on such a node sorts before the cut: it writes no row event,
// so the tail would keep the rows it removed and the port would serve them as
// current. So for a cut by id a schema_changes row also counts as after the
// cut when its id is above the cut's DDL mark (copyCut.ddlMarkID), which the
// refresh read before it resolved its cut: one capture writes the index, so a
// row indexed after that read may come after the cut. Only more refusals than
// by position, never fewer. The router's question (copyUnchanged) keeps
// loadDDLAfter and ddlTouches as they are.

// tailDDLRow is a ddlRow with its schema_changes.id.
type tailDDLRow struct {
	ddlRow
	id uint64
}

// loadDDLAfterOrAbove is loadDDLAfter (rows positioned after cut, and rows with
// no position) plus the rows with an id above markID, in one read, bounded the
// same way.
func loadDDLAfterOrAbove(ctx context.Context, db *sql.DB, cut query.BinlogPos, markID uint64) (rows []tailDDLRow, complete bool, err error) {
	rs, err := db.QueryContext(ctx,
		`SELECT id, schema_name, table_name, ddl_query, binlog_file, binlog_pos
		   FROM schema_changes
		  WHERE binlog_file = ''
		     OR CHAR_LENGTH(binlog_file) > CHAR_LENGTH(?)
		     OR (CHAR_LENGTH(binlog_file) = CHAR_LENGTH(?) AND binlog_file > ?)
		     OR (binlog_file = ? AND binlog_pos > ?)
		     OR id > ?
		  ORDER BY id LIMIT ?`, cut.File, cut.File, cut.File, cut.File, cut.Pos, markID, copyDDLScanMax+1)
	if err != nil {
		return nil, false, err
	}
	defer rs.Close()
	for rs.Next() {
		var r tailDDLRow
		if err := rs.Scan(&r.id, &r.schema, &r.table, &r.query, &r.at.File, &r.at.Pos); err != nil {
			return nil, false, err
		}
		rows = append(rows, r)
	}
	if err := rs.Err(); err != nil {
		return nil, false, err
	}
	return rows, len(rows) <= copyDDLScanMax, nil
}

// ddlTouchesCut is ddlTouches against a table's cut: for a cut by id, a row
// above its DDL mark is after it whatever its position.
func ddlTouchesCut(r tailDDLRow, schema, table string, cut copyCut) bool {
	if cut.cutEventID > 0 && r.id > cut.ddlMarkID {
		r.at.File = "" // placed after the cut, as a row with no position is
	}
	return ddlTouches(r.ddlRow, schema, table, cut.anchor)
}
