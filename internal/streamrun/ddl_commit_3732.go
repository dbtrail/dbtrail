package streamrun

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/parser"
)

// MySQL sends a statement to its replicas once it is in the binary log, and
// commits it in the data dictionary after that (#3732). In between, another
// session's information_schema has the schema from before the statement and
// does not wait: a snapshot read there misses a table just created, or has
// the old columns of one just altered, and every row that follows is skipped.
// The gap is microseconds on an idle server, longer on a busy one, and a
// round trip to a replica (up to rpl_semi_sync_source_timeout) with
// semi-synchronous replication, whose default is to wait inside it.
//
// The statement holds its exclusive metadata lock until it has committed, and
// SHOW CREATE TABLE has to share that lock, so once it answers, whatever it
// answers, the dictionary has the statement.

// ddlCommitRound is how long one wait for the lock lasts before the log says
// that capture is still waiting. A variable for the tests.
var ddlCommitRound = 10 * time.Second

// ddlCommitTable is the table whose lock says ev has committed; ok is false
// when there is nothing to wait for. Every table a statement names is
// released together, so one is enough.
//
//   - A RENAME TABLE is asked by a name it gives. The name it frees can be
//     taken at once by a long CREATE TABLE ... SELECT, which holds the lock
//     until it ends.
//   - A DROP TABLE is not waited for, for the same reason: dropped and built
//     again under the same name is a common job. A snapshot read too early
//     only lists a table that is gone, and no rows follow for it.
func ddlCommitTable(ev parser.Event) (schema, table string, ok bool) {
	switch ev.DDLType {
	case parser.DDLDropTable, parser.DDLTruncateTable:
		return "", "", false
	case parser.DDLRenameTable:
		if names := definedBy(ev); len(names) > 0 {
			schema, table = names[0][0], names[0][1]
		}
	default:
		schema, table = ev.Schema, ev.Table
	}
	return schema, table, schema != "" && table != ""
}

// waitForDDLCommit returns when the source has committed the DDL statement on
// schema.table that capture just read. It waits as long as the lock is held:
// going on would lose rows, and stopping capture would only read the same
// statement again. Only a DDL statement running on that table holds it.
//
// An error means the source could not be asked (or ctx ended). A refusal by
// the server, such as a missing privilege, is not one: it is said, and the
// snapshot is taken without the wait, as before #3732.
func waitForDDLCommit(ctx context.Context, db *sql.DB, schema, table string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect to wait for the statement on %s.%s: %w", schema, table, err)
	}
	defer func() {
		// The session's lock_wait_timeout stays with the connection: never
		// hand it back to the pool.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		conn.Close()
	}()
	round := max(1, int(ddlCommitRound/time.Second))
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", round)); err != nil {
		return fmt.Errorf("bound the wait for the statement on %s.%s: %w", schema, table, err)
	}
	start := time.Now()
	for {
		// Exec reads the answer to its end and drops it: only having the
		// lock matters.
		_, err := conn.ExecContext(ctx, "SHOW CREATE TABLE "+quoteName(schema)+"."+quoteName(table))
		var me *mysql.MySQLError
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return fmt.Errorf("wait for the statement on %s.%s: %w", schema, table, ctx.Err())
		case !errors.As(err, &me):
			return fmt.Errorf("wait for the statement on %s.%s: %w", schema, table, err)
		}
		switch me.Number {
		case 1205: // lock wait timeout
			slog.Warn("capture is waiting for a DDL statement to finish on the source before it reads the schema; "+
				"no change is lost, and capture falls behind until the statement ends",
				"schema", schema, "table", table, "waited", time.Since(start).Round(time.Second))
		case 1146, 1049, 1356:
			// The table or its database is gone, or the name is now a broken
			// view: a later statement did it, so this one has committed.
			return nil
		default:
			slog.Warn("could not wait for a DDL statement to commit on the source; the schema is read without waiting, "+
				"and if it was read too early the table's changes are skipped until the next schema change",
				"schema", schema, "table", table, "error", err)
			return nil
		}
	}
}
