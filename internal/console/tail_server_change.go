package console

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/dbtrail/dbtrail/internal/serverid"
)

// serverChangesSince counts the changes of source server capture recorded at
// or after since (bintrail_server_changes), which a tail's window cannot be
// read across. byID says the tail reads its window by event id (#3497): a
// move between two nodes of one Galera cluster, which capture records with
// the cluster's id (#3586), is then not counted. Such a window compares no
// binary log positions, and every node of the cluster holds the history the
// snapshot was read from, so a capture restart that lands on another node
// behind a proxy leaves the tail right. A tail read by position counts every
// change, as does any other change of server: another server's binary log
// says nothing about this one's, and it may not hold the same history.
//
// Another user on the same server is no change of server: capture reads the
// same binary log, and records it only as a detail of the connection.
//
// Compared as an instant: detected_at is a TIMESTAMP, which the index server
// reads in its own time zone.
func serverChangesSince(ctx context.Context, db *sql.DB, since time.Time, byID bool) (int, error) {
	const q = `SELECT COUNT(*) FROM bintrail_server_changes WHERE UNIX_TIMESTAMP(detected_at) >= ? AND field_changed <> 'username'`
	var n int
	if byID {
		err := db.QueryRowContext(ctx, q+` AND `+serverid.NotSameClusterSQL, since.Unix()).Scan(&n)
		if !serverid.IsUnknownColumn(err) {
			if err != nil {
				return 0, fmt.Errorf("read the source's identity record: %w", err)
			}
			return n, nil
		}
		// An index whose table predates the column has no move between
		// nodes on record: every row counts, as before.
	}
	if err := db.QueryRowContext(ctx, q, since.Unix()).Scan(&n); err != nil {
		return 0, fmt.Errorf("read the source's identity record: %w", err)
	}
	return n, nil
}
