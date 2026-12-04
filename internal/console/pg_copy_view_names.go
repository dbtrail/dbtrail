package console

import (
	"context"
	"errors"
	"fmt"

	"github.com/dbtrail/dbtrail/internal/views"
)

// PGCopyViewNames is the schema and name of each view a statement on the
// copy can read, without one of the copy's workers: the tables the
// PostgreSQL port's catalog lists, for its capture gate. Views, not the
// snapshot's files: a table in a schema the copy cannot create has none,
// and of two names that differ only in case one has another name.
func (q *SQLOnCopy) PGCopyViewNames(ctx context.Context) ([][2]string, error) {
	in, err := q.s.buildViewsInput(ctx, q.b, viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true, ApplyHidden: true})
	if err != nil {
		return nil, err
	}
	return pgViewNames(in), nil
}

// PGNoCopyYet is what a client of the PostgreSQL port is told of err, an error
// of reading the copy, when it says the server has no copy at all; "" for any
// other.
func (q *SQLOnCopy) PGNoCopyYet(err error) string {
	if !errors.Is(err, errNoViewSources) {
		return ""
	}
	return pgNoCopyYet(q.s.serverName(q.id))
}

// pgNoCopyYet is what a client of the PostgreSQL port is told while server
// name has no copy at all: before its first snapshot, or while it runs.
func pgNoCopyYet(name string) string {
	return fmt.Sprintf("server %q has no copy yet: its first snapshot has not been taken, or has not ended. "+
		"If none is running (`dbtrail snapshot status %s`), take it on DBTrail's machine: `dbtrail snapshot run %s` "+
		"(with sudo on an install without Docker, ./dbtrail in DBTrail's folder with Docker). Then run the statement again",
		name, shellWord(name), shellWord(name))
}

// pgViewNames is what the catalog's list of columns would name: every view
// of in but those of the copy's own schema.
func pgViewNames(in views.Input) [][2]string {
	var out [][2]string
	for _, v := range in.ViewNames() {
		if v.Schema != "main" {
			out = append(out, [2]string{v.Schema, v.View})
		}
	}
	return out
}
