package consoleapp

import (
	"context"
	"database/sql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/mydumperlock"
)

// fullReadLockOf is doctor.WithFullReadLock's answer for this daemon: the lock
// mode the next full read of an Amazon RDS or Aurora source uses, and what its
// account lacks for it. Asked only of such a source, so an automatic mode is
// lock-all whatever the address it was added with: by the endpoint's name
// lockModeFor picks it, and by an IP address or a name of the operator's own
// the ftwrl it starts with is refused there and dumpAnchored's one retry is
// lock-all.
func fullReadLockOf(reg *console.Registry) func(ctx context.Context, db *sql.DB, schemas []string) (doctor.FullReadLock, error) {
	return func(ctx context.Context, db *sql.DB, schemas []string) (doctor.FullReadLock, error) {
		mode, src, err := effectiveLockMode(reg, upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr)
		if err != nil {
			return doctor.FullReadLock{}, err
		}
		if src == lockModeAutomatic {
			mode = baseline.LockModeLockAll
		}
		l := doctor.FullReadLock{Mode: string(mode)}
		if mode != baseline.LockModeLockAll {
			return l, nil
		}
		cover, err := mydumperlock.LockTablesOn(ctx, db, schemas)
		if err != nil {
			return doctor.FullReadLock{}, err
		}
		l.Missing, l.Unsure, l.Object, l.Everywhere = cover.Missing, cover.Unsure, cover.Object, cover.Everywhere
		return l, nil
	}
}
