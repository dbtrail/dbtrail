package consoleapp

import (
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The MySQL router's extra statements (#3717): those past the number planned
// from the worst case start only while this machine has the memory for one
// more. The memory is read, and a statement charged, as for the PostgreSQL
// router's reports (pgReadMemory, pgMemoryFits); the wait is the pool's own
// line (sqlsandbox, extraslots.go), so a client sees no new error and nothing
// goes to the source for want of memory.

// routerExtraReserve is what must be left available beside the statements.
// Four statements at their limit at once left a 16 GiB machine with 1.0 GiB
// under a full write load: what capture and the history store take next is
// not known when one starts.
const routerExtraReserve = 1 << 30

// routerExtraFits is sqlsandbox.Config.ExtraFits for statements given memory
// each, "" being the default it then runs with. A memory that cannot be read fits nothing, and the log says so once
// a minute.
func routerExtraFits(memory string, read func() (pgMemoryNow, error)) func(running int) (bool, error) {
	if memory == "" {
		memory = sqlsandbox.DefaultLimits().MemoryLimit
	}
	mem, err := cliutil.ParseByteSize(memory)
	if err != nil || mem <= 0 {
		// Not reached from the router: SQLPoolFor parsed the same value and
		// gave no extra statements when it could not.
		return nil
	}
	per := uint64(mem) + pgMemoryOutside
	var mu sync.Mutex
	var said time.Time
	return func(running int) (bool, error) {
		now, err := read()
		if err == nil {
			return pgMemoryFits(now, running, per, routerExtraReserve), nil
		}
		mu.Lock()
		say := said.IsZero() || time.Since(said) >= time.Minute
		if say {
			said = time.Now()
		}
		mu.Unlock()
		if say {
			slog.Warn("router: this machine's available memory could not be read, so no more statements run at once than the number that never needs it (said once a minute)", "error", err)
		}
		return false, err
	}
}

// routerReadMemory reads this machine's memory for this process.
func routerReadMemory() (pgMemoryNow, error) { return pgReadMemory("/", os.Getpid()) }

// The memory each extra statement is charged is its limit plus 256 MiB, the
// PostgreSQL router's own sum, below the fence's ceiling (a quarter more):
// four statements at that ceiling would take the reserve below. Measured, the
// most one statement held of its own was 2,116 MiB of its 2,048 MiB limit.

// routerExtraLine says at startup that more statements may run, and when;
// "" when none may. read is how the memory is read: one that fails now says
// so, since the extra ones would not start.
func routerExtraLine(pool console.SQLPool, read func() (pgMemoryNow, error)) string {
	if pool.Extra <= 0 {
		return ""
	}
	if read != nil {
		if _, err := read(); err != nil {
			return fmt.Sprintf("Router: WARNING: this machine's available memory cannot be read (%v), so the up to %d more statements that start while it has memory free do not, until it can.\n", err, pool.Extra)
		}
	}
	return fmt.Sprintf("Router: up to %d more at once while this machine has the memory for them (each counted at its full memory, and %s left over); without it they wait their turn. With them running, each that starts gets fewer threads. --concurrency sets one fixed number instead.\n",
		pool.Extra, pgGiB(routerExtraReserve))
}
