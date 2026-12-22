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

// routerExtraLine says at startup that more statements may run, and when;
// "" when none may.
func routerExtraLine(pool console.SQLPool) string {
	if pool.Extra <= 0 {
		return ""
	}
	return fmt.Sprintf("Router: up to %d more at once while this machine has the memory for them (each counted at its full memory, and %s left over); without it they wait their turn. With them running, each that starts gets fewer threads. --concurrency sets one fixed number instead.\n",
		pool.Extra, pgGiB(routerExtraReserve))
}
