package console

import (
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// pgTailsOn says this process gives PostgreSQL servers tails (#2756). Off
// unless the process asks (EnablePostgresTails): see there for who may.
var pgTailsOn atomic.Bool

// EnablePostgresTails turns the tails of PostgreSQL servers on or off for
// this process: with them, a statement on the copy of a PostgreSQL server
// reads the changes captured since its last snapshot (fresh mode), where the
// server's own switch says fresh.
//
// Only a process whose every statement on a PostgreSQL server's copy runs by
// PostgreSQL's rules (sqlsandbox.Session.PostgresRules) may turn it on. A
// PostgreSQL table's key is text, and a tail is laid over the copy by
// comparing key columns: exact where text compares by its bytes, as it does
// under those rules, and wrong where it compares without case, as it does in
// a MySQL session, which would take the row of another key away. The
// PostgreSQL router is such a process; the MySQL router is not.
func EnablePostgresTails(on bool) { pgTailsOn.Store(on) }

// pgTailsFor reports whether server id's tails are a PostgreSQL server's,
// built by tailKeeperForPG: the process asked for them and the server is a
// PostgreSQL one. Any other server, and every server of a process that did
// not ask, goes on through tailKeeperFor as before.
func (s *Server) pgTailsFor(id string, b *bundle) bool {
	if !pgTailsOn.Load() || b == nil {
		return false
	}
	var get func(string) (ServerEntry, bool)
	if s.cm != nil && s.cm.reg != nil {
		get = s.cm.reg.Get
	}
	return sourceIsPostgres(id, b.pgSource, get)
}

// tailKeeperForPG is tailKeeperFor for a PostgreSQL server: the same keeper,
// over a pgTailSource. Step for step what tailKeeperFor does, with the one
// type changed: which tables capture records, the sweep of directories
// earlier processes left, the server's switch asked again under the keepers'
// lock, a keeper kept for a new bundle over the same index connection, and
// the old one closed outside the lock.
func (s *Server) tailKeeperForPG(id string, b *bundle) *tailKeeper {
	captures, capturesKey, known := s.tailCapturesKeyed(id)
	if !known {
		return nil
	}
	tailSweep.Do(func() { sweepTailDirs(os.TempDir(), time.Now().Add(-tailKeepOld)) })
	s.tails.mu.Lock()
	if !s.tailsOnFor(id) {
		s.tails.mu.Unlock()
		return nil
	}
	old := s.tails.by[id]
	if old != nil {
		if src, ok := old.src.(*pgTailSource); ok && src.b.db == b.db && src.capturesKey == capturesKey {
			s.tails.mu.Unlock()
			return old
		}
	}
	src := newPGTailSource(s, b).capturing(captures)
	src.capturesKey = capturesKey
	src.copyBytes = pgTailBudgetFromEnv().Bytes
	k := newTailKeeper(src, os.TempDir(), pgTailBudgetFromEnv(), tailKeepOld, tailIdle)
	k.pub.auto = true
	k.roomIdle = pgTailRoomIdle
	k.roomRetry = pgTailRoomRetry
	if s.tails.by == nil {
		s.tails.by = map[string]*tailKeeper{}
	}
	s.tails.by[id] = k
	s.tails.mu.Unlock()
	if old != nil {
		old.close()
		old.removeDirAfter(tailKeepOld)
	}
	return k
}

// PostgresServerIDs is the registry ids of the PostgreSQL servers, sorted:
// what the PostgreSQL router's status says the mode of, each one whether or
// not a statement reached it yet, since that it is fresh or fast is what an
// operator who switched it looks for.
func (s *Server) PostgresServerIDs() []string {
	if s == nil || s.cm == nil || s.cm.reg == nil {
		return nil
	}
	var out []string
	for _, e := range s.cm.reg.List() {
		if s.SourceIsPostgres(e.ID) {
			out = append(out, e.ID)
		}
	}
	slices.Sort(out)
	return out
}

// CopyRunAge is how old the data of the statement the copy last ran on a
// connection was, as the PostgreSQL router reports it (#2756). The router
// reads it right after the run succeeded and keeps it only once the port
// says the copy's answer is the one the client got.
type CopyRunAge struct {
	// Ran is when it finished.
	Ran time.Time
	// Through, when Tailed (every table it read had its recent changes laid
	// over it): every change capture had recorded up to this instant, on
	// any table of the server, was in what it read. It is a commit time on
	// the source.
	Through time.Time
	Tailed  bool
	// Snapshot: it read a table without its recent changes (fast mode, a
	// table with none, a statement on the change log, an earlier copy, a
	// wait for the changes that ran out). How far a PostgreSQL snapshot
	// reaches is not recorded.
	Snapshot bool
	// Unknown: it read the copy, and which snapshot files cannot be told.
	Unknown bool
}

// Read says the run read a table of the copy, so it has an age to report or
// a reason why not.
func (a CopyRunAge) Read() bool { return a.Tailed || a.Snapshot || a.Unknown }

// LastRunAge is CopyRunAge of the copy's last successful run on this
// connection; zero when it read no table of the copy.
func (q *SQLOnCopy) LastRunAge() CopyRunAge {
	if q == nil {
		return CopyRunAge{}
	}
	q.last.mu.Lock()
	var p copyAnswer
	ok := q.last.pending != nil
	if ok {
		p = *q.last.pending
	}
	q.last.mu.Unlock()
	switch {
	case !ok || !p.readCopy:
		return CopyRunAge{}
	case p.allTailed && !p.tailThrough.IsZero():
		return CopyRunAge{Ran: p.ranAt, Through: p.tailThrough, Tailed: true}
	case p.ok && len(p.files) > 0:
		return CopyRunAge{Ran: p.ranAt, Snapshot: true}
	}
	return CopyRunAge{Ran: p.ranAt, Unknown: true}
}

// LastRunUnchangedThrough is, for the copy's last successful run on this
// connection, the moment its tables' snapshots were proven to hold the
// source at, when it read them alone because no change of the database has
// been captured (sqlOutcome.UnchangedThrough, #3915); zero otherwise. Such a
// run is a Snapshot one in LastRunAge: no recent changes were laid over it,
// since there are none.
func (q *SQLOnCopy) LastRunUnchangedThrough() time.Time {
	if q == nil {
		return time.Time{}
	}
	q.last.mu.Lock()
	defer q.last.mu.Unlock()
	if q.last.pending == nil || !q.last.pending.readCopy {
		return time.Time{}
	}
	return q.last.pending.unchangedThrough
}

// pgTailDefaultMaxKeys is BINTRAIL_SQL_TAIL_MAX_KEYS for a PostgreSQL server
// when it is not set and the tails' memory is bounded: the memory bound
// (BINTRAIL_SQL_TAIL_MAX_BYTES, a fifth of the process's memory unless set)
// is then what holds the tails, and the count is a second bound behind it.
//
// The count every family started with (tailDefaultMaxKeys, 500,000) was
// passed by one table three times in twenty minutes on a 200-warehouse
// TPROC-C source (order_line, 60M rows, snapshot updates taking 3 minutes
// under reports), with the memory bound less than a third used. A table over
// the keys bound has no fresh mode until its next snapshot; one refused for
// the memory bound tries again when idle tails can make its room
// (pgTailRoomRetry).
//
// It is the least the count is: pgTailBudgetFor raises it to what the memory
// bound would hold were every key the smallest a tail counts one
// (reconstruct.PGTailKeyBytesFloor, a deleted key), up to pgTailCeilingKeys,
// so below that ceiling a table is not held to the count while its tail is
// within the memory bound. A DELETE of a
// million rows twice on that source passed 2,000,000 keys with the memory
// bound not reached, and the table read its copy as of its snapshot for 16
// minutes.
const pgTailDefaultMaxKeys = 2_000_000

// pgTailCeilingKeys is the most that raise goes to, however large the memory
// bound. A tail is written as a whole file under the keeper's lock, and the
// fresh reads of every table of the server wait for it: a whole file of
// 6,000,000 keys took 31.6 seconds to write. Unbounded, a host of 64 GB
// would allow about 25,000,000 keys, and more than two minutes of that wait.
const pgTailCeilingKeys = 8_000_000

// pgTailKeysFor is the count of keys a PostgreSQL table's tail may hold when
// it is not set, under a memory bound of bytes (above 0).
func pgTailKeysFor(bytes int64) int {
	return int(min(max(pgTailDefaultMaxKeys, bytes/reconstruct.PGTailKeyBytesFloor), pgTailCeilingKeys))
}

// pgTailRoomIdle is how long no statement asked for a PostgreSQL table's
// tail before another table's may take its room in the bytes budget
// (#3344): one snapshot interval of the default schedule. On a long AWS run a
// report workload over one set of tables held 1199 of the 1200 MiB for the
// whole of tailIdle (30 minutes) after it ended, and the next workload's only
// table had no tail for those 20 minutes: its heavy statements went to the
// source in fresh mode. A tail read within it keeps its room.
const pgTailRoomIdle = 5 * time.Minute

// pgTailRoomRetry is how often a PostgreSQL table refused for want of room
// in the bytes budget tries again, while statements ask for it, when the
// idle tails could make the room (#3392): the build's own first retry wait
// (tailRetryMin). On a long AWS run a table refused while two other tails
// still held the budget read its copy as of its snapshot for two minutes,
// until the next one, which is when the first of those tails was forgotten
// as idle to make its room.
const pgTailRoomRetry = tailRetryMin

// pgTailBudgetFromEnv is tailBudgetFromEnv for a PostgreSQL server's tails.
var pgTailBudgetFromEnv = sync.OnceValue(func() tailBudget {
	b, warnings := pgTailBudgetFor(os.Getenv("BINTRAIL_SQL_TAIL_MAX_KEYS"), os.Getenv("BINTRAIL_SQL_TAIL_MAX_BYTES"), memoryBudget())
	for _, w := range warnings {
		slog.Warn("Engine Routing: " + w)
	}
	slog.Info("Engine Routing: the budget of the copy's tails (PostgreSQL)", "max_keys_per_table", b.Keys, "max_bytes_all_tables", b.Bytes)
	return b
})

// pgTailBudgetFor is tailBudgetFor with PostgreSQL's default for the keys:
// pgTailKeysFor the memory bound when the setting is not set (or cannot be
// read) and the memory is bounded, the common default when it is not, since
// the count is then the only bound there is.
func pgTailBudgetFor(keysRaw, bytesRaw string, host uint64) (tailBudget, []string) {
	b, warnings := tailBudgetFor(keysRaw, bytesRaw, host)
	if n, err := strconv.Atoi(strings.TrimSpace(keysRaw)); err == nil && n > 0 {
		return b, warnings
	}
	if b.Bytes <= 0 {
		return b, warnings
	}
	b.Keys = pgTailKeysFor(b.Bytes)
	was, is := fmt.Sprintf("the default of %d keys per table stands", tailDefaultMaxKeys), fmt.Sprintf("the default of %d keys per table stands", b.Keys)
	for i := range warnings {
		warnings[i] = strings.ReplaceAll(warnings[i], was, is)
	}
	return b, warnings
}
