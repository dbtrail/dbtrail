package readrouter

import (
	"sync"
	"time"
)

// HeavyMemory remembers, for one server and across its connections, the
// statement shapes whose plan sent them to the copy, so that the next
// statement of the same shape is not explained on the source again (#3378).
// The EXPLAIN is not free: MySQL materializes a derived table of one row
// while it plans (access type system), so the EXPLAIN of such a statement
// runs part of it on the source. A market-basket report paid 2 to 11 s of
// EXPLAIN on every run, each run on a new connection, before the copy
// answered it in 2.
//
// Only a verdict the plan gave (Policy.DecideStatement sent the statement to
// the copy: its cost, a full scan or a plan with no cost whose joins read
// many rows) is remembered. A cheap plan, an EXPLAIN that failed and a
// statement decided on its text are not, and nothing that happens to the
// statement after its plan is read (a copy too old, a refusal, a session
// setting) is remembered either: a hit only skips the EXPLAIN, and every
// other rung of the routing ladder still runs for each statement.
//
// The shape is Fingerprint, every value blanked: the same report run with
// other parameters is one shape. A statement whose plan would have been
// cheap then goes to the copy as its shape's earlier one did, for at most
// heavyMemoryTTL. What decides on a number the shape blanks is kept out: a
// statement with a LIMIT of a few rows (limitBounded) is always explained,
// and a hit carries no estimate of the result (ResultRows 0), the earlier
// statement's being of other values. Two names that differ only in case,
// not quoted, are one shape: routing only, the copy still answers or
// refuses each statement as its own.
//
// The key also holds the connection's database (the statement's unqualified
// names resolve there) and the policy (another threshold, another verdict).
//
// mu guards entries and is never held while the source is asked: two
// connections that explain one shape at once both remember it, the same
// verdict twice.
type HeavyMemory struct {
	mu      sync.Mutex
	entries map[heavyKey]heavyEntry
	// now is the clock; a test's seam.
	now func() time.Time
}

type heavyKey struct {
	db, shape string
	pol       Policy
}

type heavyEntry struct {
	d     Decision
	until time.Time
}

const (
	// heavyMemoryTTL: a new index or an ANALYZE on the source reaches
	// routing within five minutes, while a report run again and again
	// pays its EXPLAIN once per five minutes instead of on every run.
	heavyMemoryTTL = 5 * time.Minute
	// heavyMemoryMax: a reporting tool runs tens of report shapes; 256
	// bounds what one server holds to 256 statement texts.
	heavyMemoryMax = 256
	// heavyRemembered is added to a remembered verdict's reason, which is
	// the plan of an earlier statement and not this one's.
	heavyRemembered = "; remembered from an earlier statement of this shape, not explained again"
)

// NewHeavyMemory is an empty memory.
func NewHeavyMemory() *HeavyMemory {
	return &HeavyMemory{entries: map[heavyKey]heavyEntry{}, now: time.Now}
}

// recall is the remembered verdict for the shape, if it is still in time.
func (m *HeavyMemory) recall(db, shape string, pol Policy) (Decision, bool) {
	k := heavyKey{db: db, shape: shape, pol: pol}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[k]
	if !ok {
		return Decision{}, false
	}
	if !m.now().Before(e.until) {
		delete(m.entries, k)
		return Decision{}, false
	}
	return e.d, true
}

// remember keeps a verdict that sent the shape to the copy. When the memory
// is full, what has expired goes; if that is nothing, everything goes.
func (m *HeavyMemory) remember(db, shape string, pol Policy, d Decision) {
	d.ResultRows = 0
	d.Reason += heavyRemembered
	now := m.now()
	k := heavyKey{db: db, shape: shape, pol: pol}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, had := m.entries[k]; !had && len(m.entries) >= heavyMemoryMax {
		for k, e := range m.entries {
			if !now.Before(e.until) {
				delete(m.entries, k)
			}
		}
		if len(m.entries) >= heavyMemoryMax {
			clear(m.entries)
		}
	}
	m.entries[k] = heavyEntry{d: d, until: now.Add(heavyMemoryTTL)}
}
