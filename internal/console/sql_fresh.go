package console

import (
	"log/slog"
	"slices"
	"sync"
	"time"
)

// Fresh mode per server (#2546). A server's statements on the SQL port read
// tails when BINTRAIL_SQL_TAILS=on (every server, the switches deciding
// nothing) or when its registry entry says so (ServerEntry.SQLFreshOn: its
// saved choice, fresh when it saved none), unless BINTRAIL_SQL_TAILS=off
// (no server). The
// entry is applied by applySQLFresh, which the process serving the port runs
// every time it reads the registry again, so a switch saved elsewhere takes
// effect within one follow interval, never for a statement before the pool
// has room for it.

// Where a server's mode comes from (SQLModeOf).
const (
	SQLModeFromEnvironment = "environment"
	SQLModeFromSaved       = "saved"
	SQLModeFromDefault     = "default"
)

// slotSetter is what applySQLFresh resizes: the SQL runner.
type slotSetter interface{ SetMaxInFlight(n int) error }

// sqlFreshState is which servers read tails because of their switch, and the
// two slot counts the router planned. The tails' memory is one budget for
// the process, set aside while at least one server is fresh: the pool runs
// freshWorkers then and fastWorkers otherwise. Zero counts, a nil pool or
// equal counts: the pool is never moved (the capture process, or a router
// whose cores or --concurrency decide the count either way).
type sqlFreshState struct {
	// apply serializes applySQLFresh; mu guards on, which every statement
	// reads.
	apply sync.Mutex
	mu    sync.Mutex
	on    map[string]bool
	// since is when each server in on turned fresh: its answers from before
	// cannot say it caught up (SQLModeWarming).
	since map[string]time.Time

	pool                      slotSetter
	fastWorkers, freshWorkers int
	lowered                   bool
	// extra is how many more may run while the machine has memory free
	// (Config.SQLExtraSlots, #3717), for the log.
	extra int
}

func (f *sqlFreshState) resizes() bool {
	return f.pool != nil && f.fastWorkers > 0 && f.freshWorkers > 0 && f.fastWorkers != f.freshWorkers
}

func (f *sqlFreshState) isOn(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.on[id]
}

// ids are the servers in fresh mode because of their switch, sorted.
func (f *sqlFreshState) ids() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.on))
	for id := range f.on {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// FreshServerNames are the names of the servers in fresh mode because of
// their switch, sorted, for the router's startup lines.
func (s *Server) FreshServerNames() []string {
	var out []string
	for _, id := range s.fresh.ids() {
		out = append(out, s.serverName(id))
	}
	slices.Sort(out)
	return out
}

// FreshPostgresServerNames is FreshServerNames for the PostgreSQL servers
// alone, for the PostgreSQL router's startup lines: it answers no other, so
// a MySQL server listed fresh (an installation from before one family per
// installation) is not named there.
func (s *Server) FreshPostgresServerNames() []string {
	var out []string
	for _, id := range s.fresh.ids() {
		if s.SourceIsPostgres(id) {
			out = append(out, s.serverName(id))
		}
	}
	slices.Sort(out)
	return out
}

// SQLModeWarming reports whether server id is in fresh mode and still in
// its warm-up: no answer of the copy since fresh mode applied read every
// table it asked for with its tail. Tails are built after the first
// statement that reads each table, so right after the switch answers are as
// old as the snapshot. The warm-up ends at the first such answer and does
// not come back: an answer that reads no table, reads the change log, or
// reads a table that cannot have a tail says nothing about the others, and
// how far behind each answer is is the router's lag figure (data_age), not
// this. With BINTRAIL_SQL_TAILS=on, fresh mode applied when this process
// started.
func (s *Server) SQLModeWarming(id string) bool {
	var since time.Time
	if !tailsOff() {
		if s.routing != nil {
			since = s.routing.since
		}
	} else {
		s.fresh.mu.Lock()
		t, on := s.fresh.since[id]
		s.fresh.mu.Unlock()
		if !on {
			return false
		}
		since = t
	}
	ran := s.copyAges.lastTailedRan(id)
	return ran.IsZero() || ran.Before(since)
}

// tailsOnFor reports whether server id's statements on the port read tails.
func (s *Server) tailsOnFor(id string) bool {
	if !tailsOff() {
		return true
	}
	return s.fresh.isOn(id)
}

// SQLModeOf is server id's mode as its statements run it now, "fresh" or
// "fast", and where it comes from (SQLModeFrom*): the setting that decides
// for every server, the choice saved for this one, or the default. A server
// with no entry (the one given on the command line) has no switch and is
// fast by default.
func (s *Server) SQLModeOf(id string) (mode, from string) {
	switch {
	case !tailsOff():
		return "fresh", SQLModeFromEnvironment
	case tailsForcedOff():
		return "fast", SQLModeFromEnvironment
	}
	mode = "fast"
	if s.fresh.isOn(id) {
		mode = "fresh"
	}
	if s.cm != nil && s.cm.reg != nil {
		if e, ok := s.cm.reg.Get(id); ok && e.SQLFreshSaved() {
			return mode, SQLModeFromSaved
		}
	}
	return mode, SQLModeFromDefault
}

// applySQLFresh brings the servers that read tails to what the registry
// says. The order is what keeps statements and tails inside the process's
// memory: the pool is lowered BEFORE the first server reads tails, and
// raised only AFTER the last one stopped and its keepers' builds ended (up to
// tailSettleBound). A pool that cannot be lowered (the
// runner is closing) leaves the servers fast. A server turned fast, or
// deleted, has its keeper dropped, so nothing follows its index any more.
// With BINTRAIL_SQL_TAILS=on there is nothing to do: every server reads
// tails and the pool was planned for it at startup. With =off no server is
// wanted, whatever its entry says.
func (s *Server) applySQLFresh() {
	f := &s.fresh
	f.apply.Lock()
	defer f.apply.Unlock()
	if !tailsOff() {
		return
	}
	want := map[string]bool{}
	if s.cm != nil && s.cm.reg != nil && !tailsForcedOff() {
		for _, e := range s.cm.reg.List() {
			if e.SQLFreshOn() {
				want[e.ID] = true
			}
		}
	}
	f.mu.Lock()
	var on, off []string
	for id := range want {
		if !f.on[id] {
			on = append(on, id)
		}
	}
	for id := range f.on {
		if !want[id] {
			off = append(off, id)
		}
	}
	none := len(f.on) == 0
	f.mu.Unlock()

	if len(on) > 0 && none && f.resizes() && !f.lowered {
		if err := f.pool.SetMaxInFlight(f.freshWorkers); err != nil {
			slog.Warn("Engine Routing: a server is in fresh mode, but the statements that run at once could not be lowered to make room for its tails, so it stays in fast mode", "error", err)
			on = nil
		} else {
			f.lowered = true
			slog.Info("Engine Routing: a server turned to fresh mode; fewer statements run at once, to leave memory for the copy's tails",
				"statements_at_once", f.freshWorkers, "was", f.fastWorkers, "plus_if_memory", f.extra)
		}
	}
	f.mu.Lock()
	if f.on == nil {
		f.on, f.since = map[string]bool{}, map[string]time.Time{}
	}
	now := time.Now()
	for _, id := range on {
		f.on[id], f.since[id] = true, now
	}
	for _, id := range off {
		delete(f.on, id)
		delete(f.since, id)
	}
	left := len(f.on)
	f.mu.Unlock()
	// A process with no pool serves no port (capture, the web interface): it
	// keeps the list so a statement it does run reads right, and says
	// nothing, or every start would announce a port it does not have.
	say := slog.Info
	if f.pool == nil {
		say = slog.Debug
	}
	for _, id := range on {
		say("Engine Routing: fresh mode on: this server's statements read its newest captured changes over its snapshot", "server", s.serverName(id))
	}
	var dropped []*tailKeeper
	for _, id := range off {
		if k := s.dropTailKeeper(id); k != nil {
			dropped = append(dropped, k)
		}
		say("Engine Routing: fresh mode off: this server's statements read its snapshot alone", "server", s.serverName(id))
	}
	if left == 0 && f.lowered {
		// The dropped keepers' builds were told to end; what they read
		// still holds memory until they do. Waited for, within a bound: a
		// read the index does not give back is not a reason to keep the
		// pool small for minutes.
		settleWithin(dropped, tailSettleBound)
		if err := f.pool.SetMaxInFlight(f.fastWorkers); err != nil {
			slog.Warn("Engine Routing: no server is in fresh mode any more, but the statements that run at once could not be raised back", "error", err)
			return
		}
		f.lowered = false
		slog.Info("Engine Routing: no server is in fresh mode; the statements that run at once are back to their count",
			"statements_at_once", f.fastWorkers, "plus_if_memory", f.extra)
	}
}

// serverName is the registry name of id for a log line, id itself when the
// entry is gone.
func (s *Server) serverName(id string) string {
	if s.cm != nil && s.cm.reg != nil {
		if e, ok := s.cm.reg.Get(id); ok {
			return e.Name
		}
	}
	return id
}

// dropTailKeeper forgets server id's keeper and returns it (nil when it had
// none): its builds end now, and its files are removed once no statement can
// still read them.
func (s *Server) dropTailKeeper(id string) *tailKeeper {
	s.tails.mu.Lock()
	k := s.tails.by[id]
	delete(s.tails.by, id)
	s.tails.mu.Unlock()
	if k != nil {
		retireTailKeeper(k)
	}
	return k
}

// tailSettleBound is how long applySQLFresh waits for the builds of the
// keepers it dropped before it raises the pool.
const tailSettleBound = 5 * time.Second

// settleWithin waits for every build of ks to end, up to d, and says so when
// they did not.
func settleWithin(ks []*tailKeeper, d time.Duration) {
	if len(ks) == 0 {
		return
	}
	done := make(chan struct{})
	go func() {
		for _, k := range ks {
			k.settle()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		slog.Warn("Engine Routing: a tail build of a server turned to fast mode had not ended when more statements were let run at once; the memory it holds is given back when its read of the index ends", "waited", d)
	}
}

// retireTailKeeper closes k and removes its directory after tailKeepOld.
func retireTailKeeper(k *tailKeeper) {
	k.close()
	k.removeDirAfter(tailKeepOld)
}
