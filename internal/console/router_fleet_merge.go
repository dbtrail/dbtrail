package console

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"
)

// mergeRouterDocs adds up the documents of several routers into one, in the
// shape of one router's, so the page reads it as it reads one. The rule of
// each field, written before the code (#3585):
//
//   - Counts (copy, mysql, refused, reasons, answers' count, errors,
//     timeouts and seconds, join_orders, heavy_older_on_copy, unrouted,
//     data_age_unknown, fresh_wait's counts, a statement row's counts, the
//     pool's workers, running, waiting and worker processes started): added.
//   - A longest or worst value (slowest_seconds, data_age_max_seconds, a
//     row's max age): the largest. A row's min age: the smallest.
//   - The last answer's lag (data_as_of with data_age_seconds,
//     behind_source_*, a row's last age): the worst router's, never the
//     smaller one: a lag is never said smaller than it was.
//   - Since when (counting_since): the earliest. When the copies were read
//     (copy_snapshots_read_at) and a copy's snapshot (copy_snapshot): the
//     oldest, so a router that stopped reading is not hidden by one that
//     did not.
//   - Yes or no that warns (cannot_route, account_refused,
//     session_untracked, sql_mode_warming, data_age_pending,
//     behind_source_pending, a row's pending, statement_table): yes if any
//     says yes.
//   - Settings (listen, read_only, cost_threshold, scan_rows, fresh,
//     sql_mode_forced(_from), fresh_by_default, per_server_mode, the pool's
//     threads, memory, statements per worker and cores note, a server's
//     sql_mode, fresh_wait's limit): the first router's, and when another
//     says otherwise the field is named in differ. per_server_mode is yes
//     only if every router says so: a router older than the switch answers
//     every server in one mode.
//   - A median (fresh_wait's median_wait_ms) cannot be added up: kept when
//     one router has it, dropped when two or more do (counted per server
//     over every document, so a third router cannot bring one back).
//   - The per-statement table: rows of the same statement and side are one
//     row; then most time first, cut at the limit, the statements of the
//     rows cut counted as not counted.
//   - copies_unreadable (servers whose copy a router cannot read): every
//     server any router names, once, sorted.
//   - version: the highest, so a newer router is said so.
//   - instance (which router process): the document's with one router;
//     none with several, which are no one process.
//
// The documents are not changed: every map and pointer of the result is new.
func mergeRouterDocs(docs []*RouterStatusDoc) (*RouterStatusDoc, []string) {
	if len(docs) == 0 {
		return nil, nil
	}
	first := docs[0]
	out := &RouterStatusDoc{
		Version: first.Version, Listen: first.Listen, ReadOnly: first.ReadOnly, CostThreshold: first.CostThreshold,
		ScanRows: first.ScanRows, CopySnapshotsReadAt: first.CopySnapshotsReadAt, Fresh: cloneBool(first.Fresh),
		SQLModeForced: first.SQLModeForced, SQLModeForcedFrom: first.SQLModeForcedFrom, FreshByDefault: first.FreshByDefault,
		PerServerMode: first.PerServerMode, CopiesUnreadable: slices.Clone(first.CopiesUnreadable),
		RouterNumbers: RouterNumbers{CountingSince: first.CountingSince, StatementTable: first.StatementTable,
			Pool: clonePool(first.Pool), Servers: map[string]RouterServerNumbers{}},
	}
	differ := []string{}
	// medians counts, per server, the routers that sent a median wait.
	medians := map[string]int{}
	note := func(name string, same bool) {
		if !same && !slices.Contains(differ, name) {
			differ = append(differ, name)
		}
	}
	for i, d := range docs {
		if i > 0 {
			note("listen", d.Listen == first.Listen)
			note("read_only", d.ReadOnly == first.ReadOnly)
			note("cost_threshold", d.CostThreshold == first.CostThreshold)
			note("scan_rows", d.ScanRows == first.ScanRows)
			note("fresh", sameBool(d.Fresh, first.Fresh))
			note("sql_mode_forced", d.SQLModeForced == first.SQLModeForced && d.SQLModeForcedFrom == first.SQLModeForcedFrom)
			note("fresh_by_default", d.FreshByDefault == first.FreshByDefault)
			note("per_server_mode", d.PerServerMode == first.PerServerMode)
			out.Version = max(out.Version, d.Version)
			out.PerServerMode = out.PerServerMode && d.PerServerMode
			out.CountingSince = earlierTime(out.CountingSince, d.CountingSince)
			out.CopySnapshotsReadAt = earlierTime(out.CopySnapshotsReadAt, d.CopySnapshotsReadAt)
			out.StatementTable = out.StatementTable || d.StatementTable
			out.Pool = addPool(out.Pool, d.Pool, note)
			for _, id := range d.CopiesUnreadable {
				if !slices.Contains(out.CopiesUnreadable, id) {
					out.CopiesUnreadable = append(out.CopiesUnreadable, id)
				}
			}
		}
		for _, id := range slices.Sorted(maps.Keys(d.Servers)) {
			n := d.Servers[id]
			if n.FreshWait != nil && n.FreshWait.MedianWaitMS != nil {
				medians[id]++
			}
			have, ok := out.Servers[id]
			if !ok {
				out.Servers[id] = cloneServerNumbers(n)
				continue
			}
			out.Servers[id] = addServerNumbers(id, have, n, note)
		}
	}
	for id, n := range out.Servers {
		if medians[id] > 1 && n.FreshWait != nil {
			fw := *n.FreshWait
			fw.MedianWaitMS = nil
			n.FreshWait = &fw
			out.Servers[id] = n
		}
		if n.Statements != nil && len(docs) > 1 {
			n.Statements = settleStatementTable(n.Statements)
			out.Servers[id] = n
		}
	}
	if len(docs) > 1 {
		slices.Sort(out.CopiesUnreadable)
	} else {
		out.Instance = first.Instance
	}
	if len(differ) == 0 {
		differ = nil
	}
	return out, differ
}

func cloneBool(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}

func sameBool(a, b *bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func cloneInt(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneFloat(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneCounts(m map[string]uint64) map[string]uint64 {
	if m == nil {
		return nil
	}
	return maps.Clone(m)
}

// addCounts adds b into a copy of a. Nil and nil stay nil; Reasons, which is
// never null, is given an empty map by its caller.
func addCounts(a, b map[string]uint64) map[string]uint64 {
	if a == nil && b == nil {
		return nil
	}
	out := cloneCounts(a)
	if out == nil {
		out = map[string]uint64{}
	}
	for k, v := range b {
		out[k] += v
	}
	return out
}

// earlierTime is the earlier of two RFC 3339 times, an empty one not
// counting. Two that do not parse are compared as text.
func earlierTime(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	ta, ea := time.Parse(time.RFC3339, a)
	tb, eb := time.Parse(time.RFC3339, b)
	if ea != nil || eb != nil {
		return min(a, b)
	}
	if tb.Before(ta) {
		return b
	}
	return a
}

func clonePool(p *RouterPoolNumbers) *RouterPoolNumbers {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func addPool(a, b *RouterPoolNumbers, note func(string, bool)) *RouterPoolNumbers {
	switch {
	case b == nil:
		return a
	case a == nil:
		return clonePool(b)
	}
	note("pool settings", a.ThreadsEach == b.ThreadsEach && a.MemoryEach == b.MemoryEach && a.StatementsPerWorker == b.StatementsPerWorker)
	out := *a
	out.Workers += b.Workers
	out.Running += b.Running
	out.Waiting += b.Waiting
	out.WorkerProcessesStarted += b.WorkerProcessesStarted
	out.IfMemory += b.IfMemory
	out.IfMemoryStarted += b.IfMemoryStarted
	out.IfMemoryNoRoom += b.IfMemoryNoRoom
	out.IfMemoryUnreadable += b.IfMemoryUnreadable
	return &out
}

func cloneAnswers(m map[string]RouteAnswers) map[string]RouteAnswers {
	if m == nil {
		return nil
	}
	return maps.Clone(m)
}

func addRouteAnswers(a, b RouteAnswers) RouteAnswers {
	return RouteAnswers{Count: a.Count + b.Count, Errors: a.Errors + b.Errors, Timeouts: a.Timeouts + b.Timeouts,
		Seconds: a.Seconds + b.Seconds, SlowestSeconds: max(a.SlowestSeconds, b.SlowestSeconds)}
}

func cloneServerNumbers(n RouterServerNumbers) RouterServerNumbers {
	out := n
	out.Reasons = cloneCounts(n.Reasons)
	if out.Reasons == nil {
		out.Reasons = map[string]uint64{}
	}
	out.DataAgeSeconds = cloneInt(n.DataAgeSeconds)
	out.DataAgeMaxSeconds = cloneInt(n.DataAgeMaxSeconds)
	out.BehindSourceSeconds = cloneInt(n.BehindSourceSeconds)
	if n.FreshWait != nil {
		fw := *n.FreshWait
		fw.Skipped = cloneCounts(n.FreshWait.Skipped)
		fw.MedianWaitMS = cloneFloat(n.FreshWait.MedianWaitMS)
		out.FreshWait = &fw
	}
	out.Answers = cloneAnswers(n.Answers)
	out.JoinOrders = cloneCounts(n.JoinOrders)
	out.HeavyOlderOnCopy = cloneCounts(n.HeavyOlderOnCopy)
	if n.Unrouted != nil {
		u := *n.Unrouted
		out.Unrouted = &u
	}
	if n.Statements != nil {
		st := *n.Statements
		st.Rows = make([]RouterStatementRow, len(n.Statements.Rows))
		for i, r := range n.Statements.Rows {
			st.Rows[i] = cloneStatementRow(r)
		}
		out.Statements = &st
	}
	return out
}

// worseAge says b's age is larger than a's (a nil age is no age).
func worseAge(a, b *int64) bool {
	return b != nil && (a == nil || *b > *a)
}

func maxAge(a, b *int64) *int64 {
	if worseAge(a, b) {
		return cloneInt(b)
	}
	return a
}

func addServerNumbers(id string, a, b RouterServerNumbers, note func(string, bool)) RouterServerNumbers {
	out := a
	out.Copy += b.Copy
	out.MySQL += b.MySQL
	out.Refused += b.Refused
	out.Reasons = addCounts(a.Reasons, b.Reasons)
	out.CannotRoute = a.CannotRoute || b.CannotRoute
	out.AccountRefused = a.AccountRefused || b.AccountRefused
	out.SessionUntracked = a.SessionUntracked || b.SessionUntracked
	// The oldest snapshot: earlierTime skips an empty one.
	out.CopySnapshot = earlierTime(a.CopySnapshot, b.CopySnapshot)
	if worseAge(a.DataAgeSeconds, b.DataAgeSeconds) {
		out.DataAsOf, out.DataAgeSeconds = b.DataAsOf, cloneInt(b.DataAgeSeconds)
	}
	out.DataAgeMaxSeconds = maxAge(a.DataAgeMaxSeconds, b.DataAgeMaxSeconds)
	out.DataAgeUnknown = a.DataAgeUnknown + b.DataAgeUnknown
	out.DataAgeUnknownReason = cmp.Or(a.DataAgeUnknownReason, b.DataAgeUnknownReason)
	out.DataAgePending = a.DataAgePending || b.DataAgePending
	if worseAge(a.BehindSourceSeconds, b.BehindSourceSeconds) {
		out.BehindSourceSeconds, out.BehindSourceRan = cloneInt(b.BehindSourceSeconds), b.BehindSourceRan
	}
	out.BehindSourcePending = a.BehindSourcePending || b.BehindSourcePending
	out.BehindSourceUnknownReason = cmp.Or(a.BehindSourceUnknownReason, b.BehindSourceUnknownReason)
	if a.SQLMode != "" && b.SQLMode != "" {
		note(fmt.Sprintf("sql_mode of %s", id), a.SQLMode == b.SQLMode && a.SQLModeFrom == b.SQLModeFrom)
	}
	if a.SQLMode == "" {
		out.SQLMode, out.SQLModeFrom = b.SQLMode, b.SQLModeFrom
	}
	out.SQLModeWarming = a.SQLModeWarming || b.SQLModeWarming
	out.FreshWait = addFreshWait(id, a.FreshWait, b.FreshWait, note)
	if a.Answers != nil || b.Answers != nil {
		out.Answers = cloneAnswers(a.Answers)
		if out.Answers == nil {
			out.Answers = map[string]RouteAnswers{}
		}
		for side, v := range b.Answers {
			out.Answers[side] = addRouteAnswers(out.Answers[side], v)
		}
	}
	out.JoinOrders = addCounts(a.JoinOrders, b.JoinOrders)
	out.HeavyOlderOnCopy = addCounts(a.HeavyOlderOnCopy, b.HeavyOlderOnCopy)
	switch {
	case b.Unrouted == nil:
	case a.Unrouted == nil:
		u := *b.Unrouted
		out.Unrouted = &u
	default:
		u := addRouteAnswers(*a.Unrouted, *b.Unrouted)
		out.Unrouted = &u
	}
	out.Statements = addStatementTables(a.Statements, b.Statements)
	return out
}

func addFreshWait(id string, a, b *RouterFreshWait, note func(string, bool)) *RouterFreshWait {
	switch {
	case b == nil:
		return a
	case a == nil:
		fw := *b
		fw.Skipped = cloneCounts(b.Skipped)
		fw.MedianWaitMS = cloneFloat(b.MedianWaitMS)
		return &fw
	}
	note(fmt.Sprintf("fresh_wait limit of %s", id), a.LimitMS == b.LimitMS)
	out := *a
	out.Statements += b.Statements
	out.Reached += b.Reached
	out.RanOut += b.RanOut
	out.Cancelled += b.Cancelled
	out.Skipped = addCounts(a.Skipped, b.Skipped)
	if out.Skipped == nil {
		out.Skipped = map[string]uint64{}
	}
	// The first median found is carried; mergeRouterDocs drops it once a
	// second router has one (medians), whatever order they come in.
	if out.MedianWaitMS == nil {
		out.MedianWaitMS = cloneFloat(b.MedianWaitMS)
	}
	out.PositionRefused = cmp.Or(a.PositionRefused, b.PositionRefused)
	out.LastSkipDetail = cmp.Or(a.LastSkipDetail, b.LastSkipDetail)
	return &out
}

func cloneStatementRow(r RouterStatementRow) RouterStatementRow {
	out := r
	out.Reasons = cloneCounts(r.Reasons)
	if out.Reasons == nil {
		out.Reasons = map[string]uint64{}
	}
	if r.Fresh != nil {
		f := *r.Fresh
		f.LastAgeSeconds, f.MinAgeSeconds, f.MaxAgeSeconds = cloneInt(r.Fresh.LastAgeSeconds), cloneInt(r.Fresh.MinAgeSeconds), cloneInt(r.Fresh.MaxAgeSeconds)
		out.Fresh = &f
	}
	return out
}

// addStatementTables puts b's rows beside a's, a row of the same statement
// and side added into the one there. The order and the limit are settled
// once every router is in (settleStatementTable).
func addStatementTables(a, b *RouterStatementTable) *RouterStatementTable {
	switch {
	case b == nil:
		return a
	case a == nil:
		st := *b
		st.Rows = make([]RouterStatementRow, len(b.Rows))
		for i, r := range b.Rows {
			st.Rows[i] = cloneStatementRow(r)
		}
		return &st
	}
	out := *a
	out.Rows = slices.Clone(a.Rows)
	out.NotCounted += b.NotCounted
	out.Limit = max(a.Limit, b.Limit)
	for _, r := range b.Rows {
		i := slices.IndexFunc(out.Rows, func(o RouterStatementRow) bool { return o.Statement == r.Statement && o.Side == r.Side })
		if i < 0 {
			out.Rows = append(out.Rows, cloneStatementRow(r))
			continue
		}
		o := out.Rows[i]
		o.RouteAnswers = addRouteAnswers(o.RouteAnswers, r.RouteAnswers)
		o.Reasons = addCounts(o.Reasons, r.Reasons)
		o.Fresh = addStatementFresh(o.Fresh, r.Fresh)
		out.Rows[i] = o
	}
	return &out
}

func addStatementFresh(a, b *RouterStatementFresh) *RouterStatementFresh {
	switch {
	case b == nil:
		return a
	case a == nil:
		f := *b
		f.LastAgeSeconds, f.MinAgeSeconds, f.MaxAgeSeconds = cloneInt(b.LastAgeSeconds), cloneInt(b.MinAgeSeconds), cloneInt(b.MaxAgeSeconds)
		return &f
	}
	out := *a
	if worseAge(a.LastAgeSeconds, b.LastAgeSeconds) {
		out.LastAgeSeconds, out.LastAsOf = cloneInt(b.LastAgeSeconds), b.LastAsOf
	}
	switch {
	case b.MinAgeSeconds == nil:
	case a.MinAgeSeconds == nil || *b.MinAgeSeconds < *a.MinAgeSeconds:
		out.MinAgeSeconds = cloneInt(b.MinAgeSeconds)
	}
	out.MaxAgeSeconds = maxAge(a.MaxAgeSeconds, b.MaxAgeSeconds)
	out.Known += b.Known
	out.Unknown += b.Unknown
	out.UnknownReason = cmp.Or(a.UnknownReason, b.UnknownReason)
	out.Pending = a.Pending || b.Pending
	out.Tailed += b.Tailed
	out.Snapshot += b.Snapshot
	return &out
}

// settleStatementTable orders the added rows most time first and cuts them
// at the limit; the statements of the rows cut go to NotCounted, as a
// router counts the statements its full table has no row for.
func settleStatementTable(st *RouterStatementTable) *RouterStatementTable {
	out := *st
	out.Rows = slices.Clone(st.Rows)
	slices.SortStableFunc(out.Rows, func(a, b RouterStatementRow) int {
		return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.Statement, b.Statement), cmp.Compare(a.Side, b.Side))
	})
	if out.Limit > 0 && len(out.Rows) > out.Limit {
		for _, r := range out.Rows[out.Limit:] {
			out.NotCounted += r.Count
		}
		out.Rows = out.Rows[:out.Limit]
	}
	if out.Rows == nil {
		out.Rows = []RouterStatementRow{}
	}
	return &out
}
