package pgshim

import (
	"context"
	"strings"
	"sync"
	"time"
)

// A table whose capture dropped its changes. Capture records in its ledger
// the changes it drops (a table below REPLICA IDENTITY FULL, a deferrable
// key) and the loss of its slot; the copy's recent changes of such a table
// are not served (the host's tails refuse it), so the copy reads it from its
// snapshot alone, which no later change reaches. With a forwarding account
// the source answers a statement that reads one, as table_not_captured,
// before the copy runs: whatever the connection read before. Without one
// (no forwarding account, a server that hides tables) the copy answers as it
// did, and the client is sent a NOTICE that names the table and when its
// snapshot was read, so that old rows are not taken for current ones.
//
// A table with no primary key is listed the same way (TableNotCaptured.NoKey,
// #3420): capture keeps its changes, but they name no row, so every update
// of the copy publishes it as its last full read left it. Its notice says
// that, and when that read was.
//
// The host says which tables (Binding.NotCaptured); this reads which tables
// a statement reads as apartFromSource does, by its text, and with more
// tables than it reads, never fewer: a text not read whole reads every
// table, a name without a schema is that name in any schema, and case is
// not compared.

// notCapturedRefusal is the error of a statement for the copy that reads a
// table capture does not keep whole, nil when it may run on the copy. The
// statement then goes to the source (fallTo). Where it cannot go there, it
// runs on the copy, with a NOTICE that says so.
func (s *session) notCapturedRefusal(ctx context.Context, text string) *pgErr {
	if s.bound == nil || s.bound.NotCaptured == nil {
		return nil
	}
	toks, _ := lexSQL(text)
	switch firstWord(toks) {
	case "show", "describe", "explain":
		// The copy's own commands (copy_command) that read no rows of a
		// table: the source would refuse them.
		return nil
	case "summarize":
		// A command of the copy's own that reads a table's rows: the source
		// does not have it, so the copy answers, and says so.
		return s.tellNotCaptured(ctx, summarizedQuery(text),
			"SUMMARIZE is a command of the copy's own that your PostgreSQL does not have, so the copy's answer is the one given.")
	}
	if !s.canFallBack() {
		return s.tellNotCaptured(ctx, text,
			"This connection sends nothing to your PostgreSQL (no forwarding user, or the server hides tables), so the copy's answer is the one given.")
	}
	lost, err := s.bound.NotCaptured(ctx)
	if perr := notCapturedStopped(ctx); perr != nil {
		return perr
	}
	if err != nil {
		// Not known which tables capture keeps whole: the source answers,
		// as for a table that is not.
		warnNotCapturedUnread(s, "the source answers the statement", err)
		s.fallTo(ReasonTableNotCaptured)
		// The error's own text (an address, an account of the index) goes
		// to the log, not to the client.
		return &pgErr{"55000", "which of the copy's tables capture keeps whole could not be read; DBTrail's log has the details"}
	}
	why := readsNotCaptured(text, lost)
	if why == "" {
		return nil
	}
	s.logger.Debug("pgshim: the statement reads a table capture does not keep whole; the source answers", "why", why)
	s.fallTo(ReasonTableNotCaptured)
	return &pgErr{"55000", why}
}

// notCapturedStopped is the error of a statement stopped while the host was
// asked which tables capture keeps whole (the client left, a cancel request,
// its time ran out), nil when it was not: such a statement is not sent
// again.
func notCapturedStopped(ctx context.Context) *pgErr {
	if ctx.Err() == nil {
		return nil
	}
	if perr := stoppedError(ctx); perr != nil {
		return perr
	}
	return &pgErr{"57014", "the statement was stopped"}
}

// tellNotCaptured is for a statement the copy answers whatever it reads
// (text, as the copy reads it): the client is sent a NOTICE before the rows
// when it reads a table capture did not keep whole, and one when that could
// not be told. because says why the copy's answer is the one given. Its
// error is only that of a statement stopped meanwhile.
func (s *session) tellNotCaptured(ctx context.Context, text, because string) *pgErr {
	lost, err := s.bound.NotCaptured(ctx)
	if perr := notCapturedStopped(ctx); perr != nil {
		return perr
	}
	if err != nil {
		warnNotCapturedUnread(s, "the copy answers, and the client is told it could not be checked", err)
		s.notice("DBTrail could not check whether capture kept the tables of this statement complete, so the answer may come from their snapshot without the changes made since. " + because)
		return nil
	}
	told, exact, all := readsNotCapturedTables(text, lost)
	for _, t := range told {
		s.notice(notCapturedNotice(t, exact, because))
	}
	// Every table it reads was told of: the copy's note that it read them
	// without their newest changes would say it a second time (runFree).
	s.notCapturedToldAll = all
	return nil
}

// summarizedQuery is what a SUMMARIZE reads, as a statement readsOf reads:
// its query (SUMMARIZE SELECT ...), or its table (SUMMARIZE t) read whole.
func summarizedQuery(text string) string {
	i := strings.Index(strings.ToLower(text), "summarize")
	if i < 0 {
		return text
	}
	rest := text[i+len("summarize"):]
	toks, _ := lexSQL(rest)
	switch firstWord(toks) {
	case "select", "with":
		return rest
	}
	return "SELECT * FROM " + rest
}

// readsNotCaptured says why the statement text (as the copy is handed it)
// may read one of lost, "" when it reads none of them.
func readsNotCaptured(text string, lost []TableNotCaptured) string {
	t, _, ok := readsNotCapturedTable(text, lost)
	if !ok {
		return ""
	}
	return t.Why
}

// notCapturedNotice is what a client is told when the copy answers a
// statement that reads t; exact false: its text does not say which tables it
// reads, and t is one of the tables it may read. because says why the
// copy's answer is the one given.
func notCapturedNotice(t TableNotCaptured, exact bool, because string) string {
	name := t.Schema + "." + t.Name
	reads := "reads " + name
	if !exact {
		reads = "may read " + name
	}
	if t.NoKey {
		// Capture kept its changes; they cannot be laid over its rows. Its
		// time is that of its last full read, given only when the copy's
		// file is that read (a file an update wrote is newer, by how much
		// its footer does not say).
		held := "which the copy holds as an earlier read or update of it left it"
		if !t.SnapshotRead.IsZero() {
			held = "which the copy holds as of its last full read (read from the source at " + t.SnapshotRead.UTC().Format("2006-01-02 15:04:05 UTC") + ")"
		}
		return "This statement " + reads + ", " + held + ": " + t.Why + ". " + because
	}
	taken := "its snapshot"
	if !t.SnapshotRead.IsZero() {
		taken = "its snapshot read from the source at " + t.SnapshotRead.UTC().Format("2006-01-02 15:04:05 UTC")
	}
	return "This statement " + reads + ", which capture did not keep whole (" + t.Why + "), so the copy answered it from " + taken +
		", without the changes made since. " + because
}

// readsNotCapturedTable is the table of lost the statement text may read,
// ok false when it reads none of them; exact false when its text is not read
// whole, and the table is the first of lost.
func readsNotCapturedTable(text string, lost []TableNotCaptured) (t TableNotCaptured, exact, ok bool) {
	tables, exact, _ := readsNotCapturedTables(text, lost)
	if len(tables) == 0 {
		return TableNotCaptured{}, false, false
	}
	return tables[0], exact, true
}

// readsNotCapturedTables is every table of lost the statement text may read,
// each once, in the order it names them; exact false when its text is not
// read whole, and the one table is the first of lost. all: it reads at least
// one table and every table it names is one of them.
func readsNotCapturedTables(text string, lost []TableNotCaptured) (tables []TableNotCaptured, exact, all bool) {
	if len(lost) == 0 {
		return nil, true, false
	}
	reads, why := readsOf(text, copyFuncs)
	if why != "" {
		// Which tables it reads is not told by its text: any of them.
		return lost[:1], false, false
	}
	seen := make(map[int]bool, len(lost))
	all = len(reads.refs) > 0
	for _, ref := range reads.refs {
		schema, name := "", ref.parts[len(ref.parts)-1].text
		switch len(ref.parts) {
		case 1:
		case 2:
			schema = ref.parts[0].text
		default:
			// A database before the schema: not read here.
			return lost[:1], false, false
		}
		// A WITH named as a lost table counts as that table: in doubt, the
		// source.
		found := false
		for i, t := range lost {
			if strings.EqualFold(t.Name, name) && (schema == "" || strings.EqualFold(t.Schema, schema)) {
				found = true
				if !seen[i] {
					seen[i] = true
					tables = append(tables, t)
				}
				break
			}
		}
		all = all && found
	}
	return tables, true, all
}

// notCapturedWarnEvery is how often a process says, at warn level, that it
// could not read which tables capture keeps whole: once per statement would
// flood the log while the index is down.
const notCapturedWarnEvery = time.Minute

var notCapturedWarned struct {
	mu sync.Mutex
	at time.Time
}

// warnNotCapturedUnread says, at most every notCapturedWarnEvery for the
// process (at debug level in between), that which tables capture keeps whole
// could not be read, and what was done instead.
func warnNotCapturedUnread(s *session, then string, err error) {
	notCapturedWarned.mu.Lock()
	due := time.Since(notCapturedWarned.at) >= notCapturedWarnEvery
	if due {
		notCapturedWarned.at = time.Now()
	}
	notCapturedWarned.mu.Unlock()
	msg := "pgshim: which of the copy's tables capture keeps whole could not be read; " + then
	if due {
		s.logger.Warn(msg+" (said once a minute)", "err", err)
		return
	}
	s.logger.Debug(msg, "err", err)
}
