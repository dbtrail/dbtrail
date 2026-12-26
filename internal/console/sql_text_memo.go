package console

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// sqlTextMemo remembers what a routed statement's text checks (#2533) found,
// so a statement over the same files does not read them again (#3643). A
// check reads every value of a column through a view: 100 ms and more over a
// table of millions of rows, on every routed statement, for an answer that
// cannot change while the files under the view do not.
//
// What an answer depends on is its key (sqlTextPlanned.key): the views script
// the check runs after, without the comment block it opens with (which says
// when it was generated); the check itself (its view, columns and patterns); whether
// the session reads under PostgreSQL's rules; and every file the checked view
// reads (views.Input.StateFiles), each by its path and its identity on disk
// (baseFileID: device, inode, size, time of last write). A refresh publishes
// new files and a resolved pair can be written again under the same name;
// either is a new key. A view that reads a file it does not name, or one that
// is not local (S3, a following view, a chain read through a glob), is not
// remembered: its check runs every time, as before.
//
// Fresh mode: a table's tail is one more file of its view, and the follower
// writes a new one about every second while changes arrive, so a key made of
// every file is new at almost every statement, and the check read the whole
// table again each time (#3856: 270 to 460 ms of a 0.75 s report over 5
// million rows). There the view is read in two parts (views.Input.TailParts):
// the table as its snapshot published it, remembered by the snapshot's files
// alone (sqlTextPlanned.stateKey), and the rows the tail gives the view, a few
// small files read at every new tail. The view returns the snapshot's rows
// the tail does not replace and every row of the tail, so a value in neither
// part is not in the view, and a value in the tail's rows is: that half is
// exact. A value in the snapshot's rows may be in a row the tail replaced,
// which the view does not return. So it is the statement that finds one
// that is declined (its text says the snapshot, sqlTextViewCheck.stateWhat),
// and from then until the snapshot's files change the check reads the view,
// as before. Nothing is ever answered for rows no check read.
//
// Both answers are remembered: no value found (the check is left out of the
// script) and a value found, which the copy then declines without reading
// (sqlsandbox.DeclineSQL over a condition that holds, with the same text, so
// the statement fails as it did). Any other end of the run (memory run out,
// time, a file replaced while it was read) is not an answer and is not
// remembered.
//
// After a statement that ended with no error, the files of every local check
// are looked at again, the ones left out as remembered and the ones that
// ran: if they changed or cannot be read, the statement read files no check
// looked at, and it ends declined (sqlsandbox.DeclineError), so under
// routing MySQL answers it; the next statement checks the files as they are.
// A statement that ends declined stores no answer for files that changed.
//
// Safe for concurrent use; mu guards entries and tick, and is never held
// while a file is looked at or a statement runs. Two statements that miss at
// once both read, and both store the same answer.
type sqlTextMemo struct {
	mu      sync.Mutex
	entries map[string]sqlTextMemoEntry
	tick    uint64
	// scans counts the checks handed to a worker to read: what the memo
	// saves, for a test to see.
	scans atomic.Int64
}

// sqlTextMemoMax bounds the memo: a key is a table's files under one shape of
// check, and a server with this many distinct ones in use at once reads some
// of them again.
const sqlTextMemoMax = 1024

type sqlTextMemoEntry struct {
	declined bool
	used     uint64
}

// sqlTextPlanned is one check of a statement's script, as the memo planned it.
type sqlTextPlanned struct {
	check sqlTextViewCheck
	// key is "" when the answer is not remembered.
	key string
	// files and ids are what key was made of: the view's files and their
	// identities when the plan was made, compared again after the run.
	files, ids []string
	// forced: a remembered decline, raised without reading.
	forced bool
	// skipped: remembered as finding nothing, so left out of the script.
	// Its files are looked at again after the run (record): the statement
	// read them, and nothing checked what it read if they changed.
	skipped bool
	// stateKey is the key of the view's snapshot part, its files without the
	// tail's (#3856), and part is which parts the script reads in place of
	// the view: sqlTextTail when the snapshot part is remembered as holding
	// no value, sqlTextBoth when nothing is remembered of it. "" reads the
	// view.
	stateKey string
	part     string
}

const (
	sqlTextTail = "tail"
	sqlTextBoth = "both"
)

// sqlTextPlan is the checks a statement's script holds, in its order, with
// the ones left out of it as remembered (sqlTextPlanned.skipped).
type sqlTextPlan struct {
	checks []sqlTextPlanned
}

// counts is how many checks the plan left out, raised without a read and
// handed to the worker to read, for the statement's log line.
func (p *sqlTextPlan) counts() (skipped, forced, run int) {
	if p == nil {
		return 0, 0, 0
	}
	for _, pc := range p.checks {
		switch {
		case pc.skipped:
			skipped++
		case pc.forced:
			forced++
		default:
			run++
		}
	}
	return skipped, forced, run
}

// plan writes the end of a views script that runs guards' checks, leaving out
// each one remembered as finding nothing and raising, without a read, the first
// one remembered as finding a value. in is the input script was generated
// from. The plan goes back to record with the statement's error.
//
// The order is today's: the checks run one after another and the first value
// found ends the statement with its check's text, so a check before a
// remembered decline still runs, and nothing after it does.
func (m *sqlTextMemo) plan(in views.Input, script string, guards []sqlTextGuard, postgresRules bool) (*sqlTextPlan, string) {
	checks := sqlTextChecks(guards)
	if len(checks) == 0 {
		return nil, ""
	}
	tables := map[string]views.BaselineTable{}
	for _, sv := range in.SelectedStateViews() {
		tables[sv.Ref] = sv.Table
	}
	base := sqlTextScriptDigest(script, postgresRules)
	p := &sqlTextPlan{}
	var b strings.Builder
	for _, c := range checks {
		pc := sqlTextPlanned{check: c}
		if t, ok := tables[c.view]; ok {
			if files, ok := in.StateFiles(t); ok {
				if ids := sqlTextFileIDs(files); ids != nil {
					pc.key, pc.files, pc.ids = sqlTextKey(base, c, files, ids), files, ids
				}
			}
		}
		if pc.key != "" {
			if declined, ok := m.lookup(pc.key); ok {
				pc.skipped, pc.forced = !declined, declined
			}
		}
		p.checks = append(p.checks, pc)
		switch {
		case pc.skipped:
			continue
		case pc.forced:
			b.WriteString(sqlsandbox.DeclineSQL("true", c.what))
			return p, b.String()
		}
		m.scans.Add(1)
		if pc.key != "" {
			// A key was made, so the view's table is known.
			if state, tail, stateFiles, split := sqlTextParts(in, tables[c.view], pc.files); split {
				pc.stateKey = sqlTextKey(sqlTextPartDigest(state, postgresRules), c, stateFiles, pc.ids[:len(stateFiles)])
				switch declined, known := m.lookup(pc.stateKey); {
				case !known:
					pc.part = sqlTextBoth
					b.WriteString(sqlsandbox.DeclineSQL(c.over(state), c.stateWhat))
					b.WriteString(sqlsandbox.DeclineSQL(c.over(tail), c.what))
				case !declined:
					pc.part = sqlTextTail
					b.WriteString(sqlsandbox.DeclineSQL(c.over(tail), c.what))
				}
				p.checks[len(p.checks)-1] = pc
			}
		}
		if pc.part == "" {
			b.WriteString(c.sql())
		}
	}
	return p, b.String()
}

// sqlTextParts is the view of t as its two parts (views.Input.TailParts) and
// the files of the snapshot part, which are the first of files, the view's
// (views.Input.StateFiles lists the tail's last). split is false for a table
// with no tail, or one whose view is not read in parts.
func sqlTextParts(in views.Input, t views.BaselineTable, files []string) (state, tail string, stateFiles []string, split bool) {
	if t.Tail == nil {
		return "", "", nil, false
	}
	state, tail, ok := in.TailParts(t)
	if !ok {
		return "", "", nil, false
	}
	published := t
	published.Tail = nil
	stateFiles, ok = in.StateFiles(published)
	if !ok || len(stateFiles) > len(files) || !slices.Equal(stateFiles, files[:len(stateFiles)]) {
		return "", "", nil, false
	}
	return state, tail, stateFiles, true
}

// sqlTextPartDigest stands where the script's digest does in the key of a
// view's snapshot part: the part's own query, which names every file it
// reads and every cast it makes, with the session's rules. Not the script,
// which names the tail's files and so changes with every tail.
func sqlTextPartDigest(state string, postgresRules bool) string {
	h := sha256.New()
	h.Write([]byte("snapshot part\x00"))
	h.Write([]byte(state))
	if postgresRules {
		h.Write([]byte("\x00postgres rules"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// record remembers what the checks of p found, from err, the statement's end:
// nil, every check found nothing; a decline one of them raised
// (sqlsandbox.DeclinedBy), the ones before it found nothing and it found a
// value. Anything else is not an answer. Only a check whose files are still
// the ones it was planned over is remembered: a refresh between the plan and
// the read would store the new files' answer under the old ones.
//
// It returns the statement's error, or, for a statement that ended with none,
// a decline: when the files of a check, left out or run, are not the ones it
// was planned over (the statement read files no check looked at), and when
// the plan ended in a remembered decline (whatever ran, it was not these
// checks). Under routing MySQL answers it, as for a value found. The
// caller drops what the run returned (sqlTextDeclinedRun).
func (m *sqlTextMemo) record(p *sqlTextPlan, err error) error {
	if p == nil || len(p.checks) == 0 {
		return err
	}
	declined := -1
	// inState: the decline is of the snapshot part of the check declined.
	inState := false
	if err != nil {
		found := 0
		for i, pc := range p.checks {
			if !pc.skipped && sqlsandbox.DeclinedBy(err, pc.check.what) {
				declined, found = i, found+1
			}
			if pc.part == sqlTextBoth && sqlsandbox.DeclinedBy(err, pc.check.stateWhat) {
				declined, found, inState = i, found+1, true
			}
		}
		if found != 1 {
			var q *sqlsandbox.QueryError
			if errors.As(err, &q) && q.Check {
				slog.Debug("console: a text check's answer is not remembered: the error does not name exactly one of the statement's checks",
					"checks_named", found)
			}
			return err
		}
	} else {
		if last := p.checks[len(p.checks)-1]; last.forced {
			// A decline raised without a read cannot end in no error:
			// whatever ran, it was not these checks, and the answer
			// remembered is a decline.
			slog.Debug("console: a statement planned to decline ended with no error; it is declined", "view", last.check.view)
			return sqlsandbox.DeclineError(last.check.what)
		}
		for _, pc := range p.checks {
			if pc.key == "" {
				// Not local, nothing to look at again (plan).
				continue
			}
			ids := sqlTextFileIDs(pc.files)
			if slices.Equal(ids, pc.ids) {
				continue
			}
			// A check left out as remembered, or one that ran: either way
			// the statement read files that are not the ones checked.
			how := "changed"
			if ids == nil {
				how = "could not be read"
			}
			logSQLTextChanged(pc.check.view, how)
			return sqlsandbox.DeclineError(sqlTextChangedWhat(pc.check.label))
		}
	}
	for i, pc := range p.checks {
		if declined >= 0 && i > declined {
			break
		}
		if pc.forced || pc.skipped {
			// Nothing new to remember.
			continue
		}
		if pc.key == "" {
			continue
		}
		if !slices.Equal(sqlTextFileIDs(pc.files), pc.ids) {
			slog.Debug("console: a text check's answer is not remembered: its files changed during the statement", "view", pc.check.view)
			continue
		}
		switch {
		case pc.part == sqlTextBoth && i == declined && inState:
			// A value in the snapshot's rows, which the view may not
			// return: the next statements read the view. Nothing is known
			// of the view over this tail, which was not read.
			m.store(pc.stateKey, true)
			continue
		case pc.part == sqlTextBoth:
			// The snapshot part was read to its end and held no value.
			m.store(pc.stateKey, false)
		}
		m.store(pc.key, i == declined)
	}
	return err
}

func (m *sqlTextMemo) lookup(key string) (declined, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[key]
	if ok {
		m.tick++
		e.used = m.tick
		m.entries[key] = e
	}
	return e.declined, ok
}

func (m *sqlTextMemo) store(key string, declined bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries == nil {
		m.entries = map[string]sqlTextMemoEntry{}
	}
	if _, ok := m.entries[key]; !ok && len(m.entries) >= sqlTextMemoMax {
		// The least recently used goes: one pass over a bounded map, only
		// when a new key arrives at a full memo.
		oldest, at := "", uint64(0)
		for k, e := range m.entries {
			if oldest == "" || e.used < at {
				oldest, at = k, e.used
			}
		}
		delete(m.entries, oldest)
	}
	m.tick++
	m.entries[key] = sqlTextMemoEntry{declined: declined, used: m.tick}
}

// sqlTextFileIDs is each file's identity on disk (baseFileID), nil when one
// cannot be read: an answer over a file that cannot be told apart from its
// next version is not remembered.
func sqlTextFileIDs(files []string) []string {
	ids := make([]string, len(files))
	for i, f := range files {
		if ids[i] = baseFileID(f); ids[i] == "" {
			return nil
		}
	}
	return ids
}

// sqlTextScriptDigest is the views script without the comment block it
// opens with, with the session's rules: what a check's answer depends on
// besides its own text and its files. That block (views.Generate's header)
// says when and by which build the script was generated, which changes
// nothing a view reads. Every line after it is kept as it is, comments
// included: a line that starts with -- further down can be inside a quoted
// name or string, which is what the view reads.
func sqlTextScriptDigest(script string, postgresRules bool) string {
	h := sha256.New()
	h.Write([]byte(sqlTextWithoutHeader(script)))
	if postgresRules {
		h.Write([]byte("\x00postgres rules"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// sqlTextWithoutHeader is script from its first line that is neither empty
// nor a comment.
func sqlTextWithoutHeader(script string) string {
	rest := script
	for rest != "" {
		line, after, _ := strings.Cut(rest, "\n")
		if t := strings.TrimSpace(line); t != "" && !strings.HasPrefix(t, "--") {
			return rest
		}
		rest = after
	}
	return ""
}

// sqlTextKey is one check's key: the script's digest, the check, and its
// view's files. Each part is written with its length, so no two lists of
// parts write the same bytes.
func sqlTextKey(script string, c sqlTextViewCheck, files, ids []string) string {
	h := sha256.New()
	for _, s := range []string{script, c.view, c.cond, c.what} {
		writeSQLTextKeyPart(h, s)
	}
	for i := range files {
		writeSQLTextKeyPart(h, files[i])
		writeSQLTextKeyPart(h, ids[i])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeSQLTextKeyPart(h hash.Hash, s string) {
	var n [8]byte
	for i, l := 0, uint64(len(s)); i < 8; i++ {
		n[i] = byte(l >> (8 * i))
	}
	h.Write(n[:])
	h.Write([]byte(s))
}

// sqlTextChangedWhat is the decline of a statement that read the files of
// the table label while they changed, or could not be read: the text check
// was of other files, so its answer does not cover what the statement read.
// The next statement checks the files as they are.
func sqlTextChangedWhat(label string) string {
	return fmt.Sprintf("the files of %s changed or could not be read while the statement ran (running it again reads them as they are now), so it", label)
}

// sqlTextChangedLoggedAt is when logSQLTextChanged last logged at info
// level, in Unix nanoseconds.
var sqlTextChangedLoggedAt atomic.Int64

// logSQLTextChanged logs a statement declined because the files of view
// changed or could not be read (how) while it ran: at info once a minute,
// the rest at debug, as a refresh under a busy port can decline many.
func logSQLTextChanged(view, how string) {
	const msg = "console: a statement read files whose text was not checked; it is declined"
	now := time.Now().UnixNano()
	last := sqlTextChangedLoggedAt.Load()
	if now-last >= int64(time.Minute) && sqlTextChangedLoggedAt.CompareAndSwap(last, now) {
		slog.Info(msg+" (more of these this minute are logged at debug level)", "view", view, "files", how)
		return
	}
	slog.Debug(msg, "view", view, "files", how)
}

// sqlTextDeclinedRun is the run's result after record: a run that ended with
// no error and that record declined (err) is not answered, so a result it
// spooled to a file is closed here, giving back its file and its share of
// the disk; nothing else holds it.
func sqlTextDeclinedRun(res sqlsandbox.Result, runErr, err error) (sqlsandbox.Result, error) {
	if runErr == nil && err != nil {
		if res.Spool != nil {
			res.Spool.Close()
		}
		return sqlsandbox.Result{}, err
	}
	return res, err
}
