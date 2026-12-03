package shim

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
)

// The answer note (#3435). A person at the mysql client or MySQL Shell cannot
// tell from a result whether the copy or MySQL answered it. #3023 kept that
// off the wire because applications and their drivers act on warnings; a
// person at a terminal is the one asking. So a connection whose client named
// itself mysql or mysqlsh in its connection attributes gets one note per
// statement the port answers with the copy or with MySQL:
//
//	Note 1105  answered by the copy, data indexed through 2026-12-02T14:03:11Z (42 seconds old)
//	Note 1105  answered by MySQL: cheap_plan
//
// The side is the one SHOW ROUTER STATUS calls last_answer, the reason is the
// one it counts under reason_<code>, and the instant and the age are its
// last_answer_indexed_through and last_answer_age_seconds, read by the same
// code. The note comes after the statement's own warnings, never instead of
// them, and the warning count says one more. Every other connection gets
// nothing new.

// answerNoteCode is the code the note carries: MySQL has none for it, and
// 1105 (ER_UNKNOWN_ERROR) is what the port's other notes of its own use.
const answerNoteCode = mysql.ER_UNKNOWN_ERROR

// TerminalClient says whether a connection's attributes name the mysql
// command-line client or MySQL Shell: program_name exactly "mysql" or
// "mysqlsh", as both send it. Anything else is not one of them: a name in
// another case, with a space, or of another program of the same family
// (mysqldump, mysqladmin, mysqlslap) does not count, and neither does a
// connection that sent no attributes. A wrong yes would put a warning on an
// application, which #3023 decided against; a wrong no only loses the note.
func TerminalClient(attrs map[string]string) bool {
	switch attrs["program_name"] {
	case "mysql", "mysqlsh":
		return true
	}
	return false
}

// SetAnswerNotes turns the note on for this connection. Call it once, when
// the connection is bound, before it serves a statement.
func (h *Handler) SetAnswerNotes(on bool) {
	h.answerNotes = on
}

// answerAger is the optional half of a FreeSQL that says how old the data of
// the connection's last answer was, when the copy gave it: the instant the
// data had been indexed through and how far behind that was when the
// statement finished. known is false when it cannot be told, or when the copy
// did not give the last answer.
type answerAger interface {
	LastAnswerAge(ctx context.Context) (through time.Time, age time.Duration, known bool)
}

// stmtAnswer is who answered the statement on its way, and why MySQL did:
// set where the port decides (observeRoute on a routed connection, noteAnswer
// where the copy answers alone). Read and written on the connection's own
// goroutine.
type stmtAnswer struct {
	side   RouteSide
	reason RouteReason
}

// recordAnswer keeps the decision for the statement on its way. A later
// decision in the same statement replaces an earlier one: the last word is
// the answer.
func (h *Handler) recordAnswer(side RouteSide, reason RouteReason) {
	h.stmtAnswer = stmtAnswer{side: side, reason: reason}
}

// answerNoteText words the note for an answer: the copy's, with the instant
// its data had been indexed through and its age when known, or MySQL's with
// the reason. "" for anything else (a refusal reaches the client as an error,
// which carries no warning).
func answerNoteText(a stmtAnswer, through time.Time, age time.Duration, known bool) string {
	switch a.side {
	case RouteCopy:
		if !known {
			return "answered by the copy"
		}
		secs := int64(age.Seconds())
		unit := "seconds"
		if secs == 1 {
			unit = "second"
		}
		return fmt.Sprintf("answered by the copy, data indexed through %s (%d %s old)", through.UTC().Format(time.RFC3339), secs, unit)
	case RouteMySQL:
		if a.reason == "" {
			return "answered by MySQL"
		}
		return "answered by MySQL: " + string(a.reason)
	}
	return ""
}

// startAnswerNote forgets the decision of the previous statement, as a new
// one starts.
func (h *Handler) startAnswerNote() {
	h.stmtAnswer = stmtAnswer{}
}

// finishAnswerNote adds the note to the answer of the statement on its way,
// res and err as the port is about to send them: one more warning on its
// count, and the note kept for SHOW WARNINGS. Nothing for a connection
// without the note, for an error, for SHOW WARNINGS itself (MySQL's is
// decided under show_warnings, the port's is not decided), and for a
// statement nobody decided on (the port's own answers: SHOW ROUTER STATUS,
// the client's chatter, time travel).
func (h *Handler) finishAnswerNote(res *mysql.Result, err error) (*mysql.Result, error) {
	a := h.stmtAnswer
	h.stmtAnswer = stmtAnswer{}
	if !h.answerNotes || err != nil || a.reason == RouteReasonShowWarnings {
		return res, err
	}
	var through time.Time
	var age time.Duration
	var known bool
	if a.side == RouteCopy {
		if ager, ok := h.freeSQL.(answerAger); ok {
			// A context of its own: the statement's may be over by now, and
			// the age is read only once the answer is in hand.
			ctx, cancel := h.queryContext()
			through, age, known = ager.LastAnswerAge(ctx)
			cancel()
		}
	}
	note := answerNoteText(a, through, age, known)
	if note == "" {
		return res, err
	}
	if res == nil {
		// The OK go-mysql writes for no result, with the count on it.
		res = &mysql.Result{}
	}
	if res.Resultset == nil {
		// An OK packet carries its own count.
		res.Warnings = addWarning(res.Warnings)
	} else {
		// A resultset's closing EOF reads the connection's count.
		h.putWireWarnings(addWarning(h.wireWarnings))
	}
	h.mu.Lock()
	h.answerNote = note
	h.mu.Unlock()
	return res, nil
}

// addWarning is n plus one, held at the most a count can say.
func addWarning(n uint16) uint16 {
	if n == math.MaxUint16 {
		return n
	}
	return n + 1
}

// putWireWarnings puts n on the connection as the count the next EOF
// carries, and keeps it: the connection does not say what it holds.
func (h *Handler) putWireWarnings(n uint16) {
	h.wireWarnings = n
	if ws, ok := h.conn.(warningsSetter); ok {
		ws.SetWarnings(n)
	}
}

// pendingAnswerNote is the note of the last statement, "" for none.
func (h *Handler) pendingAnswerNote() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.answerNote
}

// clearAnswerDiagnostics, on a connection with the note, makes a statement
// the port answers itself (SHOW ROUTER STATUS, a USE) the last statement for
// SHOW WARNINGS too, as any statement but SHOW WARNINGS is on MySQL: its count
// is zero, and the previous statement's warnings and note are gone. Without
// it, the status would say "1 warning" and SHOW WARNINGS would show who
// answered the statement before it. A connection without the note keeps what
// it did before.
func (h *Handler) clearAnswerDiagnostics() {
	if !h.answerNotes {
		return
	}
	h.setWarnings(nil)
	h.mu.Lock()
	h.routeLastForwarded = false
	h.mu.Unlock()
}

// noteRow is the note as a SHOW WARNINGS row, in the Go type the other rows
// of its result carry (text []byte for MySQL's, Go values for the port's).
func noteRow(note string, asText bool) []any {
	if asText {
		return []any{[]byte("Note"), []byte(fmt.Sprint(answerNoteCode)), []byte(note)}
	}
	return []any{"Note", int64(answerNoteCode), note}
}

// forwardShowWarningsWithNote answers SHOW WARNINGS after a statement MySQL
// answered, on a connection with the note: MySQL's own warnings, as it sends
// them, and the note after them. Gathered whole, not streamed: MySQL keeps
// at most max_error_count of them (1024 by default).
func (h *Handler) forwardShowWarningsWithNote(ctx context.Context, qstr, note string) (*mysql.Result, error) {
	return h.forwardInto(qstr, RouteReasonShowWarnings, "show warnings after a forwarded statement", false, noteRow(note, true),
		func(sink readrouter.RowSink) (*mysql.Result, error) { return h.router.Forward(ctx, qstr, sink) })
}
