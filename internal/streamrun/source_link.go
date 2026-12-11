package streamrun

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/config"
)

// Whether the stream still receives from its source (#3549).
//
// The replication client reconnects by itself, without limit
// (MaxReconnectAttempts 0), and tells no one: One keeps running, and the
// checkpoint ticker keeps saving the same position, which a supervisor took
// as progress. So a source that was down read like a quiet one.
//
// The verdict comes from one fact: how long the parser has been waiting for
// the next packet (parser.StreamParser.WaitingSince). A connected source
// sends a heartbeat every SourceHeartbeatPeriod when it has nothing else, so
// a longer wait means nothing arrives: the client is reconnecting, or the
// connection hangs on a host that stopped answering (no error at all then).
// The client's own error, when it logged one, is only the words that say why.

// sourceSilentAfter is how long the parser may wait for a packet before the
// stream counts as cut off from its source: two heartbeat periods, so a
// quiet source never reaches it, and a reconnect of a few seconds (a source
// restart) never shows. A variable so a test can shorten it.
var sourceSilentAfter = 2 * SourceHeartbeatPeriod

// sourceLink answers, at a checkpoint, whether the stream is cut off from its
// source. nil answers "connected": a stream loop run without a parser (tests,
// callers of streamLoop) has nothing to say.
type sourceLink struct {
	// waiting is the parser's WaitingSince.
	waiting func() time.Time
	// errs is what the replication client last logged as an error.
	errs *syncerErrors
	// dsn is scrubbed out of an error's text.
	dsn string
}

// lost reports whether, at now, the stream has waited longer than
// sourceSilentAfter for the source, since when, and why in words.
func (l *sourceLink) lost(now time.Time) (since time.Time, reason string, ok bool) {
	if l == nil || l.waiting == nil {
		return time.Time{}, "", false
	}
	since = l.waiting()
	if since.IsZero() || now.Sub(since) < sourceSilentAfter {
		return time.Time{}, "", false
	}
	return since, l.reason(since), true
}

// reason is the client's last error when it logged one during this wait;
// an older one belongs to an outage that ended and says nothing of this one.
func (l *sourceLink) reason(since time.Time) string {
	beat := fmt.Sprintf("nothing has arrived from the source, not even the heartbeat it sends every %s", SourceHeartbeatPeriod)
	if l.errs == nil {
		return beat
	}
	text, at := l.errs.last()
	if text == "" || at.Before(since) {
		return beat
	}
	if l.dsn != "" {
		text = config.ScrubDSNText(text, l.dsn)
	}
	return "the connection to the source is lost and reconnecting fails: " + text
}

// reportCheckpoint is what a saved checkpoint tells the hooks. A save while
// the stream is cut off from its source writes the position it already had:
// that is not progress, so OnCheckpoint does not fire and OnSourceLost does.
func reportCheckpoint(hooks *Hooks, link *sourceLink, now time.Time) {
	if hooks == nil {
		return
	}
	if since, reason, lost := link.lost(now); lost {
		if hooks.OnSourceLost != nil {
			hooks.OnSourceLost(since, reason)
		}
		return
	}
	if hooks.OnCheckpoint != nil {
		hooks.OnCheckpoint()
	}
}

// syncerErrors keeps the last error the replication client logged. The client
// writes it on its own goroutine; a checkpoint reads it on the stream loop's.
// mu guards text and at, and is never held while calling anything else.
type syncerErrors struct {
	mu   sync.Mutex
	text string
	at   time.Time
	now  func() time.Time
}

func newSyncerErrors() *syncerErrors { return &syncerErrors{now: time.Now} }

func (e *syncerErrors) last() (string, time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.text, e.at
}

func (e *syncerErrors) record(text string) {
	e.mu.Lock()
	e.text, e.at = text, e.now()
	e.mu.Unlock()
}

// logger is the replication client's logger: every record goes on to next
// unchanged, and an ERROR record is also kept. The client logs a dropped
// connection with the error as the message, and each failed reconnect with
// the error in an "error" attribute.
func (e *syncerErrors) logger(next slog.Handler) *slog.Logger {
	return slog.New(&syncerErrorHandler{next: next, errs: e})
}

type syncerErrorHandler struct {
	next slog.Handler
	errs *syncerErrors
}

func (h *syncerErrorHandler) Enabled(ctx context.Context, level slog.Level) bool {
	// An error is kept even when the log does not show errors.
	return level >= slog.LevelError || h.next.Enabled(ctx, level)
}

func (h *syncerErrorHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		text := r.Message
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "error" {
				if err, ok := a.Value.Any().(error); ok {
					text = err.Error()
				} else {
					text = a.Value.String()
				}
				return false
			}
			return true
		})
		// The client's errors are traced: printed with %+v they carry a
		// stack. The reason is a line of the status log, not a trace.
		text, _, _ = strings.Cut(text, "\n")
		h.errs.record(text)
	}
	if !h.next.Enabled(ctx, r.Level) {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h *syncerErrorHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &syncerErrorHandler{next: h.next.WithAttrs(attrs), errs: h.errs}
}

func (h *syncerErrorHandler) WithGroup(name string) slog.Handler {
	return &syncerErrorHandler{next: h.next.WithGroup(name), errs: h.errs}
}
