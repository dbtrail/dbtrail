package streamrun

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// #3549: a stream cut off from its source must not report a re-saved
// position as progress, and must say since when and why.

func linkWaiting(since time.Time, errs *syncerErrors) *sourceLink {
	return &sourceLink{waiting: func() time.Time { return since }, errs: errs}
}

// hookRecorder counts what reportCheckpoint told the hooks.
type hookRecorder struct {
	checkpoints int
	lostSince   []time.Time
	lostReason  []string
}

func (r *hookRecorder) hooks() *Hooks {
	return &Hooks{
		OnCheckpoint: func() { r.checkpoints++ },
		OnSourceLost: func(since time.Time, reason string) {
			r.lostSince = append(r.lostSince, since)
			r.lostReason = append(r.lostReason, reason)
		},
	}
}

func TestReportCheckpoint_3549(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 5, 0, 0, time.UTC)
	cases := []struct {
		name     string
		link     *sourceLink
		wantLost bool
	}{
		{"no link: every save is progress", nil, false},
		{"not waiting: handling events", linkWaiting(time.Time{}, nil), false},
		{"a quiet source waits up to one heartbeat", linkWaiting(now.Add(-SourceHeartbeatPeriod), nil), false},
		{"a reconnect of a few seconds", linkWaiting(now.Add(-3*time.Second), nil), false},
		{"just under two heartbeats", linkWaiting(now.Add(-sourceSilentAfter+time.Second), nil), false},
		{"two heartbeats with nothing", linkWaiting(now.Add(-sourceSilentAfter), nil), true},
		{"minutes with nothing", linkWaiting(now.Add(-7*time.Minute), nil), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var r hookRecorder
			reportCheckpoint(r.hooks(), tc.link, now)
			if tc.wantLost {
				if r.checkpoints != 0 || len(r.lostSince) != 1 {
					t.Fatalf("checkpoints=%d lost=%d, want the save reported as a lost source, not as progress", r.checkpoints, len(r.lostSince))
				}
				if want := tc.link.waiting(); !r.lostSince[0].Equal(want) {
					t.Errorf("since = %v, want when the wait started (%v)", r.lostSince[0], want)
				}
				return
			}
			if r.checkpoints != 1 || len(r.lostSince) != 0 {
				t.Fatalf("checkpoints=%d lost=%d, want one checkpoint and no lost source", r.checkpoints, len(r.lostSince))
			}
		})
	}

	t.Run("nil hooks and nil callbacks do not panic", func(t *testing.T) {
		lost := linkWaiting(now.Add(-time.Hour), nil)
		reportCheckpoint(nil, lost, now)
		reportCheckpoint(&Hooks{}, lost, now)
		reportCheckpoint(&Hooks{}, nil, now)
	})
}

func TestSourceLinkReason_3549(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 5, 0, 0, time.UTC)
	since := now.Add(-3 * time.Minute)
	at := func(ts time.Time, text string) *syncerErrors {
		e := &syncerErrors{now: func() time.Time { return ts }}
		e.record(text)
		return e
	}
	cases := []struct {
		name string
		errs *syncerErrors
		dsn  string
		want string
	}{
		{"no error kept: the host stopped answering", nil, "",
			"nothing has arrived from the source, not even the heartbeat it sends every 30s"},
		{"no error logged yet", newSyncerErrors(), "",
			"nothing has arrived from the source, not even the heartbeat it sends every 30s"},
		{"source down: connection refused", at(now.Add(-time.Second), "dial tcp 10.0.0.9:3306: connect: connection refused"), "",
			"the connection to the source is lost and reconnecting fails: dial tcp 10.0.0.9:3306: connect: connection refused"},
		{"credentials changed while capture ran", at(now.Add(-time.Second), "ERROR 1045 (28000): Access denied for user 'repl'@'10.0.0.5' (using password: YES)"), "",
			"the connection to the source is lost and reconnecting fails: ERROR 1045 (28000): Access denied for user 'repl'@'10.0.0.5' (using password: YES)"},
		{"an error from an earlier outage says nothing of this one", at(since.Add(-time.Minute), "connection reset by peer"), "",
			"nothing has arrived from the source, not even the heartbeat it sends every 30s"},
		{"an error at the very start of the wait counts", at(since, "EOF"), "",
			"the connection to the source is lost and reconnecting fails: EOF"},
		{"a DSN in the text is scrubbed", at(now, "dial repl:s3cret@tcp(db:3306)/ failed"), "repl:s3cret@tcp(db:3306)/", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := &sourceLink{waiting: func() time.Time { return since }, errs: tc.errs, dsn: tc.dsn}
			_, got, ok := l.lost(now)
			if !ok {
				t.Fatal("not lost after three minutes of waiting")
			}
			if tc.dsn != "" {
				if strings.Contains(got, "s3cret") {
					t.Fatalf("reason leaks the password: %q", got)
				}
				return
			}
			if got != tc.want {
				t.Fatalf("reason =\n  %q\nwant\n  %q", got, tc.want)
			}
		})
	}
}

// tracedErr prints like a pingcap/errors trace: its message with Error, and a
// stack after it with %+v.
type tracedErr struct{}

func (tracedErr) Error() string { return "dial tcp 127.0.0.1:3306: connect: connection refused" }

func (e tracedErr) Format(f fmt.State, verb rune) {
	io.WriteString(f, e.Error())
	if f.Flag('+') {
		io.WriteString(f, "\ngithub.com/pingcap/errors.Trace\n\t/go/pkg/mod/juju_adaptor.go:15")
	}
}

func TestSyncerErrorLogger_3549(t *testing.T) {
	var buf bytes.Buffer
	next := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})
	errs := newSyncerErrors()
	log := errs.logger(next)

	// The two shapes go-mysql v1.16 uses in its reconnect loop.
	log.Error("read tcp 127.0.0.1:50000->127.0.0.1:3306: read: connection reset by peer")
	if text, _ := errs.last(); text != "read tcp 127.0.0.1:50000->127.0.0.1:3306: read: connection reset by peer" {
		t.Fatalf("kept %q from an error logged as the message", text)
	}
	log.Error("retry sync err, wait 1s and retry again",
		slog.Any("error", errors.New("dial tcp 127.0.0.1:3306: connect: connection refused")), slog.Int("retryCount", 3))
	if text, _ := errs.last(); text != "dial tcp 127.0.0.1:3306: connect: connection refused" {
		t.Fatalf("kept %q from an error logged in the error attribute", text)
	}
	// The client's errors are traced (pingcap/errors): the reason keeps the
	// message, never a stack.
	log.Error("retry sync err, wait 1s and retry again", slog.Any("error", tracedErr{}))
	if text, _ := errs.last(); text != "dial tcp 127.0.0.1:3306: connect: connection refused" {
		t.Fatalf("kept %q from a traced error", text)
	}
	log.Error("first line\ngithub.com/x.F\n\t/src/f.go:1")
	if text, _ := errs.last(); text != "first line" {
		t.Fatalf("kept %q from a message with a stack", text)
	}
	// Below ERROR is not a failure.
	log.Info("begin to re-sync", slog.String("file", "binlog.000002"))
	log.Warn("could not set read deadline", slog.Any("error", errors.New("ignored")))
	if text, _ := errs.last(); text != "dial tcp 127.0.0.1:3306: connect: connection refused" {
		t.Fatalf("an INFO or WARN record replaced the error: %q", text)
	}
	// Loggers derived with With keep feeding the same store.
	log.With("component", "syncer").Error("EOF")
	if text, _ := errs.last(); text != "EOF" {
		t.Fatalf("a With logger did not record: %q", text)
	}

	// Every record still reaches the log as before.
	out := buf.String()
	for _, want := range []string{"connection reset by peer", "retry sync err", "begin to re-sync", "could not set read deadline", "component=syncer"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log lost a record: %q not in\n%s", want, out)
		}
	}
}

func TestSyncerErrorLogger_keepsErrorsTheLogHides_3549(t *testing.T) {
	var buf bytes.Buffer
	errs := newSyncerErrors()
	log := errs.logger(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.Level(100)}))
	log.Error("dial tcp: connection refused")
	if text, _ := errs.last(); text != "dial tcp: connection refused" {
		t.Fatalf("an error the log does not show was not kept: %q", text)
	}
	if buf.Len() != 0 {
		t.Fatalf("a record the log filters out was written: %q", buf.String())
	}
}
