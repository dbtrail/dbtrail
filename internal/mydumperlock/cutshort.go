package mydumperlock

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
)

// ErrCutShort is a dump mydumper left unfinished because a signal told it to
// stop (#3971).
var ErrCutShort = errors.New("mydumper was told to stop by a signal before it had read every row, and the dump it left " +
	"is not complete although mydumper reported success, so the dump was refused. Something outside this read sent the signal " +
	"(SIGTERM): an operator, or whatever supervises the processes of this machine. Run the read again")

// VerboseArgs make mydumper log what it does, which is the only trace a
// SIGTERM leaves (#3971): mydumper stops handing out work, closes its files,
// writes a metadata file like that of a whole dump and exits with 0. At its
// default level it says nothing about it. Every build takes the option.
func VerboseArgs() []string { return []string{"--verbose", "3"} }

// VerboseSection is VerboseArgs for the file given with
// --defaults-extra-file. It is needed besides the option: a "verbose" in
// /etc/mydumper.cnf wins over the command line, and this file wins over that
// one (measured with 1.0.3-1). Only for a build that TakesSessionVariables,
// the builds measured to take such a file.
const VerboseSection = "[mydumper]\nverbose = 3\n"

// What mydumper logs when a signal stops it. The first line is written by
// the thread that received the signal, in every build read, 0.10.1 to
// 1.0.3-1. The others, one per worker that dropped work, since 0.16.3; the
// misspelling is mydumper's, and the right spelling is there for the day it
// is fixed.
var cutShortTexts = [][]byte{
	[]byte("Shutting down gracefully"),
	[]byte("has been cacelled"),
	[]byte("has been cancelled"),
}

// Log reads what mydumper, run with VerboseArgs, writes on its standard
// error. It passes on to w what mydumper would have written at its default
// level, warnings and errors, and keeps the rest back: a line or more per
// piece of a table. It remembers whether the dump was cut short.
//
// Call Err after mydumper has ended and its output was read to the end.
type Log struct {
	w io.Writer

	mu       sync.Mutex
	rest     []byte
	messages bool
	cut      bool
}

// NewLog returns a Log that passes warnings and errors on to w.
func NewLog(w io.Writer) *Log { return &Log{w: w} }

// Write never fails on w's account: an error here would close the pipe
// mydumper writes to, and end the dump.
func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rest = append(l.rest, p...)
	for {
		nl := bytes.IndexByte(l.rest, '\n')
		if nl < 0 {
			return len(p), nil
		}
		l.line(l.rest[:nl+1])
		l.rest = l.rest[nl+1:]
	}
}

func (l *Log) line(b []byte) {
	if !isMessageLine(b) {
		_, _ = l.w.Write(b)
		return
	}
	l.messages = true
	for _, t := range cutShortTexts {
		if bytes.Contains(b, t) {
			l.cut = true
		}
	}
}

// isMessageLine reports whether b is a line of GLib's "message" level, the
// one --verbose 3 adds: "** Message: 18:03:42.678: text", or with the
// program's name and pid first, "** (mydumper:123): Message: text" or
// "(mydumper:123): Message: text". A warning has the same shape with WARNING
// in the place of Message.
func isMessageLine(b []byte) bool {
	s := strings.TrimPrefix(string(b), "** ")
	if strings.HasPrefix(s, "Message: ") {
		return true
	}
	if !strings.HasPrefix(s, "(") {
		return false
	}
	_, after, ok := strings.Cut(s, "): ")
	return ok && strings.HasPrefix(after, "Message: ")
}

// Flush passes on a last line that has no newline.
func (l *Log) Flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.rest) > 0 {
		l.line(l.rest)
		l.rest = nil
	}
}

// Err returns ErrCutShort when mydumper logged that a signal stopped it.
func (l *Log) Err() error {
	l.Flush()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cut {
		return ErrCutShort
	}
	return nil
}

// Silent reports that mydumper logged nothing at the level asked for, so
// whether a signal cut the dump short is not known. A "logfile" in
// /etc/mydumper.cnf does that: everything goes to that file.
func (l *Log) Silent() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.messages
}

// SilentWarning is what to log when Silent is true after a dump.
const SilentWarning = "mydumper logged nothing of what it did, so DBTrail cannot tell whether a signal stopped the read before its end. " +
	"A logfile setting in /etc/mydumper.cnf does this: remove it, and mydumper's log is read again"
