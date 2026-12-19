package consoleapp

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"
)

// The web interface's history token (console.Config.HistoryToken): a
// credential a program sends as a Bearer to read change history and generate
// undo SQL on a fixed list of routes. Read from the environment or a file
// only, never from a flag, like the monitoring token. dbtrail.cnf sets the
// same two names (console-history-token, console-history-token-file).
const (
	historyTokenEnv     = "BINTRAIL_CONSOLE_HISTORY_TOKEN"
	historyTokenFileEnv = "BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE"
)

// readHistoryToken returns the history token and where it was read from, and
// "" for all three when none is set. It follows readMonitoringToken: a value
// that cannot be used comes back as token "" and the reason in problem, and
// the token is off. It is never a reason to stop, since the process that
// reads it may also be the one capturing changes. A usable value equal to the
// access, MCP or local token is refused by console.New, and one equal to the
// monitoring token is turned off there.
func readHistoryToken() (token, source, problem string) {
	source = historyTokenSource()
	if f := os.Getenv(historyTokenFileEnv); f != "" && os.Getenv(historyTokenEnv) == "" {
		if reason, off := historyTokenOff(f); off {
			if reason == "" {
				return "", "", ""
			}
			return "", source, source + ": " + reason
		}
	}
	tok, err := readStatusToken(historyTokenEnv, historyTokenFileEnv)
	if err != nil {
		return "", source, source + ": " + err.Error()
	}
	if tok == "" {
		return "", "", ""
	}
	if i := strings.IndexFunc(tok, func(r rune) bool { return r < 0x21 || r > 0x7e }); i >= 0 {
		r := []rune(tok[i:])[0]
		return "", source, fmt.Sprintf("%s holds a character a token cannot have (%U at byte %d): a token is printable ASCII with no spaces", source, r, i)
	}
	return tok, source, ""
}

// historyTokenSource names where the value is read from: the file the _FILE
// variable names when it is set, else the variable, each with its
// dbtrail.cnf key.
func historyTokenSource() string {
	if os.Getenv(historyTokenFileEnv) != "" {
		return "the file " + historyTokenFileEnv + " names (console-history-token-file in dbtrail.cnf)"
	}
	return historyTokenEnv + " (console-history-token in dbtrail.cnf)"
}

// resolveHistoryToken reads the token and logs why it is off when a value was
// set but cannot be used, at Error like resolveMonitoringToken. The problem
// also reaches GET /api/capabilities (console.Config.HistoryTokenProblem).
func resolveHistoryToken() (token, source, problem string) {
	token, source, problem = readHistoryToken()
	if problem != "" {
		slog.Error("console: the history token is set but cannot be used, so it is off: programs that send it get 401 until it is corrected and DBTrail restarts; everything else starts as usual",
			"reason", problem)
	}
	return token, source, problem
}

// historyTokenOffSuffix names the file that says the history token is off on
// purpose, beside the file BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE names. The
// Kubernetes charts write it at pod start (their history-check step) instead
// of the token: empty when the Secret has no history-token key, so the token
// is off and nothing is logged, or one line saying why it is off. Only a
// missing token file WITH this file beside it is read this way: a typo in a
// hand-written path still reads as a file that cannot be read.
const historyTokenOffSuffix = ".off"

// historyTokenOff reports whether the token file is missing and its .off
// file is there, and the reason that file holds ("" = not configured).
func historyTokenOff(file string) (reason string, off bool) {
	if _, err := os.Stat(file); !errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	data, err := os.ReadFile(file + historyTokenOffSuffix)
	if err != nil {
		return "", false
	}
	// One line of printable text, cut short: it reaches a log line and
	// /api/capabilities.
	reason = strings.Map(func(r rune) rune {
		if r < 0x20 || r > 0x7e {
			return ' '
		}
		return r
	}, strings.TrimSpace(string(data)))
	if len(reason) > 300 {
		reason = reason[:300]
	}
	return reason, true
}
