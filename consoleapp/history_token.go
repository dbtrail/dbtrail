package consoleapp

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"slices"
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
// purpose, beside the file BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE names. It is
// the Kubernetes charts' mechanism: their history-check step writes it at pod
// start instead of the token, empty when the Secret has no history-token key
// (the token is off and nothing is logged), or one CODE saying why
// (historyOffReasons). Only a missing token file WITH this file beside it is
// read this way: a typo in a hand-written path still reads as a file that
// cannot be read.
const historyTokenOffSuffix = ".off"

// historyOffKeys are the Secret keys a same-as code may name.
var historyOffKeys = []string{"index-password", "web-password", "port-password", "monitoring-token"}

// historyOffReason turns the code an .off file holds into a sentence. The
// file's bytes are never shown: an operator who turned the token off by
// renaming the token file to .off has the token in it, and the reason
// reaches the log and /api/capabilities. A code this build does not know
// gets a sentence that names the file only.
func historyOffReason(code, offFile string) string {
	switch code {
	case "empty-value":
		return "the key history-token of the Secret is empty"
	case "copy-failed":
		return "the key history-token could not be copied for the web interface"
	}
	if k, ok := strings.CutPrefix(code, "same-as:"); ok && slices.Contains(historyOffKeys, k) {
		return "the key history-token of the Secret is the same as its " + k + ": give history-token a value of its own"
	}
	if k, ok := strings.CutPrefix(code, "misnamed-key:"); ok && historyKeyName(k) {
		return "the Secret has no key history-token but has " + k + ": rename that key to history-token"
	}
	return "turned off by " + offFile
}

// historyKeyName reports whether k reads as a misspelled history-token key
// name: a Kubernetes Secret key (letters, digits, '-', '_', '.') of at most
// 64 bytes with "history" in it.
func historyKeyName(k string) bool {
	if k == "" || len(k) > 64 || !strings.Contains(strings.ToLower(k), "history") {
		return false
	}
	for _, r := range k {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}

// historyTokenOff reports whether the token file is missing and its .off
// file is there, and the reason to show ("" = not configured).
func historyTokenOff(file string) (reason string, off bool) {
	if _, err := os.Stat(file); !errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	data, err := os.ReadFile(file + historyTokenOffSuffix)
	if err != nil {
		return "", false
	}
	code := strings.TrimSpace(string(data))
	if code == "" {
		return "", true
	}
	return historyOffReason(code, file+historyTokenOffSuffix), true
}
