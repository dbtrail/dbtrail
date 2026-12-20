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

// optionalToken describes a token read the history token's way: from env or
// from the file fileEnv names, with the Kubernetes charts' .off file beside
// it. key is the token's Secret key (history-token), word what a misspelled
// key name has in it (history), offKeys the Secret keys a same-as code may
// name, and name what the log calls it (history token).
type optionalToken struct {
	env, fileEnv, cnfKey string
	key, word, name      string
	offKeys              []string
}

// historyTokenSpec is the history token.
var historyTokenSpec = optionalToken{
	env:     historyTokenEnv,
	fileEnv: historyTokenFileEnv,
	cnfKey:  "console-history-token",
	key:     "history-token",
	word:    "history",
	name:    "history token",
	offKeys: historyOffKeys,
}

// readHistoryToken returns the history token and where it was read from, and
// "" for all three when none is set. It follows readMonitoringToken: a value
// that cannot be used comes back as token "" and the reason in problem, and
// the token is off. It is never a reason to stop, since the process that
// reads it may also be the one capturing changes. A usable value equal to the
// access, MCP or local token is refused by console.New, and one equal to the
// monitoring token is turned off there.
func readHistoryToken() (token, source, problem string) {
	return historyTokenSpec.read()
}

// read is readHistoryToken for any optionalToken.
func (t optionalToken) read() (token, source, problem string) {
	source = t.source()
	if f := os.Getenv(t.fileEnv); f != "" && os.Getenv(t.env) == "" {
		if reason, off := t.off(f); off {
			if reason == "" {
				return "", "", ""
			}
			return "", source, source + ": " + reason
		}
	}
	tok, err := readStatusToken(t.env, t.fileEnv)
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

// source names where the value is read from: the file the _FILE
// variable names when it is set, else the variable, each with its
// dbtrail.cnf key.
func (t optionalToken) source() string {
	if os.Getenv(t.fileEnv) != "" {
		return "the file " + t.fileEnv + " names (" + t.cnfKey + "-file in dbtrail.cnf)"
	}
	return t.env + " (" + t.cnfKey + " in dbtrail.cnf)"
}

// resolveHistoryToken reads the token and logs why it is off when a value was
// set but cannot be used, at Error like resolveMonitoringToken. The problem
// also reaches GET /api/capabilities (console.Config.HistoryTokenProblem).
func resolveHistoryToken() (token, source, problem string) {
	return historyTokenSpec.resolve()
}

func (t optionalToken) resolve() (token, source, problem string) {
	token, source, problem = t.read()
	if problem != "" {
		slog.Error("console: the "+t.name+" is set but cannot be used, so it is off: programs that send it get 401 until it is corrected and DBTrail restarts; everything else starts as usual",
			"reason", problem)
	}
	return token, source, problem
}

// historyTokenOffSuffix names the file that says the history token is off on
// purpose, beside the file BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE names. It is
// the Kubernetes charts' mechanism: their history-check step writes it at pod
// start instead of the token, empty when the Secret has no history-token key
// (the token is off and nothing is logged), or one CODE saying why
// (offReason). Only a missing token file WITH this file beside it is
// read this way: a typo in a hand-written path still reads as a file that
// cannot be read. The registration token's registration-check step does the
// same.
const historyTokenOffSuffix = ".off"

// historyOffKeys are the Secret keys a same-as code may name.
var historyOffKeys = []string{"index-password", "web-password", "port-password", "monitoring-token"}

// offReason turns the code an .off file holds into a sentence. The
// file's bytes are never shown: an operator who turned the token off by
// renaming the token file to .off has the token in it, and the reason
// reaches the log and /api/capabilities. A code this build does not know
// gets a sentence that names the file only.
func (t optionalToken) offReason(code, offFile string) string {
	switch code {
	case "empty-value":
		return "the key " + t.key + " of the Secret is empty"
	case "copy-failed":
		return "the key " + t.key + " could not be copied for the web interface"
	}
	if k, ok := strings.CutPrefix(code, "same-as:"); ok && slices.Contains(t.offKeys, k) {
		return "the key " + t.key + " of the Secret is the same as its " + k + ": give " + t.key + " a value of its own"
	}
	if k, ok := strings.CutPrefix(code, "misnamed-key:"); ok && t.keyName(k) {
		return "the Secret has no key " + t.key + " but has " + k + ": rename that key to " + t.key
	}
	return "turned off by " + offFile
}

// keyName reports whether k reads as a misspelled token key
// name: a Kubernetes Secret key (letters, digits, '-', '_', '.') of at most
// 64 bytes with t.word ("history") in it.
func (t optionalToken) keyName(k string) bool {
	if k == "" || len(k) > 64 || !strings.Contains(strings.ToLower(k), t.word) {
		return false
	}
	for _, r := range k {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}

// off reports whether the token file is missing and its .off
// file is there, and the reason to show ("" = not configured).
func (t optionalToken) off(file string) (reason string, off bool) {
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
	return t.offReason(code, file+historyTokenOffSuffix), true
}
