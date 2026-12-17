package consoleapp

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// The web interface's read-only monitoring token (console.Config.
// MonitoringToken): a credential a monitoring program sends as a Bearer to
// read the server list and each server's capture state. Read from the
// environment or a file only, never from a flag, which other users of the
// machine can read in the process list. In Kubernetes the usual shape is a
// Secret mounted as a file, named by the _FILE variable. dbtrail.cnf sets
// the same two names (console-monitoring-token, console-monitoring-token-file).
const (
	monitoringTokenEnv     = "BINTRAIL_CONSOLE_MONITORING_TOKEN"
	monitoringTokenFileEnv = "BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE"
)

// readMonitoringToken returns the monitoring token, and "" for both when none
// is set.
//
// A value that cannot be used (an unreadable file, an empty one, two lines,
// both names set, or a character that is not printable ASCII: a space inside
// it, a byte-order mark, a control character) comes back as token "" and the
// reason in problem, naming where the value came from. The token is then off.
// It is never a reason to stop: the process that reads it may also be the
// one capturing changes, and capture must not stop over a monitoring
// credential, the rule the managed MCP token and the router's status token
// follow. console.New refuses a value with spaces, so a value that reached
// it with one inside would stop `watch` entirely; this check keeps that from
// happening.
//
// A usable value equal to the access token or the managed MCP token is a
// different case, and console.New refuses to start on it: that value would
// get more than read access.
func readMonitoringToken() (token, problem string) {
	tok, err := readStatusToken(monitoringTokenEnv, monitoringTokenFileEnv)
	if err != nil {
		return "", err.Error()
	}
	if tok == "" {
		return "", ""
	}
	if i := strings.IndexFunc(tok, func(r rune) bool { return r < 0x21 || r > 0x7e }); i >= 0 {
		r := []rune(tok[i:])[0]
		return "", fmt.Sprintf("%s holds a character a token cannot have (%U at byte %d): a token is printable ASCII with no spaces", monitoringTokenSource(), r, i)
	}
	return tok, ""
}

// monitoringTokenSource names where the value was read from, for a warning.
func monitoringTokenSource() string {
	if os.Getenv(monitoringTokenFileEnv) != "" {
		return "the file " + monitoringTokenFileEnv + " names (console-monitoring-token-file in dbtrail.cnf)"
	}
	return monitoringTokenEnv + " (console-monitoring-token in dbtrail.cnf)"
}

// resolveMonitoringToken reads the token and logs why it is off when a value
// was set but cannot be used. The problem is also handed to the web
// interface (console.Config.MonitoringTokenProblem), which reports it to
// full-access sessions in GET /api/capabilities, so the operator can find it
// after the startup log has scrolled away.
func resolveMonitoringToken() (token, problem string) {
	token, problem = readMonitoringToken()
	if problem != "" {
		slog.Warn("console: the monitoring token is set but cannot be used, so it is off: programs that send it get 401 until it is corrected and DBTrail restarts; everything else starts as usual",
			"reason", problem)
	}
	return token, problem
}
