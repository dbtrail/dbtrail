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

// readMonitoringToken returns the monitoring token and where it was read
// from, and "" for all three when none is set.
//
// A value that cannot be used (an unreadable file, an empty one, two lines,
// both names set, or a character that is not printable ASCII: a space inside
// it, a byte-order mark, a control character) comes back as token "" and the
// reason in problem, which starts with where the value came from. The token
// is then off. It is never a reason to stop: the process that reads it may
// also be the one capturing changes, and capture must not stop over a
// monitoring credential, the rule the managed MCP token and the router's
// status token follow. console.New refuses a value with spaces, so a value
// that reached it with one inside would stop `watch` entirely; this check
// keeps that from happening.
//
// A usable value equal to the access token or the managed MCP token is a
// different case, and console.New refuses to start on it, naming source:
// that value would get more than read access.
func readMonitoringToken() (token, source, problem string) {
	source = monitoringTokenSource()
	tok, err := readStatusToken(monitoringTokenEnv, monitoringTokenFileEnv)
	if err != nil {
		// readStatusToken is shared with the router status tokens and its
		// messages stay as they are; the source is said in front of them.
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

// monitoringTokenSource names where the value is read from: the file the
// _FILE variable names when it is set (it is read first), else the variable.
// Each comes with its dbtrail.cnf key, the other place the same name is set.
func monitoringTokenSource() string {
	if os.Getenv(monitoringTokenFileEnv) != "" {
		return "the file " + monitoringTokenFileEnv + " names (console-monitoring-token-file in dbtrail.cnf)"
	}
	return monitoringTokenEnv + " (console-monitoring-token in dbtrail.cnf)"
}

// resolveMonitoringToken reads the token and logs why it is off when a value
// was set but cannot be used. Error, not Warn: the operator set a credential
// and DBTrail turned it off, the same level the console gives a managed MCP
// token file it cannot read, so --log-level error still shows it. The
// problem is also handed to the web interface (console.Config.
// MonitoringTokenProblem), which reports it to full-access sessions in GET
// /api/capabilities after the startup log has scrolled away.
func resolveMonitoringToken() (token, source, problem string) {
	token, source, problem = readMonitoringToken()
	if problem != "" {
		slog.Error("console: the monitoring token is set but cannot be used, so it is off: programs that send it get 401 until it is corrected and DBTrail restarts; everything else starts as usual",
			"reason", problem)
	}
	return token, source, problem
}
