package consoleapp

import (
	"fmt"
	"io"
)

// The web interface's read-only monitoring token (console.Config.
// MonitoringToken): a credential a monitoring program sends as a Bearer to
// read the server list and each server's capture state. Read from the
// environment or a file only, never from a flag, which other users of the
// machine can read in the process list. In Kubernetes the usual shape is a
// Secret mounted as a file, named by the _FILE variable.
const (
	monitoringTokenEnv     = "BINTRAIL_CONSOLE_MONITORING_TOKEN"
	monitoringTokenFileEnv = "BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE"
)

// readMonitoringToken returns the monitoring token, "" when none is set.
//
// A value that cannot be used (an unreadable file, an empty one, two lines,
// both variables set) is warned about on warn and the token stays off: the
// process that reads it may also be the one capturing changes, and capture
// must not stop over a monitoring credential, the same rule the managed MCP
// token and the router's status token follow. A monitoring program then gets
// 401, and this line says why.
//
// A usable value equal to the access token is a different case, and
// console.New refuses to start on it: that value already gets full access.
func readMonitoringToken(warn io.Writer) string {
	tok, err := readStatusToken(monitoringTokenEnv, monitoringTokenFileEnv)
	if err != nil {
		fmt.Fprintf(warn, "WARNING: %v. The web interface starts without a monitoring token, so programs that send one get 401 until this is corrected and DBTrail restarts; everything else starts as usual.\n", err)
		return ""
	}
	return tok
}
