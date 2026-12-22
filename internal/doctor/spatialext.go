package doctor

import "github.com/dbtrail/dbtrail/internal/duckdbext"

// SpatialExtensionCheckName is the line `bintrail doctor` prints about
// DuckDB's spatial extension file on this machine (#3683).
const SpatialExtensionCheckName = "DuckDB spatial extension"

// Every outcome ends by saying what the file is for: the console's SQL page
// and the MCP sql tool load it for a statement that calls one of its ST_ functions
// (#3710), and nothing else does. A file that was looked at is said to have
// been looked at on this machine for this user, which need not be where
// DBTrail runs; "not checked" does not claim a check.
const (
	spatialUse         = "the console's SQL page and the MCP sql tool load it for a statement that calls one of its ST_ functions, on a MySQL or MariaDB server; without it those statements fail and everything else works"
	spatialCheckedNote = ". Checked on this machine for the user running doctor; " + spatialUse
	spatialUnknownNote = ". When it is there, " + spatialUse
)

// CheckSpatialExtension reports what duckdbext.Probe found: PASS when the
// file is there and built for this engine, SKIP for every other outcome. It
// never warns or fails: the extension is optional, only statements that call
// its functions miss it, and a warning would change the count scripts read.
func CheckSpatialExtension(r duckdbext.Result) CheckResult {
	status, note := StatusSkip, spatialCheckedNote
	switch r.State {
	case duckdbext.StateFound:
		status = StatusPass
	case duckdbext.StateUnknown:
		note = spatialUnknownNote
	}
	return CheckResult{Name: SpatialExtensionCheckName, Status: status, Detail: r.Summary() + note}
}
