package doctor

import "github.com/dbtrail/dbtrail/internal/duckdbext"

// SpatialExtensionCheckName is the line `bintrail doctor` prints about
// DuckDB's spatial extension file on this machine (#3683).
const SpatialExtensionCheckName = "DuckDB spatial extension"

// Every outcome ends by saying the line changes nothing: no feature in this
// version loads the extension. A file that was looked at is said to have been
// looked at on this machine for this user, which need not be where DBTrail
// runs; "not checked" does not claim a check.
const (
	spatialCheckedNote = ". Checked on this machine for the user running doctor; nothing in this version loads it, so this line is for information only"
	spatialUnknownNote = ". Nothing in this version loads it, so this line is for information only"
)

// CheckSpatialExtension reports what duckdbext.Probe found: PASS when the
// file is there and built for this engine, SKIP for every other outcome. It
// never warns or fails, because no feature uses the extension yet, and a
// warning would change the count scripts read.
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
