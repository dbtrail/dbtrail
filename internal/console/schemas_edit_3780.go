package console

import (
	"context"
	"slices"
	"time"
)

// An edit of the schemas a MySQL or MariaDB server records (#3780).
//
// The list reaches capture only when its stream starts: the stream's filter
// and the scope of the schema snapshots its DDL hook takes are both read from
// the entry then. An edit that saved the list and left the stream running
// answered "Changed" while nothing of a database it added was recorded, and
// every surface reading the saved list said it was. So an edit that changes
// the list restarts the capture through RestartCapture, the path a change of
// login takes: from its saved position, with no recorded capture loss
// acknowledged, and the start takes the schema snapshot the wider list needs
// (metadata.EnsureResolver). PostgreSQL is left as it was.

// What became of the capture after an edit of its schemas (schemasEdit.Capture).
const (
	// SchemasCaptureRestarted: it runs with the list saved now and reached
	// the source.
	SchemasCaptureRestarted = "restarted"
	// SchemasCaptureStarting: it starts with the list saved now and has not
	// reached the source yet, or is still stopping and then starts with it
	// by itself.
	SchemasCaptureStarting = "starting"
	// SchemasCaptureFailed: it started with the list saved now and stopped
	// on an error (a login refused, say): nothing is recorded.
	SchemasCaptureFailed = "failed"
	// SchemasCaptureLockWaiting: another run holds this server's capture
	// lock, and it records the list it started with.
	SchemasCaptureLockWaiting = "lock_waiting"
)

// schemasReadableTimeout bounds asking the source which databases the
// capture user reads, after the restart and apart from its wait.
var schemasReadableTimeout = 35 * time.Second

// schemasEdit is what an edit of the schemas did to the capture.
type schemasEdit struct {
	// Capture is one of the SchemasCapture* words; "" when the server is
	// not being recorded: the list applies when it starts.
	Capture       string `json:"capture,omitempty"`
	CaptureDetail string `json:"capture_detail,omitempty"`
	// NotReadable: added databases the source lists for DBTrail's user that
	// the user cannot read. NotVisible: added databases the source shows no
	// database of that name for to that user: it does not exist yet, or the
	// user holds no privilege on it. Neither is asked of a user that reads
	// every database. CheckError: the source could not be asked.
	NotReadable []string `json:"not_readable,omitempty"`
	NotVisible  []string `json:"not_visible,omitempty"`
	CheckError  string   `json:"check_error,omitempty"`
}

// serverEditResponse is the answer of PUT and PATCH /api/servers/{id}: the
// server as saved, and what a change of its schemas did.
type serverEditResponse struct {
	serverDTO
	SchemasEdit *schemasEdit `json:"schemas_edit,omitempty"`
}

// schemaSet is a list as capture reads it: trimmed, without empty names or
// repeats, in no order (the filter is a set).
func schemaSet(list string) []string {
	names := splitSchemas(list)
	slices.Sort(names)
	return slices.Compact(names)
}

// addedSchemas are the names of now that before does not hold.
func addedSchemas(before, now string) []string {
	had := schemaSet(before)
	var out []string
	for _, n := range schemaSet(now) {
		if !slices.Contains(had, n) {
			out = append(out, n)
		}
	}
	return out
}

// applySchemasEdit restarts the capture of saved when the edit changed the
// schemas it records, then names the added ones its user cannot record. nil
// when the edit did not change the list as capture reads it, for a
// PostgreSQL server, or with no control plane. base is not cancelled by a
// client that stops waiting: a restart cut halfway would leave the capture
// on the list from before.
func (s *Server) applySchemasEdit(base context.Context, old, saved ServerEntry) *schemasEdit {
	if s.monitorCtrl == nil || saved.SourceDSN == "" || !mysqlFamily(saved.SourceFlavor()) ||
		slices.Equal(schemaSet(old.Schemas), schemaSet(saved.Schemas)) {
		return nil
	}
	out := &schemasEdit{}
	if saved.MonitorDesired {
		ctx, cancel := context.WithTimeout(base, sourceLoginApplyTimeout)
		r := s.restartCapture(ctx, saved.ID)
		cancel()
		switch r.code {
		case "":
			if s.monitorCtrl.Status(saved.ID).State != "stopped" {
				out.Capture = SchemasCaptureRestarted
			}
		// The texts of these three are a login change's ("with the login
		// saved now", an API path to follow): said here for a list.
		case sourceLoginErrNotReachedYet, sourceLoginErrWaitCut:
			out.Capture, out.CaptureDetail = SchemasCaptureStarting, "it has not reached the source yet"
		case sourceLoginErrStillStopping:
			out.Capture, out.CaptureDetail = SchemasCaptureStarting, "the capture from before is still stopping; it starts with this list by itself once it has"
		case sourceLoginErrLockWaiting:
			out.Capture, out.CaptureDetail = SchemasCaptureLockWaiting,
				"another DBTrail process holds this server's capture and records the list it started with; this one starts with the new list once that one lets go"
		default:
			out.Capture, out.CaptureDetail = SchemasCaptureFailed, r.msg
		}
	}
	if added := addedSchemas(old.Schemas, saved.Schemas); len(added) > 0 {
		if f, ok := s.monitorCtrl.(ReadableSchemasFinder); ok {
			ctx, cancel := context.WithTimeout(base, schemasReadableTimeout)
			res, err := f.ReadableSchemas(ctx, saved)
			cancel()
			switch {
			case err != nil:
				out.CheckError = err.Error()
			case !res.All:
				for _, n := range added {
					switch {
					case slices.Contains(res.Schemas, n), slices.Contains(res.Unlisted, n):
					case slices.Contains(res.Unreadable, n):
						out.NotReadable = append(out.NotReadable, n)
					default:
						out.NotVisible = append(out.NotVisible, n)
					}
				}
			}
		}
	}
	return out
}
