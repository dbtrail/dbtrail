package console

import (
	"context"
	"slices"
	"strings"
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
// (metadata.EnsureResolver). A PostgreSQL capture is not restarted: the answer
// says that the list applies when it starts again.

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
	// SchemasCaptureRetrying: it started with the list saved now, stopped on
	// an error, and starts again by itself.
	SchemasCaptureRetrying = "retrying"
	// SchemasCaptureStopped: somebody stopped it while the list changed.
	SchemasCaptureStopped = "stopped"
	// SchemasCaptureNextStart: a PostgreSQL capture, which goes on with the
	// list from before until it is stopped and started.
	SchemasCaptureNextStart = "next_start"
)

// AddedSchemasChecker looks, for databases added to an entry's list, at what
// the restarted capture works with. Optional on a MonitorController, checked
// with a type assertion like ReadableSchemasFinder.
type AddedSchemasChecker interface {
	// SourceSchemas are the names of the databases the source lists for the
	// entry's capture user, as it spells them.
	SourceSchemas(ctx context.Context, e ServerEntry) ([]string, error)
	// SchemasNotInSnapshot are the ones of schemas with tables on the source
	// that the schema snapshot capture runs on does not hold: their changes
	// are skipped.
	SchemasNotInSnapshot(ctx context.Context, e ServerEntry, schemas []string) ([]string, error)
}

// schemasReadableTimeout bounds asking the source which databases the
// capture user reads, and then what its capture works with, after the restart
// and apart from its wait. One such budget for both.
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
	// user holds no privilege on it. Missing: the user reads every database
	// and there is none of that name.
	NotReadable []string `json:"not_readable,omitempty"`
	NotVisible  []string `json:"not_visible,omitempty"`
	Missing     []string `json:"missing,omitempty"`
	// SpelledAs: for a name in NotVisible or Missing, the database of the
	// source that differs from it only in case. Capture compares names byte
	// for byte, so it records nothing of that one either.
	SpelledAs map[string]string `json:"spelled_as,omitempty"`
	// NotInSnapshot: added databases the user can read whose tables the
	// restarted capture does not know: it skips their changes.
	NotInSnapshot []string `json:"not_in_snapshot,omitempty"`
	// CheckError: something above could not be asked.
	CheckError string `json:"check_error,omitempty"`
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
// schemas it records, then names the added ones it does not record. nil when
// the edit did not change the list as capture reads it, or with no control
// plane. base is not cancelled by a client that stops waiting: a restart cut
// halfway would leave the capture on the list from before.
func (s *Server) applySchemasEdit(base context.Context, old, saved ServerEntry) *schemasEdit {
	if s.monitorCtrl == nil || saved.SourceDSN == "" || slices.Equal(schemaSet(old.Schemas), schemaSet(saved.Schemas)) {
		return nil
	}
	out := &schemasEdit{}
	if !mysqlFamily(saved.SourceFlavor()) {
		if saved.MonitorDesired {
			out.Capture = SchemasCaptureNextStart
		}
		return out
	}
	if saved.MonitorDesired {
		ctx, cancel := context.WithTimeout(base, sourceLoginApplyTimeout)
		out.Capture, out.CaptureDetail = s.restartForSchemas(ctx, saved.ID)
		cancel()
	}
	if added := addedSchemas(old.Schemas, saved.Schemas); len(added) > 0 {
		ctx, cancel := context.WithTimeout(base, schemasReadableTimeout)
		defer cancel()
		if err := s.checkAddedSchemas(ctx, saved, added, out); err != nil {
			out.CheckError = err.Error()
		}
	}
	return out
}

// restartForSchemas restarts the capture of id and says how that ended, as
// schemasEdit's Capture and CaptureDetail.
func (s *Server) restartForSchemas(ctx context.Context, id string) (capture, detail string) {
	r := s.restartCapture(ctx, id)
	switch r.code {
	case "":
		if s.monitorCtrl.Status(id).State == "stopped" {
			return SchemasCaptureStopped, ""
		}
		return SchemasCaptureRestarted, ""
	// The texts of these three are a login change's ("with the login saved
	// now", an API path to follow): said here for a list.
	case sourceLoginErrNotReachedYet, sourceLoginErrWaitCut:
		return SchemasCaptureStarting, "it has not reached the source yet"
	case sourceLoginErrStillStopping:
		return SchemasCaptureStarting, "the capture from before is still stopping; it starts with this list by itself once it has"
	case sourceLoginErrLockWaiting:
		return SchemasCaptureLockWaiting,
			"another DBTrail process holds this server's capture and records the list it started with; this one starts with the new list once that one lets go"
	}
	// Every failure the supervisor starts again after ends in "(retrying)".
	if strings.HasSuffix(s.monitorCtrl.Status(id).LastError, " (retrying)") {
		return SchemasCaptureRetrying, strings.TrimSuffix(r.msg, " (retrying)")
	}
	return SchemasCaptureFailed, r.msg
}

// checkAddedSchemas fills in which of the added databases are not recorded,
// and why.
func (s *Server) checkAddedSchemas(ctx context.Context, saved ServerEntry, added []string, out *schemasEdit) error {
	f, ok := s.monitorCtrl.(ReadableSchemasFinder)
	if !ok {
		return nil
	}
	res, err := f.ReadableSchemas(ctx, saved)
	if err != nil {
		return err
	}
	checker, _ := s.monitorCtrl.(AddedSchemasChecker)
	// The databases there are. Unlisted ones cannot be on a list.
	source := slices.Concat(res.Schemas, res.Unreadable)
	if res.All {
		if checker == nil {
			return nil
		}
		if source, err = checker.SourceSchemas(ctx, saved); err != nil {
			return err
		}
	}
	var readable []string
	for _, n := range added {
		switch {
		case slices.Contains(res.Unreadable, n):
			out.NotReadable = append(out.NotReadable, n)
			continue
		case slices.Contains(source, n):
			readable = append(readable, n)
			continue
		case res.All:
			out.Missing = append(out.Missing, n)
		default:
			out.NotVisible = append(out.NotVisible, n)
		}
		if i := slices.IndexFunc(source, func(have string) bool { return strings.EqualFold(have, n) }); i >= 0 {
			if out.SpelledAs == nil {
				out.SpelledAs = map[string]string{}
			}
			out.SpelledAs[n] = source[i]
		}
	}
	// Only a capture that got as far as the source has loaded its snapshot.
	if checker != nil && out.Capture == SchemasCaptureRestarted && len(readable) > 0 {
		if out.NotInSnapshot, err = checker.SchemasNotInSnapshot(ctx, saved, readable); err != nil {
			return err
		}
	}
	return nil
}
