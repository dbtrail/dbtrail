package console

import (
	"context"
	"slices"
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

// schemasEdit is what an edit of the schemas did to the capture.
type schemasEdit struct {
	// CaptureRestarted: the capture was restarted with the list saved now
	// and reached the source. False with CaptureRestartError empty: the
	// server is not being recorded, and the list applies when it starts.
	CaptureRestarted    bool   `json:"capture_restarted"`
	CaptureRestartError string `json:"capture_restart_error,omitempty"`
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
// schemas it records, and names the added ones its user cannot record. nil
// when the edit did not change the list as capture reads it, for a
// PostgreSQL server, or with no control plane.
func (s *Server) applySchemasEdit(ctx context.Context, old, saved ServerEntry) *schemasEdit {
	if s.monitorCtrl == nil || saved.SourceDSN == "" || !mysqlFamily(saved.SourceFlavor()) ||
		slices.Equal(schemaSet(old.Schemas), schemaSet(saved.Schemas)) {
		return nil
	}
	out := &schemasEdit{}
	if added := addedSchemas(old.Schemas, saved.Schemas); len(added) > 0 {
		if f, ok := s.monitorCtrl.(ReadableSchemasFinder); ok {
			res, err := f.ReadableSchemas(ctx, saved)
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
	if saved.MonitorDesired {
		r := s.restartCapture(ctx, saved.ID)
		switch {
		case r.code != "":
			out.CaptureRestartError = r.msg
		case s.monitorCtrl.Status(saved.ID).State != "stopped":
			out.CaptureRestarted = true
		}
	}
	return out
}
