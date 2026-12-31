package console

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
)

// Erasing for good rows deleted at the source that DBTrail kept (#3935):
// POST /api/servers/{id}/deleted-rows/erase. The terminal's `snapshot
// erase-deleted-rows` asks for it.

// DeletedRowsEraser takes rows out of a server's kept rows, on this machine
// and in its bucket. Only the process that keeps them has one (`watch`).
type DeletedRowsEraser interface {
	// EraseDeletedRows returns how many rows match req, and erases them
	// unless req.DryRun. An error that is an *EraseRefusal is the
	// request's.
	EraseDeletedRows(ctx context.Context, req EraseDeletedRowsRequest) (int64, error)
}

// EraseDeletedRowsRequest names the rows: by primary key, or by the value of
// their columns.
type EraseDeletedRowsRequest struct {
	ServerID, ServerName    string
	BaselineDir, BaselineS3 string
	Schema, Table           string
	Keys                    []string
	Match                   map[string]string
	DryRun                  bool
}

// EraseRefusal is why a request cannot be done as asked.
type EraseRefusal struct{ Reason string }

func (e *EraseRefusal) Error() string { return e.Reason }

func (s *Server) handleEraseDeletedRows(w http.ResponseWriter, r *http.Request) {
	if s.deletedRowsEraser == nil {
		writeJSONError(w, http.StatusForbidden,
			"erasing kept rows needs the process that keeps them; it is available from the `bintrail-console watch` process")
		return
	}
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	var body struct {
		Table  string            `json:"table"`
		Keys   []string          `json:"keys"`
		Match  map[string]string `json:"match"`
		DryRun *bool             `json:"dry_run"`
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	schema, table, named := strings.Cut(body.Table, ".")
	if !named || !plainPathPart(schema) || !plainPathPart(table) {
		writeJSONError(w, http.StatusBadRequest, `name the table with its schema: "table": "shop.orders"`)
		return
	}
	if body.DryRun == nil {
		writeJSONError(w, http.StatusBadRequest, `say "dry_run": true to count the rows, or "dry_run": false to erase them`)
		return
	}
	// The files under the folder and the bucket belong to this server alone.
	if err := s.cm.reg.WriteRefusal(e); err != nil {
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}
	rows, err := s.deletedRowsEraser.EraseDeletedRows(r.Context(), EraseDeletedRowsRequest{
		ServerID: e.ID, ServerName: e.Name, BaselineDir: e.BaselineDir, BaselineS3: e.BaselineS3,
		Schema: schema, Table: table, Keys: body.Keys, Match: body.Match, DryRun: *body.DryRun,
	})
	var refused *EraseRefusal
	switch {
	case errors.As(err, &refused):
		writeJSONError(w, http.StatusUnprocessableEntity, refused.Reason)
		return
	case err != nil:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !*body.DryRun {
		recordConsoleAccess(r, "deleted_rows.erase", schema, table, map[string]string{
			"server": e.ID, "rows": strconv.FormatInt(rows, 10), "keys_named": strconv.Itoa(len(body.Keys))})
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": rows, "erased": !*body.DryRun})
}

// plainPathPart reports whether a schema or table name can be a folder's
// name as it is.
func plainPathPart(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}
