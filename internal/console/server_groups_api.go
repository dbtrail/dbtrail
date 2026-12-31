package console

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The routes of server groups (#3929):
//
//	GET    /api/server-groups             the groups, each with its members
//	PUT    /api/server-groups/{name}      make a group or replace its members
//	DELETE /api/server-groups/{name}      forget a group (its servers stay)
//	POST   /api/server-groups/{name}/sql  one statement over the group

// serverGroupDTO is a group as the routes show it.
type serverGroupDTO struct {
	Name    string                 `json:"name"`
	Members []serverGroupMemberDTO `json:"members"`
}

type serverGroupMemberDTO struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func (s *Server) serverGroupDTO(g ServerGroup) serverGroupDTO {
	out := serverGroupDTO{Name: g.Name, Members: make([]serverGroupMemberDTO, 0, len(g.Members))}
	for _, id := range g.Members {
		m := serverGroupMemberDTO{ID: id, Name: id}
		if e, ok := s.cm.reg.Get(id); ok && e.Name != "" {
			m.Name = e.Name
		}
		out.Members = append(out.Members, m)
	}
	return out
}

func (s *Server) handleServerGroupsList(w http.ResponseWriter, r *http.Request) {
	groups := s.cm.reg.Groups()
	out := make([]serverGroupDTO, 0, len(groups))
	for _, g := range groups {
		out = append(out, s.serverGroupDTO(g))
	}
	writeJSON(w, http.StatusOK, map[string]any{"groups": out, "max_members": sqlMaxGroupMembers})
}

func serverGroupErrStatus(err error) int {
	switch {
	case errors.Is(err, ErrUnknownGroup):
		return http.StatusNotFound
	case errors.Is(err, ErrGroupInvalid), errors.Is(err, ErrUnknownServer):
		return http.StatusUnprocessableEntity
	}
	return registryErrStatus(err)
}

func (s *Server) handleServerGroupPut(w http.ResponseWriter, r *http.Request) {
	var req struct {
		// Members are servers by id or by name, two or more.
		Members []string `json:"members"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "the request body must be JSON with a \"members\" list: "+err.Error())
		return
	}
	g, err := s.cm.reg.SetGroup(r.PathValue("name"), req.Members)
	if err != nil {
		writeJSONError(w, serverGroupErrStatus(err), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.serverGroupDTO(g))
}

func (s *Server) handleServerGroupDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.cm.reg.DeleteGroup(r.PathValue("name")); err != nil {
		writeJSONError(w, serverGroupErrStatus(err), err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// sqlGroupResponse is the JSON answer of a statement over a group.
type sqlGroupResponse struct {
	Columns        []sqlsandbox.Column `json:"columns"`
	Rows           [][]any             `json:"rows"`
	Truncated      bool                `json:"truncated"`
	TruncatedCells int                 `json:"truncated_cells"`
	ElapsedMS      int64               `json:"elapsed_ms"`
	Group          string              `json:"group"`
	// Servers are the members the statement read, each with the snapshot it
	// was read from. The servers are copied separately, so the answer is
	// not one instant: CopyOldestAt and CopyNewestAt are its two ends.
	Servers      []sqlGuestRead `json:"servers"`
	CopyOldestAt *time.Time     `json:"copy_oldest_at"`
	CopyNewestAt *time.Time     `json:"copy_newest_at"`
}

func (s *Server) handleServerGroupSQL(w http.ResponseWriter, r *http.Request) {
	g, ok := s.cm.reg.Group(r.PathValue("name"))
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("%v: %q", ErrUnknownGroup, r.PathValue("name")))
		return
	}
	if s.profileActiveFor(r) {
		recordProfileGateDeny(r, "sql")
		writeJSONError(w, http.StatusForbidden,
			"SQL on the copy is unavailable while a data profile is active: the profile withholds "+
				"tables and redacts columns on the console's own reads, and free SQL reads the raw "+
				"Parquet files, which it cannot filter")
		return
	}
	if f := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))); f != "" && f != "csv" && f != "json" {
		writeJSONError(w, http.StatusBadRequest, "format="+f+" is not a form this route produces; use csv, or leave it out for JSON")
		return
	}
	var req sqlRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, sqlRequestMaxBytes)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "the request body must be JSON with a \"sql\" field: "+err.Error())
		return
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeJSONError(w, http.StatusBadRequest, "the \"sql\" field is empty")
		return
	}
	if req.MaxRows < 0 || req.MaxRows > s.sqlLimits.MaxRows {
		writeJSONError(w, http.StatusBadRequest,
			fmt.Sprintf("max_rows must be between 1 and %d (this server's cap), or left out", s.sqlLimits.MaxRows))
		return
	}
	out, err := s.runSQLGroup(r.Context(), g, func(b *bundle) bool { return s.sqlAllowed(r, b) }, consoleActor(r), req.SQL, "", req.MaxRows, nil)
	if err != nil {
		var refusal *sqlRefusal
		if errors.As(err, &refusal) {
			writeJSONError(w, refusal.Status, refusal.Message)
			return
		}
		s.writeSQLError(w, r, err)
		return
	}
	res := out.Result
	oldest, newest := sqlGroupAges(out.Read)
	csv := wantsCSV(r)
	if csv {
		if oldest != nil {
			w.Header().Set("X-DBTrail-Copy-At", oldest.UTC().Format(time.RFC3339))
		}
		if len(out.Read) > 0 {
			w.Header().Set("X-DBTrail-Group-Servers", sqlGuestsHeader(out.Read))
		}
		writeSQLCSV(w, res)
	} else {
		writeJSON(w, http.StatusOK, sqlGroupResponse{
			Columns: res.Columns, Rows: res.Rows, Truncated: res.Truncated,
			TruncatedCells: res.TruncatedCells, ElapsedMS: res.Elapsed.Milliseconds(),
			Group: g.Name, Servers: out.Read, CopyOldestAt: oldest, CopyNewestAt: newest,
		})
	}
	// One record, filed under the group, that names every server read: the
	// rows came from each of them.
	ids := make([]string, len(out.Read))
	for i, o := range out.Read {
		ids[i] = o.ID
	}
	detail := map[string]string{
		"sql":        req.SQL,
		"group":      g.Name,
		"servers":    strings.Join(ids, ","),
		"rows":       strconv.Itoa(len(res.Rows)),
		"truncated":  strconv.FormatBool(res.Truncated),
		"elapsed_ms": strconv.FormatInt(res.Elapsed.Milliseconds(), 10),
	}
	if csv {
		detail["format"] = "csv"
	}
	recordConsoleAccess(r, "sql.run", "", "", detail)
}
