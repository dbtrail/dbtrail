package console

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/dbtrail/dbtrail/internal/doctor"
)

// POST /api/servers/identify-postgres is POST /api/servers/identify for a
// PostgreSQL's address: host and port, no login, and back comes why nothing
// answers there, in particular the address typed as this machine's own
// (127.0.0.1, localhost, ::1) for a DBTrail that runs in a container, where a
// PostgreSQL answers at the container host's address instead (Kind
// loopback_in_container, Suggest). `server add --flavor postgres` asks it
// before the checks, as the MySQL path asks the other route, and moves the
// address to the suggestion. The MySQL route is left as it is: it reads a
// MySQL greeting, which a PostgreSQL never sends.

// identifyPGProbe is the production probe: a connect to the typed address
// that sends nothing, and the SSLRequest at the retry address after a
// loopback that did not answer.
func identifyPGProbe(ctx context.Context, host, port string) (doctor.Identification, error) {
	return doctor.IdentifyPG(ctx, host, port, doctor.DockerHostRetryPG)
}

// handleServersIdentifyPG serves POST /api/servers/identify-postgres. A
// failure to get there is a 200 with a kind, like the MySQL route.
func (s *Server) handleServersIdentifyPG(w http.ResponseWriter, r *http.Request) {
	if s.monitorCtrl == nil {
		writeJSONError(w, http.StatusForbidden, readOnlyConsoleRefusal)
		return
	}
	var req identifyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	addr, err := doctor.TargetAddrPG(req.SourceHost, req.SourcePort)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	probe := s.identifyPGFn
	if probe == nil {
		probe = identifyPGProbe
	}
	res, cached, err := s.identifyPG.do(r.Context(), addr, func() (doctor.Identification, error) {
		probeCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), identifyProbeBudget)
		defer cancel()
		return probe(probeCtx, req.SourceHost, req.SourcePort)
	})
	// One line per request, like the MySQL route: the probe dials an address
	// from the request body. Address and outcome only.
	slog.Info("console: PostgreSQL server identification probe",
		"addr", addr, "kind", res.Kind, "suggest", res.Suggest, "cached", cached, "error", err)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, identifyResponse{Identification: res, Cached: cached})
}
