package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"time"
)

// GET /api/pg-router: what the PostgreSQL router (bintrail-console
// pg-router) says about each server's mode, read from its /status, for the
// "How current SQL answers are" card of a PostgreSQL server. The MySQL
// router's /api/router answers for MySQL and MariaDB servers only: the two
// processes run apart and each applies its own servers' modes.
//
// Only the mode fields and the port's address are passed on, in the shape of /api/router's status,
// so the card reads both the same way; the router's counts are not.

// pgRouterModeServer is one server's mode as the PostgreSQL router says it.
type pgRouterModeServer struct {
	SQLMode     string `json:"sql_mode,omitempty"`
	SQLModeFrom string `json:"sql_mode_from,omitempty"`
}

// pgRouterModeDoc is the part of the PostgreSQL router's /status the card
// reads. A router older than per_server_mode sends none of these fields.
type pgRouterModeDoc struct {
	Version int `json:"version"`
	// Listen is the PostgreSQL port's address as the router was given it,
	// for `port connect`.
	Listen            string                        `json:"listen,omitempty"`
	Fresh             *bool                         `json:"fresh,omitempty"`
	SQLModeForced     string                        `json:"sql_mode_forced,omitempty"`
	SQLModeForcedFrom string                        `json:"sql_mode_forced_from,omitempty"`
	FreshByDefault    bool                          `json:"fresh_by_default,omitempty"`
	PerServerMode     bool                          `json:"per_server_mode,omitempty"`
	Servers           map[string]pgRouterModeServer `json:"servers"`
}

// pgRouterViewDTO is GET /api/pg-router: routerViewDTO's fields, with the
// PostgreSQL router's mode document as the status.
type pgRouterViewDTO struct {
	Configured bool             `json:"configured"`
	URL        string           `json:"url,omitempty"`
	Error      string           `json:"error,omitempty"`
	ReadAt     string           `json:"read_at,omitempty"`
	Status     *pgRouterModeDoc `json:"status,omitempty"`
	// With a list of routers or a dns+ address (router_fleet.go): every
	// router asked, its state and what it finished. Status is then the
	// first router's modes that answered, and RoutersDiffer names a mode
	// another one says otherwise.
	routerFleetDTO
}

func (s *Server) pgRouterView(ctx context.Context) pgRouterViewDTO {
	if s.pgRouterURLErr != "" {
		return pgRouterViewDTO{Configured: true, Error: "the address given when DBTrail started cannot be used: " + s.pgRouterURLErr}
	}
	if s.pgRouterURL == "" {
		return pgRouterViewDTO{}
	}
	if !routerSingle(s.pgRouterURL) {
		return s.pgRouterFleetView(ctx)
	}
	out := pgRouterViewDTO{Configured: true, URL: s.pgRouterURL}
	doc, err := fetchPGRouterModes(ctx, s.routerClient, s.pgRouterURL, s.pgRouterToken)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.Status = doc
	out.ReadAt = time.Now().UTC().Format(time.RFC3339)
	return out
}

// handlePGRouterGet is GET /api/pg-router (settings:read).
func (s *Server) handlePGRouterGet(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.pgRouterView(r.Context()))
}

// fetchPGRouterModes reads the PostgreSQL router's /status at addr. The
// errors are said to the card as they are, so none carries the address.
// token, when not empty, is sent as a bearer token (#3585).
func fetchPGRouterModes(ctx context.Context, client *http.Client, addr, token string) (*pgRouterModeDoc, error) {
	f, err := fetchPGRouter(ctx, client, addr, token)
	if err != nil {
		return nil, err
	}
	return f.modes, nil
}

// pgRouterRead is what one read of the PostgreSQL router's /status gives:
// the modes the card reads, and what it finished, for the routers list.
type pgRouterRead struct {
	modes         *pgRouterModeDoc
	totals        routerTotals
	countingSince string
	unreadable    []string
	instance      string
	// countsErr is why what it finished could not be read from its answer
	// (its modes could): the routers list says so instead of a zero.
	countsErr error
}

// pgRouterCounts is the part of the PostgreSQL router's /status the
// routers list adds up; kept apart from pgRouterModeDoc, whose fields are
// passed on to the page as they are.
type pgRouterCounts struct {
	CountingSince    string   `json:"counting_since"`
	CopiesUnreadable []string `json:"copies_unreadable"`
	Instance         string   `json:"instance"`
	Servers          map[string]struct {
		Refused uint64                  `json:"refused"`
		Answers map[string]RouteAnswers `json:"answers"`
	} `json:"servers"`
}

// pgAnswerRefused is the answers side the PostgreSQL router keeps for the
// statements it refused (pgshim.RouteRefused). They are its Refused count
// already, and were never run: as on the MySQL port, Statements and Errors
// are what ran, and a refusal is one Refused, not also a statement with an
// error.
const pgAnswerRefused = "refused"

func fetchPGRouter(ctx context.Context, client *http.Client, addr, token string) (*pgRouterRead, error) {
	if client == nil {
		client = newRouterClient(routerStatusTimeout)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return nil, fmt.Errorf("the PostgreSQL router's address cannot be asked: %v", err)
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) && ue.Timeout() {
			return nil, fmt.Errorf("no answer within %s", client.Timeout)
		}
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, fmt.Errorf("it could not be reached: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		hint := ""
		switch resp.StatusCode {
		case http.StatusNotFound:
			hint = ": that address answers, and has no status document. It may be another program's, or a PostgreSQL router started without --status-addr"
		case http.StatusUnauthorized:
			hint = ": the PostgreSQL router asks for a token, and the one this process sends (BINTRAIL_CONSOLE_PG_ROUTER_TOKEN or BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE) is missing or not the router's (BINTRAIL_PG_ROUTER_STATUS_TOKEN)"
		case http.StatusForbidden:
			hint = ": the PostgreSQL router refuses its status. It serves it beyond its own machine only with a token (set BINTRAIL_PG_ROUTER_STATUS_TOKEN or _FILE where it runs, and the same token in BINTRAIL_CONSOLE_PG_ROUTER_TOKEN or _FILE here), or its token could not be read, which its log says"
		}
		return nil, fmt.Errorf("it answered HTTP %d%s", resp.StatusCode, hint)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, routerStatusMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("its answer could not be read: %v", err)
	}
	if len(body) > routerStatusMaxBytes {
		return nil, fmt.Errorf("its answer is larger than %d MB, which is not a router's status document", routerStatusMaxBytes>>20)
	}
	var doc pgRouterModeDoc
	if err := json.Unmarshal(body, &doc); err != nil || doc.Version == 0 {
		return nil, errors.New("it answered something that is not the PostgreSQL router's status document (not JSON of that shape)")
	}
	if doc.Servers == nil {
		doc.Servers = map[string]pgRouterModeServer{}
	}
	out := &pgRouterRead{modes: &doc}
	var counts pgRouterCounts
	if err := json.Unmarshal(body, &counts); err != nil {
		out.countsErr = errors.New("it answered, and what it finished could not be read from its answer (not the shape this DBTrail knows: the router may be of another version)")
		return out, nil
	}
	out.countingSince, out.unreadable, out.instance = counts.CountingSince, counts.CopiesUnreadable, counts.Instance
	for _, n := range counts.Servers {
		out.totals.Refused += n.Refused
		for side, a := range n.Answers {
			if side == pgAnswerRefused {
				continue
			}
			out.totals.Statements += a.Count
			out.totals.Errors += a.Errors
		}
	}
	return out, nil
}

// pgRouterFleetView is pgRouterView for a list or a dns+ address: every
// router is asked and listed with its state and what it finished. The card
// reads one set of modes: the first router's that answered. Routers that
// read the same files agree on them; a mode another one says otherwise is
// named in RoutersDiffer.
func (s *Server) pgRouterFleetView(ctx context.Context) pgRouterViewDTO {
	ctx, cancel := context.WithTimeout(ctx, routerStatusTimeout)
	defer cancel()
	client := s.routerClient
	if client == nil {
		client = newRouterClient(routerStatusTimeout)
	}
	out := pgRouterViewDTO{Configured: true, URL: s.pgRouterURL}
	targets, notAsked := expandRouters(ctx, s.routerResolve, s.pgRouterURL)
	token := s.pgRouterToken
	reads := sameRouterReads(readRouters(ctx, client, targets, func(ctx context.Context, client *http.Client, addr string) (*pgRouterRead, error) {
		return fetchPGRouter(ctx, client, addr, token)
	}), func(r *pgRouterRead) string { return r.instance })
	out.Routers, out.RoutersTotal = fleetEntries(reads, func(r *pgRouterRead) (routerTotals, error) { return r.totals, r.countsErr }, func(r *pgRouterRead) string { return r.countingSince },
		func(r *pgRouterRead) []string { return r.unreadable })
	out.RoutersNotAsked = notAsked
	differ := []string{}
	for _, r := range reads {
		if r.err != nil {
			continue
		}
		if out.Status == nil {
			out.Status = r.doc.modes
			continue
		}
		differ = pgModesDiffer(out.Status, r.doc.modes, differ)
	}
	if out.Status == nil {
		out.Error = fleetNoAnswer(out.Routers, notAsked)
		return out
	}
	if len(differ) > 0 {
		out.RoutersDiffer = differ
	}
	out.ReadAt = time.Now().UTC().Format(time.RFC3339)
	return out
}

// pgModesDiffer adds to differ what b says otherwise than a: the settings
// for every server, and the mode of a server both list.
func pgModesDiffer(a, b *pgRouterModeDoc, differ []string) []string {
	note := func(name string, same bool) {
		if !same && !slices.Contains(differ, name) {
			differ = append(differ, name)
		}
	}
	note("fresh", sameBool(a.Fresh, b.Fresh))
	note("sql_mode_forced", a.SQLModeForced == b.SQLModeForced && a.SQLModeForcedFrom == b.SQLModeForcedFrom)
	note("fresh_by_default", a.FreshByDefault == b.FreshByDefault)
	note("per_server_mode", a.PerServerMode == b.PerServerMode)
	note("listen", a.Listen == b.Listen)
	for _, id := range slices.Sorted(maps.Keys(a.Servers)) {
		if m, ok := b.Servers[id]; ok {
			note("sql_mode of "+id, m == a.Servers[id])
		}
	}
	return differ
}
