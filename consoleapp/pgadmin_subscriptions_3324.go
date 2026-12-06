package consoleapp

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"

	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// The admin's subscription views (#3324): what the admin's connection lists
// is read from the web interface with the console session the admin's login
// opened, the same way and with the same rights as the web interface's own
// Servers page. Nothing else is opened for it.

// pgAdminSubscriptionsUnreadable is the client's answer when the web
// interface could not be read. The address and the answer are in the log.
var pgAdminSubscriptionsUnreadable = &pgshim.Error{Code: "58000", Message: "the subscriptions cannot be read from the web interface right now; see the dbtrail log"}

// pgAdminSessionEnded is the client's answer when the console session of
// the connection ended (it expires after hours unused): a new connection
// logs in again.
var pgAdminSessionEnded = &pgshim.Error{Code: "28000", Message: "the web console's session of this connection has ended; connect again"}

// pgAdminServer is the part of the web interface's server list the views
// read: GET /api/servers, serverDTO.
type pgAdminServer struct {
	ID                string `json:"id"`
	Name              string `json:"name"`
	Flavor            string `json:"flavor"`
	HasSource         bool   `json:"has_source"`
	SourceHost        string `json:"source_host"`
	SourcePort        string `json:"source_port"`
	SourceUser        string `json:"source_user"`
	SourceDatabase    string `json:"source_database"`
	SourceSlot        string `json:"source_slot"`
	SourcePublication string `json:"source_publication"`
	MonitorDesired    bool   `json:"monitor_desired"`
	MonitorState      string `json:"monitor_state"`
}

// subscriptions lists the PostgreSQL servers with a source, for the admin
// connection of s.
func (a *pgAdminLogin) subscriptions(ctx context.Context, s *pgAdminSession) ([]pgshim.Subscription, *pgshim.Error) {
	var list struct {
		Servers []pgAdminServer `json:"servers"`
	}
	if perr := a.getJSON(ctx, s, "/api/servers", &list); perr != nil {
		return nil, perr
	}
	var out []pgshim.Subscription
	for _, sv := range list.Servers {
		// A server of another family is not a subscription, nor is one with
		// no source to capture.
		if sv.Flavor != "postgres" || !sv.HasSource {
			continue
		}
		sub := pgshim.Subscription{
			Name: sv.Name, Owner: s.user, Enabled: sv.MonitorDesired,
			Host: sv.SourceHost, Port: sv.SourcePort, User: sv.SourceUser, Database: sv.SourceDatabase,
			Slot: sv.SourceSlot, Publication: sv.SourcePublication,
			State: sv.MonitorState,
		}
		if sub.State == "" {
			// Only a web interface that runs capture itself (watch) knows
			// its state; one that does not (serve) says nothing of it.
			sub.State = "unknown"
		}
		if sub.State != "stopped" && sub.State != "running" && sub.State != "pending" && sub.State != "unknown" {
			// What went wrong, read only where something did.
			var m struct {
				Monitor struct {
					LastError string `json:"last_error"`
				} `json:"monitor"`
			}
			if perr := a.getJSON(ctx, s, "/api/servers/"+url.PathEscape(sv.ID)+"/monitor", &m); perr != nil {
				return nil, perr
			}
			sub.LastError = m.Monitor.LastError
		}
		out = append(out, sub)
	}
	return out, nil
}

// getJSON reads path of the web interface into v with the connection's
// console session.
func (a *pgAdminLogin) getJSON(ctx context.Context, s *pgAdminSession, path string, v any) *pgshim.Error {
	if s == nil || s.cookie == nil {
		return pgAdminSessionEnded
	}
	rctx, cancel := context.WithTimeout(ctx, pgAdminLoginTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, a.base+path, nil)
	if err != nil {
		slog.Warn("PostgreSQL router: the subscriptions could not be asked of the web interface", "console", a.base, "error", err.Error())
		return pgAdminSubscriptionsUnreadable
	}
	req.AddCookie(s.cookie)
	resp, err := a.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return pgAdminSubscriptionsUnreadable
		}
		slog.Warn("PostgreSQL router: the web interface did not answer a read of the subscriptions; check BINTRAIL_PG_ROUTER_CONSOLE_URL", "console", a.base, "error", err.Error())
		return pgAdminSubscriptionsUnreadable
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		slog.Info("PostgreSQL router: an admin connection's console session has ended", "remote", s.remote)
		return pgAdminSessionEnded
	case resp.StatusCode != http.StatusOK:
		slog.Warn("PostgreSQL router: the web interface refused a read of the subscriptions", "console", a.base, "path", path, "status", resp.StatusCode, "said", apiErrorText(resp), "remote", s.remote)
		return pgAdminSubscriptionsUnreadable
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(v); err != nil {
		slog.Warn("PostgreSQL router: the web interface's answer to a read of the subscriptions could not be read", "console", a.base, "path", path, "error", err.Error())
		return pgAdminSubscriptionsUnreadable
	}
	return nil
}
