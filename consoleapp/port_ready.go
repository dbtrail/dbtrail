package consoleapp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

// /readyz (#3585): whether this router should be sent clients now. Served on
// the address its status is on (the MySQL router's --metrics-addr, the
// PostgreSQL router's --status-addr), with no password, like /status. 200
// when ready, 503 when not, with the reasons as JSON either way.
//
// Ready means all of:
//   - the router is not stopping (port_drain.go): from the first SIGTERM on
//     it is not ready, before the listener closes;
//   - the port is listening, which it does only while the port is turned on
//     in the web interface;
//   - the servers file and the port's saved setting were read without an
//     error within portReadySettingsAge: the logins and settings it serves
//     are the ones in force;
//   - at the last check, no older than portReadyCopiesAge, at least one
//     copy of this port's family could be read here, when any has a
//     snapshot. Every copy unreadable is a router that would send every
//     heavy report to the sources: not ready. One copy unreadable among
//     readable ones is not: with several routers on one disk it is unreadable
//     for all of them, and failing them all would close the port for every
//     server over one. That one is in the log and in /status
//     (copies_unreadable).
//   - with the router's copies from the port feed (port_feed_mirror.go),
//     every server with a snapshot published there has a readable copy
//     here, and every copy here can be read: a router with no copy of a
//     server would send that server's heavy reports to its source, and each
//     router has its own.
//
// The reasons are fixed sentences with counts and ages only, never a
// server's name or an error's text: the address asks for no password, and
// in Kubernetes it is reachable from the pod network. The router's log says
// which server and why.

// readyzPath is where readiness is served.
const readyzPath = "/readyz"

// portReadySettingsAge is how old the last good reading of the followed
// files may be: they are read every 2 seconds (console.DefaultFollowInterval),
// so this is fifteen readings in a row that failed.
const portReadySettingsAge = 30 * time.Second

// portReadyCopiesAge is how old the last check of the copies may be: three
// checks (routerCopySnapshotEvery) missed. A check that hangs (a disk that
// does not answer) is not ready, rather than ready on what it read before.
const portReadyCopiesAge = 3 * routerCopySnapshotEvery

// portReadiness answers /readyz for one router.
type portReadiness struct {
	drain *portDrain
	// listening is the address the port is bound on, "" while it is not.
	listening func() string
	// settingsReadAt is console.Server.FollowedFilesReadAt.
	settingsReadAt func() time.Time
	copies         *routerCopySnapshots
	// feed is the router's copies from the port feed (port_feed_mirror.go),
	// nil when it reads them from the state folder. Set, every server's
	// copy counts on its own: each router has its own, so one that cannot
	// be read here is this router's fault, not every router's.
	feed *feedMirror
	now  func() time.Time
}

// portReadyDoc is the /readyz answer.
type portReadyDoc struct {
	Ready   bool     `json:"ready"`
	Reasons []string `json:"reasons,omitempty"`
	// Notes say what does not stop the router from being ready and is still
	// worth reading (port_feed_mirror.go): a server with nothing published.
	Notes []string `json:"notes,omitempty"`
}

// check says whether the router is ready, and when not, why.
func (r *portReadiness) check() portReadyDoc {
	now := time.Now
	if r.now != nil {
		now = r.now
	}
	var why []string
	if r.drain.draining() {
		why = append(why, "the router is stopping: it takes no new connections")
	}
	if r.listening() == "" {
		why = append(why, "the port is not listening: it is turned off in the web interface, not open yet, or could not be opened")
	}
	switch at := r.settingsReadAt(); {
	case at.IsZero():
		why = append(why, "the servers file and the port's settings have not been read yet")
	case now().Sub(at) > portReadySettingsAge:
		why = append(why, fmt.Sprintf("the servers file and the port's settings were last read %s ago (more than %s): the logins served here may no longer be the ones in force; see the router's log", now().Sub(at).Round(time.Second), portReadySettingsAge))
	}
	_, unreadable, readable, readAt := r.copies.getAll()
	switch {
	case readAt.IsZero():
		why = append(why, "the copies have not been checked yet")
	case now().Sub(readAt) > portReadyCopiesAge:
		why = append(why, fmt.Sprintf("the copies were last checked %s ago (more than %s)", now().Sub(readAt).Round(time.Second), portReadyCopiesAge))
	}
	// The count only: /readyz asks for no password, and an error's text can
	// carry paths and other internals. Which server and why are in the
	// router's log (followCopyStates).
	switch n := len(unreadable); {
	case n == 0 || (readable > 0 && r.feed == nil):
	case r.feed != nil:
		why = append(why, fmt.Sprintf("%s with a copy here: the copy cannot be read; see the router's log", countOfServers(n)))
	case n == 1:
		why = append(why, "the one copy with a snapshot cannot be read here; see the router's log")
	default:
		why = append(why, fmt.Sprintf("none of the %d copies with a snapshot can be read here; see the router's log", n))
	}
	reasons, notes := r.feed.readiness(now())
	why = append(why, reasons...)
	return portReadyDoc{Ready: len(why) == 0, Reasons: why, Notes: notes}
}

func (r *portReadiness) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		doc := r.check()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if !doc.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		if err := json.NewEncoder(w).Encode(doc); err != nil {
			slog.Debug("router: the readiness answer could not be written", "error", err)
		}
	})
}

// followCopyStates reads each server's copy every so often until ctx ends,
// and keeps what it found in last, for /readyz; keep says which servers this
// port serves (nil: all). onRead, when set, is handed each reading's
// snapshot times as well (the MySQL router's metric).
func followCopyStates(ctx context.Context, read func(context.Context) (map[string]time.Time, map[string]error), keep func(id string) bool, every time.Duration, last *routerCopySnapshots, onRead func(map[string]time.Time)) {
	t := time.NewTicker(every)
	defer t.Stop()
	said := map[string]string{}
	for {
		at, bad := read(ctx)
		readable := 0
		for id, when := range at {
			if !when.IsZero() && (keep == nil || keep(id)) {
				readable++
			}
		}
		if keep != nil {
			for id := range bad {
				if !keep(id) {
					delete(bad, id)
				}
			}
		}
		reasons := make(map[string]string, len(bad))
		for id, err := range bad {
			reasons[id] = err.Error()
			// Once per server and reason: the full reason goes to the log,
			// never to /readyz.
			if said[id] != reasons[id] {
				slog.Warn("router: a server's copy cannot be read here, so the router reports itself not ready (/readyz)", "server", id, "error", err)
			}
		}
		for id := range said {
			if _, ok := reasons[id]; !ok {
				slog.Info("router: a server's copy can be read again", "server", id)
			}
		}
		said = reasons
		last.setAll(at, reasons, readable, time.Now())
		if onRead != nil {
			onRead(at)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
