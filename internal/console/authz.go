package console

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/dbtrail/dbtrail/ext"
)

// This file is the per-session authorization layer (issue #1074). It is inert in
// the OSS build: the built-in credentials mint policy-less (nil) sessions, and a
// nil policy is full access — so authzMiddleware waves every request through and
// the reported permission set is complete. Only an EE build that attaches an
// ext.AccessPolicy to a session (via the session-issuer seam) makes any of this
// bite. Enforcement is by PERMISSION, never by role: the core has no role
// vocabulary; an embedding build maps its roles onto these permission strings.

// permAny marks a route that any authenticated session may call regardless of
// its policy — the capabilities oracle the SPA needs to gate its own UI, and the
// session's own auth self-management (logout, change-password). It is the empty
// permission on purpose: a route MUST be listed either with a real permission or
// with permAny, never omitted (an omitted route is refused for policy sessions —
// see authzMiddleware).
const permAny ext.Permission = ""

// routePerm binds one authenticated /api route to the permission it requires.
// method is the HTTP method; pattern is the route's path with "{}" standing in
// for a single path segment (an id). Matching is segment-based with an exact
// segment-count requirement, so a pattern with a placeholder can never match a
// path of a different depth — a sibling route never silently inherits a parent's
// permission via prefix matching.
type routePerm struct {
	method  string
	pattern string
	perm    ext.Permission
}

// permForDraftRoutes is the tier of the Connect step: the call that checks a
// database and starts capturing from it, and the saved form it keeps. Both
// sit with servers:write, the tier that creates the server. Named once because
// the two must never drift apart: the saved form (host, port, user, never the
// password since #1804) is part of creating a server, and a read-only session
// has no use for it.
const permForDraftRoutes = ext.PermServersWrite

// apiRoutePerms is the authoritative route→permission table, consulted on every
// policy-carrying /api request. ORDER MATTERS: matching is first-match-wins, so
// a route with a literal segment where another has a placeholder must be listed
// FIRST (e.g. POST /api/servers/test before a hypothetical POST /api/servers/{}).
// TestRouteTableClassifiesEveryRegisteredRoute pins that every route in
// registeredAPIPatterns (authz_test.go, a hand-kept mirror of buildHandler's
// api.HandleFunc calls — a route missing from the mirror is not checked) is
// classified here, and TestRouteTableHasNoDeadEntries the reverse;
// TestRoutePermReachableAndOrdered pins the ordering invariant. The /api/ext/ and
// /api/ext-settings/ subtrees are NOT here — they are matched by prefix in
// permForRoute (their depth is unbounded).
//
// Permission tiers (an EE build's roles map onto these): status:read and
// servers:read are the read-only floor; query/reconstruct read data; recover and
// baseline are operator actions; servers:write/delete and settings:read are the
// administrative surface.
var apiRoutePerms = []routePerm{
	// Status + data reads. coverage is metadata about the index — timestamps
	// and verdicts, plus a table-name half it self-gates on sessionRestricted —
	// so it sits with status on the read-only floor. (It was registered in
	// server.go but never classified here, so every policy-carrying session got
	// a 403 on the Overview's own coverage card; the drift went unseen because
	// registeredAPIPatterns, the completeness test's mirror, was missing it too.)
	{"GET", "/api/status", ext.PermStatusRead},
	{"GET", "/api/coverage", ext.PermStatusRead},
	{"GET", "/api/capture-status", ext.PermStatusRead},
	{"GET", "/api/capacity", ext.PermStatusRead},
	{"GET", "/api/series", ext.PermStatusRead},
	// The tables capture leaves out (#1802) are capture health, the floor a
	// read-only session exists for, like the capture-health names on
	// /api/status: the handler withholds each name the session's data scope
	// refuses and keeps the counts, the same rule under the same tier.
	{"GET", "/api/uncaptured-tables", ext.PermStatusRead},
	{"GET", "/api/events", ext.PermQueryExecute},
	// The events list's change probe (#1801): whoever may read the list may
	// ask whether it changed, and nobody else.
	{"GET", "/api/events/head", ext.PermQueryExecute},
	// DDL history (#1443) is tiered with the events browser: it names tables
	// and serves the statements that shaped them, and its handler applies
	// the same deny/allow table scope — a read that needs data-profile rules
	// to be safe is not a status read.
	{"GET", "/api/schema-changes", ext.PermQueryExecute},
	{"GET", "/api/schemas", ext.PermQueryExecute},
	{"GET", "/api/reconstruct", ext.PermReconstructExecute},
	// The SQL panel reads the same indexed row data the events surface does —
	// free-form, so it is tiered with query execution, and its own handler
	// additionally refuses profiled sessions (redaction cannot reach it).

	// Recovery (reversal-SQL generation; never executes).
	{"POST", "/api/recover", ext.PermRecoverExecute},
	{"POST", "/api/recover-cascade", ext.PermRecoverExecute},

	// Acknowledging a capture-skip tally (#1314) is tiered with the other
	// actions on that box (servers:write). It writes no data and undoes no
	// loss — it retires an alarm for every viewer of this server, which is a
	// control-plane-shaped consequence even though the write is one column.
	{"POST", "/api/capture-skips/ack", ext.PermServersWrite},

	// Operator maintenance actions on a specific server. verify has no dedicated
	// permission; it is an operator integrity action, tiered with baseline:create.
	{"POST", "/api/servers/{}/baseline", ext.PermBaselineCreate},
	{"POST", "/api/servers/{}/baseline/restore", ext.PermBaselineCreate},
	{"POST", "/api/servers/{}/sql-export", ext.PermBaselineCreate},
	{"POST", "/api/servers/{}/verify", ext.PermBaselineCreate},
	// Refreshing the schema snapshot STOPS AND RESTARTS that server's capture
	// stream, so it is tiered with the monitor verbs below (servers:write), not
	// with baseline/verify. Those are maintenance actions that leave capture
	// alone; this one can leave capture down if the restart fails, which is
	// strictly the control-plane capability servers:write exists to gate.

	// Server registry + control-plane. List/get/status/verify-read and the
	// write-free test probe are reads; create/update/delete/monitor are writes.
	// Literal-segment routes precede the {} ones at the same depth.
	{"POST", "/api/servers/test", ext.PermServersRead},
	// Connect (#1803). These three literal-segment routes MUST stay above the
	// "/api/servers/{}" rows below: matching is first-match-wins at equal
	// depth, and a placeholder listed first would classify them as reads. The
	// saved form is part of adding a server (it never holds the password,
	// #1804), so reading it is a write-tier action, not a listing.
	{"POST", "/api/servers/check", permForDraftRoutes},
	// Step 1 of connecting (#1953): it dials an address the caller typed, so
	// a read-only session must not have it (it would map the network).
	{"POST", "/api/servers/identify", permForDraftRoutes},
	// Its PostgreSQL sibling dials an address the caller typed too.
	{"POST", "/api/servers/identify-postgres", permForDraftRoutes},
	{"GET", "/api/servers/draft", permForDraftRoutes},
	{"PUT", "/api/servers/draft", permForDraftRoutes},
	{"DELETE", "/api/servers/draft", permForDraftRoutes},
	{"GET", "/api/servers/{}/monitor", ext.PermServersRead},
	{"GET", "/api/servers/{}/first-run", ext.PermServersRead},
	{"POST", "/api/servers/{}/monitor/start", ext.PermServersWrite},
	{"POST", "/api/servers/{}/monitor/stop", ext.PermServersWrite},
	// Changes the login a server is captured with and restarts its capture.
	{"POST", "/api/servers/{}/source-login", ext.PermServersWrite},
	// See the note above the maintenance block: this one restarts capture.
	{"POST", "/api/servers/{}/schema-snapshot", ext.PermServersWrite},
	// Removes data for good (#3935): not a maintenance action.
	{"POST", "/api/servers/{}/deleted-rows/erase", ext.PermServersWrite},
	{"GET", "/api/servers/{}/baseline", ext.PermServersRead},
	// The size a full read would read (#3442): table counts and sizes from the
	// source's catalog, no row and no name, on the floor GET baseline sits on.
	{"GET", "/api/servers/{}/baseline/estimate", ext.PermServersRead},
	{"GET", "/api/servers/{}/baseline/restore", ext.PermServersRead},
	// The copy-job history (#2330): what ran and how it ended, no table names.
	{"GET", "/api/servers/{}/copy-jobs", ext.PermServersRead},
	{"GET", "/api/servers/{}/sql-export", ext.PermServersRead},
	// The dump download is a full unredacted copy of every row — the
	// row-data tier, exactly like /api/baselines/download.
	{"GET", "/api/servers/{}/sql-export/download", ext.PermQueryExecute},
	{"GET", "/api/servers/{}/schema-snapshot", ext.PermServersRead},
	{"GET", "/api/servers/{}/verify", ext.PermServersRead},
	{"GET", "/api/servers/{}/verify/explain", ext.PermServersRead},
	{"GET", "/api/servers/{}/verify/history", ext.PermServersRead},
	{"POST", "/api/servers/{}/test", ext.PermServersRead},
	{"GET", "/api/servers/{}", ext.PermServersRead},
	{"PUT", "/api/servers/{}", ext.PermServersWrite},
	{"PATCH", "/api/servers/{}", ext.PermServersWrite},
	{"DELETE", "/api/servers/{}", ext.PermServersDelete},
	{"GET", "/api/servers", ext.PermServersRead},
	{"POST", "/api/servers", ext.PermServersWrite},

	// Settings / administration, plus the Snapshots page's own routes — grouped
	// by subject rather than by tier, so the schedule write and the listing its
	// state rides on stay next to each other. Ordering is free inside this
	// block: no pattern here shadows another. rotation PUT is a control-plane
	// config write; the storage listing, telemetry opt-out, and managed MCP
	// token are the settings surface.
	{"GET", "/api/rotation", ext.PermSettingsRead},
	{"PUT", "/api/rotation", ext.PermServersWrite},
	// The Snapshots page (#1582): the GET is the same
	// settings tier as /api/rotation; the PUT edits a registry entry, so it
	// carries the servers-write tier the entry's own editor does.
	{"GET", "/api/backup-settings", ext.PermSettingsRead},
	{"PUT", "/api/backup-settings/servers/{}", ext.PermServersWrite},
	// The daemon-wide rows are process settings, not one server's connection,
	// so they sit behind settings:write rather than servers:write.
	{"PUT", "/api/backup-settings/daemon/{}", ext.PermSettingsWrite},
	// Whether a rule in the bucket expires a server's old snapshots (#1680):
	// a read the settings row makes, so it sits with the page's own GET.
	{"GET", "/api/servers/{}/snapshot-expiry", ext.PermSettingsRead},
	// The snapshot listing is a read ABOUT A SERVER, not console administration:
	// whoever may create a snapshot has to be able to see the one they created,
	// and the status of that server's snapshot, restore, .sql and verify jobs
	// (GET /api/servers/{}/baseline and its siblings in the block above) has
	// sat on the read-only floor all along. So this listing joins them there.
	// The consequence runs both ways and is the point: a role holding
	// servers:read gains the listing, and a role holding settings:read ALONE
	// loses it.
	//
	// What servers:read therefore now reads, stated so nobody finds it by
	// accident: the resolved snapshot LOCATION of each server (directory path
	// or s3://bucket/prefix), including the daemon-wide default a server
	// inherits, which until now only settings:read saw; the storage error
	// text a listing reports per location; and the schedule's reasons. No
	// credential is in any of it. The same fact already reached servers:read
	// for the command-line entry through GET /api/servers.
	{"GET", "/api/baselines", ext.PermServersRead},
	// The per-server backup schedule (#1442) is a control-plane setting like
	// the rotation and refresh overrides: what it changes is what the daemon's
	// loop does, so writing it is servers:write, not baseline:create. Its
	// state rides on GET /api/baselines above, and on the GET here, which
	// reads the same rendering for one server: the same tier as that listing.
	{"GET", "/api/servers/{}/backup-schedule", ext.PermServersRead},
	{"PUT", "/api/servers/{}/backup-schedule", ext.PermServersWrite},
	{"DELETE", "/api/servers/{}/backup-schedule", ext.PermServersWrite},
	// The per-snapshot files listing is metadata (names, sizes, timestamps),
	// same tier as the listing above and moved with it. The DOWNLOAD is not: it
	// is a full unredacted copy of every baseline row, so it takes the row-data
	// permission — tiering it with the two listings it sits between would make
	// the read-only floor a data-exfiltration path.
	{"GET", "/api/baselines/files", ext.PermServersRead},
	{"GET", "/api/baselines/download", ext.PermQueryExecute},
	{"GET", "/api/storage", ext.PermSettingsRead},
	// Data-profile NAMES on the selected server — access-control vocabulary
	// for administration panels (settings-surface pickers), not row data.
	{"GET", "/api/profiles", ext.PermSettingsRead},
	// Authoring the access profiles themselves (#1445): reading the
	// configuration is the settings surface; changing it is settings:write,
	// the permission split off settings:read precisely so an auditor who may
	// inspect administration cannot rewrite it. Literal-segment routes only,
	// so order among them does not matter.
	{"GET", "/api/access-profiles", ext.PermSettingsRead},
	{"POST", "/api/access-profiles/flags", ext.PermSettingsWrite},
	{"POST", "/api/access-profiles/flags/remove", ext.PermSettingsWrite},
	{"POST", "/api/access-profiles/profiles", ext.PermSettingsWrite},
	{"POST", "/api/access-profiles/profiles/remove", ext.PermSettingsWrite},
	{"POST", "/api/access-profiles/rules", ext.PermSettingsWrite},
	{"POST", "/api/access-profiles/rules/remove", ext.PermSettingsWrite},
	// views.sql is a Settings/Storage artifact: it names paths and column
	// names, never row data, so it reads like the storage panel it is offered
	// from rather than like an events read.
	//
	// With include_live=1 (#1480) it also names the INDEX ENDPOINT: host,
	// port, database and user, never the password. That is configuration, not
	// row data, so the tier and the unaudited posture do not move. Worth
	// stating plainly, though: GET /api/servers needs servers:read to show
	// the same facts, and this route needs settings:read, so a role holding
	// settings:read alone can learn the index endpoint here. Both are
	// admin-shaped tiers, and neither yields a credential.
	{"GET", "/api/views.sql", ext.PermSettingsRead},
	// The Overview's dashboards card (#2014): the same views file, read from
	// the S3 snapshot location, with the facts the card shows beside it.
	{"GET", "/api/dashboards", ext.PermSettingsRead},
	{"POST", "/api/sql", ext.PermSQLExecute},
	{"GET", "/api/sql", ext.PermSQLExecute},
	// Server groups (#3929). Reading the list shows which servers exist, as
	// GET /api/servers does; a statement over a group reads row data from
	// every member, as POST /api/sql does from one.
	{"GET", "/api/server-groups", ext.PermServersRead},
	{"PUT", "/api/server-groups/{}", ext.PermServersWrite},
	{"DELETE", "/api/server-groups/{}", ext.PermServersWrite},
	{"POST", "/api/server-groups/{}/sql", ext.PermSQLExecute},
	{"GET", "/api/telemetry", ext.PermSettingsRead},
	{"POST", "/api/telemetry", ext.PermSettingsRead},
	{"GET", "/api/mcp-token", ext.PermSettingsRead},
	{"POST", "/api/mcp-token", ext.PermSettingsRead},
	{"DELETE", "/api/mcp-token", ext.PermSettingsRead},
	// The time-travel port's address is daemon configuration shown on the
	// Connect page, beside the MCP token status: settings vocabulary, no row
	// data, and never the token that authenticates the port.
	// The SQL memory setting (#2210): daemon configuration, like the port.
	{"GET", "/api/sql-settings", ext.PermSettingsRead},
	{"PUT", "/api/sql-settings", ext.PermSettingsWrite},
	{"GET", "/api/flashback", ext.PermSettingsRead},
	{"GET", "/api/flashback/cert", ext.PermSettingsRead},
	// A router's numbers (#2318), read from the router by this process:
	// counts, times and its settings, shown beside the port's on the same
	// page, so the same tier. No row data and no account's name.
	{"GET", "/api/router", ext.PermSettingsRead},
	// The PostgreSQL router's mode per server, read from it the same way:
	// only modes, on the same tier.
	{"GET", "/api/pg-router", ext.PermSettingsRead},
	// What the forwarding account may do on the source (SHOW GRANTS):
	// shown beside the router's numbers, read on the same tier.
	{"GET", "/api/servers/{}/route-grants", ext.PermSettingsRead},
	// The forwarding account alone. The same field is part of
	// PUT /api/servers/{id}, so it sits on that route's tier: no session
	// gains or loses the ability to change it.
	{"PUT", "/api/servers/{}/route", ext.PermServersWrite},
	{"DELETE", "/api/servers/{}/route", ext.PermServersWrite},
	// The hidden rules (#2529) are per-server configuration of what the
	// analytical surfaces show, edited like the server itself.
	{"GET", "/api/servers/{}/hidden", ext.PermServersRead},
	{"PUT", "/api/servers/{}/hidden", ext.PermServersWrite},
	// The SQL port's fresh mode (#2546): per-server, like the hidden rules.
	{"PUT", "/api/servers/{}/sql-mode", ext.PermServersWrite},
	// A server's application login on the MySQL port is a credential onto
	// that server's history, like the port's own password below: the same
	// tier.
	{"PUT", "/api/servers/{}/port-login", ext.PermSettingsWrite},
	{"DELETE", "/api/servers/{}/port-login", ext.PermSettingsWrite},
	// Turning the port on, off, or giving it a new password opens (or
	// re-keys) a network door onto every server's history: a settings
	// mutation, and the response is the one place the password is shown.
	{"PUT", "/api/flashback", ext.PermSettingsWrite},
	{"POST", "/api/flashback/password", ext.PermSettingsWrite},
	{"PUT", "/api/flashback/monitor-login", ext.PermSettingsWrite},
	{"DELETE", "/api/flashback/monitor-login", ext.PermSettingsWrite},

	// The capabilities oracle and the session's own auth self-management: any
	// authenticated session, regardless of policy.
	{"GET", "/api/capabilities", permAny},
	{"POST", "/api/auth/logout", permAny},
	{"POST", "/api/auth/password", permAny},
}

// extAPIPrefix is the mount prefix for an installed extension view's data routes
// (see ext.ConsoleViewProvider). The whole subtree requires PermExtViewRead; its
// depth is unbounded, so it is matched by prefix rather than an apiRoutePerms
// row. rbacViewGuard additionally refuses it under an active data profile.
const extAPIPrefix = "/api/ext/"

// extSettingsAPIPrefix is the mount prefix for an installed settings panel's
// data routes (see ext.ConsoleSettingsProvider). Like the view subtree its depth
// is unbounded, so it is prefix-matched rather than given apiRoutePerms rows —
// but unlike the view subtree it is NOT wrapped in rbacViewGuard: a panel is
// handed no database, so the "a third-party handler may not honor redaction"
// reasoning that withholds the view surface under a data profile does not reach
// it, and blanket-refusing it would lock out the profile-carrying administrator
// the panel exists for. Permission is the gate here, per method (see
// extSettingsPerm).
const extSettingsAPIPrefix = "/api/ext-settings/"

// extSettingsPerm classifies a settings-panel data route by HTTP METHOD: GET and
// HEAD need settings:read, every other method needs settings:write. The core
// classifies rather than asking the provider because a provider cannot be
// trusted to declare its own routes read-only, and the method is the one thing
// the core can see without running the handler. Anything not explicitly a read
// falls to the write permission — the same fail-closed posture as an
// unclassified route, so a method nobody thought about (PATCH, a WebDAV verb)
// is never the cheap way to mutate with a read-only grant.
//
// What this CANNOT catch: a provider that mutates state on GET. That is a bug in
// the provider, invisible to the core, and the seam's doc comment says so.
func extSettingsPerm(method string) ext.Permission {
	if method == http.MethodGet || method == http.MethodHead {
		return ext.PermSettingsRead
	}
	return ext.PermSettingsWrite
}

// permForRoute returns the permission a (method, path) requires and whether the
// route is classified at all. An unclassified route (classified=false) is a
// programming error — every registered /api route must appear in apiRoutePerms
// or under one of the ext prefixes — and authzMiddleware fails it CLOSED for a
// policy session rather than granting it.
func permForRoute(method, path string) (perm ext.Permission, classified bool) {
	// Checked before extAPIPrefix would be: "/api/ext-settings/" does not share
	// that prefix today ("/api/ext/" ends in a slash), but the two live one
	// character apart, so ordering them explicitly keeps a future edit to either
	// constant from silently routing every settings write through the view
	// permission.
	if strings.HasPrefix(path, extSettingsAPIPrefix) {
		return extSettingsPerm(method), true
	}
	if strings.HasPrefix(path, extAPIPrefix) {
		return ext.PermExtViewRead, true
	}
	segs := strings.Split(strings.Trim(path, "/"), "/")
	for _, rp := range apiRoutePerms {
		if rp.method == method && segmentsMatch(rp.pattern, segs) {
			return rp.perm, true
		}
	}
	return permAny, false
}

// segmentsMatch reports whether path segments segs match a pattern, where a "{}"
// pattern segment matches any single non-empty segment and every other segment
// must be equal. The segment counts must be identical — the exact-depth rule that
// stops a placeholder pattern from matching a longer or shorter sibling path.
func segmentsMatch(pattern string, segs []string) bool {
	ps := strings.Split(strings.Trim(pattern, "/"), "/")
	if len(ps) != len(segs) {
		return false
	}
	for i, p := range ps {
		if p == "{}" {
			if segs[i] == "" {
				return false
			}
			continue
		}
		if p != segs[i] {
			return false
		}
	}
	return true
}

// authzMiddleware enforces the session's access policy on every wrapped /api
// request. It runs INSIDE tokenMiddleware, so the request is already
// authenticated and any policy is already on the context.
//
//   - No policy (nil) → full access: the static token, the password login, and
//     every OSS session land here, so OSS behavior is unchanged.
//   - A policy-carrying session → the route's permission is looked up; a route
//     with no classification is refused (fail closed), a permAny route is always
//     allowed, and otherwise the policy must grant the permission or the request
//     gets a 403 that names the missing permission (never a silent empty result).
func (s *Server) authzMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pol := policyFrom(r.Context())
		if pol == nil {
			next.ServeHTTP(w, r)
			return
		}
		perm, classified := permForRoute(r.Method, r.URL.Path)
		if !classified {
			// The monitoring token is a program polling fixed URLs: an
			// unclassified path from it is a typo in its configuration (GET
			// /api/server), not a route someone forgot to classify, so it
			// answers what the program got wrong and logs a warning instead of
			// an error. Still fail closed: the handler never runs.
			if authKindFrom(r.Context()) == authKindMonitoring {
				slog.Warn("console: monitoring token asked for a path that is no /api route", "method", r.Method, "path", r.URL.Path, "actor", consoleActor(r))
				recordConsoleDeny(r, "authz.denied", "", map[string]string{"reason": "unclassified_route"})
				writeJSONError(w, http.StatusNotFound, monitoringNoRouteMessage)
				return
			}
			// Every /api route must be classified; an omission must not silently
			// grant a scoped session access it was never evaluated for.
			slog.Error("console: unclassified /api route refused for a scoped session (fail closed)", "method", r.Method, "path", r.URL.Path)
			recordConsoleDeny(r, "authz.denied", "", map[string]string{"reason": "unclassified_route"})
			writeJSONError(w, http.StatusForbidden, "forbidden: this route has no authorization policy")
			return
		}
		if perm == permAny || pol.Allows(perm) {
			next.ServeHTTP(w, r)
			return
		}
		slog.Warn("console: request denied by session policy", "method", r.Method, "path", r.URL.Path, "missing_permission", string(perm), "actor", consoleActor(r))
		recordConsoleDeny(r, "authz.denied", string(perm), nil)
		if authKindFrom(r.Context()) == authKindMonitoring {
			writeJSONError(w, http.StatusForbidden, monitoringPermissionMessage(perm))
			return
		}
		if authKindFrom(r.Context()) == authKindHistory {
			writeJSONError(w, http.StatusForbidden, "forbidden: the history token does not hold the "+string(perm)+" permission this route needs")
			return
		}
		if authKindFrom(r.Context()) == authKindRegistration {
			writeJSONError(w, http.StatusForbidden, "forbidden: the registration token does not hold the "+string(perm)+" permission this route needs")
			return
		}
		writeJSONError(w, http.StatusForbidden, "forbidden: your role lacks the "+string(perm)+" permission")
	})
}

// recordConsoleDeny emits an authorization denial on the audit seam (a no-op
// with no sink installed — the OSS default). Actor is the session's verified
// login identity when known; Detail carries the route and, for a permission
// denial, the missing permission. Never blocks the response path (the sink
// contract) and never carries request bodies or row data.
func recordConsoleDeny(r *http.Request, action, missingPermission string, extra map[string]string) {
	detail := map[string]string{"method": r.Method, "path": r.URL.Path}
	if missingPermission != "" {
		detail["missing_permission"] = missingPermission
	}
	for k, v := range extra {
		detail[k] = v
	}
	ext.Record(r.Context(), ext.AuditEvent{
		Surface: "console",
		Action:  action,
		Actor:   consoleActor(r),
		Detail:  detail,
	})
}

// permissionsForPolicy reports the session's effective grant of every permission
// the core defines, for the SPA to gate its UI. A nil policy (OSS, or any
// full-access session) grants everything, so the map is all-true and the UI hides
// nothing — the same UI the console has always shown.
func permissionsForPolicy(pol *ext.AccessPolicy) map[string]bool {
	perms := ext.AllPermissions()
	m := make(map[string]bool, len(perms))
	for _, p := range perms {
		m[string(p)] = pol.Allows(p)
	}
	return m
}
