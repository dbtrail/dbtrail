package console

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/ext"
)

// flashbackStatusDTO is the wire view of the embedded MySQL-protocol
// time-travel port (#996) for the Connect page (#1446): whether it is on and
// where it listens. The password that authenticates it is the console token,
// which is never serialized; the username rule (a server's registry id or
// name, "default" for the boot entry) is the same selector the /mcp path
// uses, so the frontend derives it from the server list it already holds.
type flashbackStatusDTO struct {
	// TLSFingerprint is the SHA-256 fingerprint of the certificate DBTrail made
	// for the port (#3257), which the router serves unless it is given one of
	// the operator's (--tls-cert); "" when none was made. A client checks the
	// port against it: GET /api/flashback/cert is the file.
	TLSFingerprint string `json:"tls_fingerprint,omitempty"`
	// Enabled: this process bound the port (Config.FlashbackListen). False on
	// the standalone serve, which owns no such port, and on a watch daemon
	// that did not opt in.
	Enabled bool `json:"enabled"`
	// Listen is the bind address exactly as configured (host:port).
	Listen string `json:"listen,omitempty"`
	// Host and Port are Listen split for the ready-to-copy mysql line. Host
	// is EMPTY when the bind is on every interface (":3308", "0.0.0.0:3308",
	// "[::]:3308"): the daemon cannot know which name the browser reaches it
	// by, so the page fills in the address it was opened on.
	Host string `json:"host,omitempty"`
	Port string `json:"port,omitempty"`
	// Routing is the read router's state on this port (#2038): present
	// whenever the port is on (so the page can say "off" and name the flag),
	// absent when the port itself is off.
	Routing *routingStatusDTO `json:"routing,omitempty"`

	// The rest is for turning the port on from the web interface (#2101).

	// Source is who decided the port's address: "startup" (the flag or the
	// environment variable, which the web interface cannot change) or
	// "saved" (the setting saved here). Empty when the port is off.
	Source string `json:"source,omitempty"`
	// CanManage: this console can turn the port on and off itself. False on
	// serve (it runs no port), when the address was set at startup, and when
	// the saved setting was written by a newer version.
	CanManage bool `json:"can_manage"`
	// SuggestedListen is the address to offer in the form: the one saved
	// last, else one with the web interface's own reach. Only with CanManage.
	SuggestedListen string `json:"suggested_listen,omitempty"`
	// HasPassword: a password generated here exists. The password itself is
	// only ever in the response that creates it.
	HasPassword       bool   `json:"has_password,omitempty"`
	PasswordCreatedAt string `json:"password_created_at,omitempty"`
	// Error is why a port saved as on is not listening (its address was
	// taken, the settings file could not be read).
	Error string `json:"error,omitempty"`
	// RoutingOn is the saved read-routing switch (FlashbackFile.Routing),
	// which the router follows: on, each statement goes to the server's
	// source except the expensive SELECTs; off, the copy answers every
	// statement. Kept while the port is off. Who answered is the router's
	// to say (GET /api/router).
	RoutingOn bool `json:"routing_on"`
	// MonitorUser is the saved monitor login's username (monitor_login.go);
	// HasMonitorPassword says it has a password. The password itself is
	// never sent back.
	MonitorUser        string `json:"monitor_user,omitempty"`
	HasMonitorPassword bool   `json:"has_monitor_password,omitempty"`
	// MonitorError is why the saved monitor login is refused at the port (a
	// file edited by hand into a server's name, say); empty when it is not.
	MonitorError string `json:"monitor_error,omitempty"`
	// Notice, when set, is why nothing answers on the port although it is
	// on (Config.FlashbackNotice). Only while the port is saved as on.
	Notice string `json:"notice,omitempty"`
	// SettingsFile is the path of the port's saved setting, the file that
	// holds its password (#3440). The path is not the secret: the file is
	// 0600, and `port connect`, run as root on this machine, reads the
	// password from it to write the client option file. Empty when the
	// address was set at startup or this console keeps no file.
	SettingsFile string `json:"settings_file,omitempty"`
}

// routingStatusDTO: whether MySQL answers on the port, under which rule, and
// who has answered so far.
type routingStatusDTO struct {
	// Enabled: --route-max-copy-age is set. False = the port serves the copy
	// only, and the fields below are omitted.
	Enabled bool `json:"enabled"`
	// MaxCopyAge is the freshness limit as a Go duration ("15m0s").
	MaxCopyAge string `json:"max_copy_age,omitempty"`
	// CostThreshold / ScanRows are the EXPLAIN thresholds; 0 = that rule off.
	CostThreshold float64 `json:"cost_threshold,omitempty"`
	ScanRows      int64   `json:"scan_rows,omitempty"`
	// ReadOnly: the port refuses every statement that is not a read
	// (--route-read-only). False = read-write: writes are sent to MySQL.
	ReadOnly bool `json:"read_only,omitempty"`
	// Since is when the tally started (daemon start), RFC 3339 UTC.
	Since string `json:"since,omitempty"`
	// Servers is the tally per registry id; a server with no decision yet
	// has no entry. Reasons uses the shim's RouteReason* vocabulary.
	Servers map[string]routingServerDTO `json:"servers,omitempty"`
}

// routingServerDTO is one server's decisions since Since.
type routingServerDTO struct {
	Copy  uint64 `json:"copy"`
	MySQL uint64 `json:"mysql"`
	// Refused counts statements nobody ran: the port is read-only and they
	// were not reads. Omitted while zero.
	Refused uint64            `json:"refused,omitempty"`
	Reasons map[string]uint64 `json:"reasons"`
	// Unavailable, when set, is why connections to this server cannot route
	// (the copy answers everything there), as the last connection found it.
	Unavailable string `json:"unavailable,omitempty"`
	// AccountRefused, when set, is what the source answered the last time a
	// connection of the port tried to log in and was turned away: which
	// account, its user name and MySQL's error. Clients of such a
	// connection get error 2006. Cleared when a connection logs in.
	AccountRefused string `json:"account_refused,omitempty"`
	// SessionUntracked, when set, is why the source does not tell the port
	// when a statement changes a session setting, as the last connection
	// that asked found it: a setting changed inside a stored function is
	// not seen on this server's connections. Cleared when a connection is
	// told.
	SessionUntracked string `json:"session_untracked,omitempty"`
	// Answers is what each side ("copy", "mysql") finished: how many
	// statements, how many failed, how long they took. Absent until a
	// statement finishes.
	Answers map[string]RouteAnswers `json:"answers,omitempty"`
	// JoinOrders counts the copy's answers the client got in a join order
	// picked by the shape of their FROM: "written" (the order written,
	// connected already), "connected" (written again in a connected order)
	// or "failed" (an error; the copy's own order). Absent until one is.
	JoinOrders map[string]uint64 `json:"join_orders,omitempty"`
	// HeavyOlderOnCopy counts the copy's answers the client got on a routed
	// connection with older data, by kind: "tails_not_ready", from the
	// snapshot alone because a table it read cannot have its recent changes
	// laid over it now (#3215). Absent until one is.
	HeavyOlderOnCopy map[string]uint64 `json:"heavy_older_on_copy,omitempty"`
}

func (s *Server) routingStatus() *routingStatusDTO {
	rr := s.readRouting
	if rr.MaxCopyAge <= 0 {
		return &routingStatusDTO{}
	}
	return &routingStatusDTO{
		Enabled:       true,
		MaxCopyAge:    rr.MaxCopyAge.String(),
		CostThreshold: rr.CostThreshold,
		ScanRows:      rr.ScanRows,
		ReadOnly:      rr.ReadOnly,
		Since:         s.routing.since.UTC().Format(time.RFC3339),
		Servers:       s.routing.snapshot(),
	}
}

func (s *Server) flashbackStatus() flashbackStatusDTO {
	fb := &s.flashback
	fb.mu.Lock()
	listen, startup, path := fb.listen, fb.startup, fb.path
	manageable := !startup && fb.control != nil && fb.path != "" && !fb.saved.readOnly && fb.loadErr == ""
	saved, lastErr := fb.saved, fb.lastErr
	fb.mu.Unlock()

	dto := flashbackStatusDTO{CanManage: manageable, Error: lastErr}
	if _, fp, err := s.PortCertificate(); err == nil {
		dto.TLSFingerprint = fp
	}
	if !startup {
		dto.SettingsFile = path
		dto.HasPassword, dto.PasswordCreatedAt = saved.Password != "", saved.PasswordCreatedAt
		// The file's own word, as flashbackManageable reads it: the router
		// follows the file, not what this process remembers of it.
		dto.RoutingOn = saved.Routing
		dto.MonitorUser, dto.HasMonitorPassword = saved.MonitorUser, saved.MonitorPassword != ""
		if path != "" {
			if f, err := LoadFlashbackFile(path); err == nil {
				dto.RoutingOn = f.Routing
				dto.MonitorUser, dto.HasMonitorPassword = f.MonitorUser, f.MonitorPassword != ""
				if f.MonitorUser != "" && f.MonitorPassword != "" {
					dto.MonitorError = s.monitorProblem(f.MonitorUser, f.MonitorPassword)
				}
			}
		}
		if saved.Enabled {
			dto.Notice = s.flashbackNotice
		}
	}
	if manageable {
		dto.SuggestedListen = saved.Listen
		if dto.SuggestedListen == "" {
			dto.SuggestedListen = defaultFlashbackListen(s.listen)
		}
	}
	if listen == "" {
		return dto
	}
	dto.Enabled, dto.Listen, dto.Routing = true, listen, s.routingStatus()
	dto.Source = "saved"
	if startup {
		dto.Source = "startup"
	}
	// A value net.Listen would have refused (no port) cannot reach here:
	// a bind failure aborts startup or refuses the save. Report the raw
	// address alone rather than guess a split.
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return dto
	}
	dto.Port = port
	switch host {
	case "", "0.0.0.0", "::":
		// Wildcard bind: no single host to name.
	default:
		dto.Host = host
	}
	return dto
}

// sqlPortOn says whether the port for SQL clients is set to on: its address
// was given where DBTrail is started, or its saved setting says on. It is
// the setting, not whether the port answers: a port saved as on that could
// not be opened is still "on" here, and GET /api/flashback says why it does
// not answer. Nil when this console cannot say: it runs no port (serve), or
// the settings file could not be read.
func (s *Server) sqlPortOn() *bool {
	fb := &s.flashback
	fb.mu.Lock()
	defer fb.mu.Unlock()
	var on bool
	switch {
	case fb.startup:
		on = fb.listen != ""
	case fb.control == nil || fb.path == "" || fb.loadErr != "":
		return nil
	default:
		on = fb.saved.Enabled
	}
	return &on
}

// handleFlashbackGet reports the time-travel port's state and address, never
// a password that authenticates it. Behind tokenMiddleware like every /api
// route; classified settings:read (it is daemon configuration, not row data).
func (s *Server) handleFlashbackGet(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.flashbackStatus())
}

// handleFlashbackCert serves GET /api/flashback/cert: the certificate DBTrail
// made for the MySQL port, as PEM, for a client to check the port against
// (--ssl-mode=VERIFY_CA --ssl-ca=<this file>). It is public; its key is not
// served. 404 when none was made (an older capture process, or a folder it
// could not write).
func (s *Server) handleFlashbackCert(w http.ResponseWriter, r *http.Request) {
	data, fp, err := s.PortCertificate()
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "DBTrail made no certificate for the MySQL port here: the router serves one it makes up at start, which no client can check, unless it is given one (--tls-cert)")
		return
	}
	w.Header().Set("Content-Type", "application/x-pem-file")
	w.Header().Set("X-Dbtrail-Fingerprint", fp)
	_, _ = w.Write(data)
}

// flashbackChangeDTO answers a change to the port: its new state and, in the
// one response that created it, the password.
type flashbackChangeDTO struct {
	flashbackStatusDTO
	Password string `json:"password,omitempty"`
}

// flashbackManageable says why this console cannot change the port, or
// returns the pieces a change needs. Callers hold flashback.mutate.
func (s *Server) flashbackManageable() (path string, control FlashbackController, saved FlashbackFile, listen string, refusal string) {
	// Named before the lock: the name reads the registry (#3611).
	port := s.sqlPortName()
	fb := &s.flashback
	fb.mu.Lock()
	defer fb.mu.Unlock()
	switch {
	case fb.startup:
		return "", nil, saved, "", port + "'s address was set where DBTrail is started, so it is changed there, not here"
	case fb.control == nil || fb.path == "":
		return "", nil, saved, "", "this console does not run " + port
	case fb.saved.readOnly:
		return "", nil, saved, "", ErrFlashbackFileReadOnly.Error()
	case fb.loadErr != "":
		return "", nil, saved, "", port + "'s settings file could not be read, so it is not changed: " + fb.loadErr + ". Fix or remove the file and restart DBTrail."
	}
	// The file is the setting, and the router follows it (#2341): every
	// change starts from what it holds NOW, not from what this process read
	// when it started. A change made from that old picture (routing alone, a
	// new password) would write the rest of that day back: a port turned off
	// in the file since would come back on, and so would forwarding. A file
	// that cannot be read now is not changed at all, for the same reason.
	f, err := LoadFlashbackFile(fb.path)
	if err != nil {
		return "", nil, saved, "", port + "'s settings file could not be read, so it is not changed: " + err.Error() + ". Fix or remove the file"
	}
	if f.readOnly {
		return "", nil, saved, "", ErrFlashbackFileReadOnly.Error()
	}
	saved = *f
	return fb.path, fb.control, saved, fb.listen, ""
}

// flashbackRefuseRestricted refuses a session with a data access policy: the
// port answers with every schema of every server and filters nothing, so the
// password it would hand over reads past that session's own redaction. Same
// posture as the MCP token.
func flashbackRefuseRestricted(w http.ResponseWriter, r *http.Request) bool {
	if pol := policyFrom(r.Context()); pol.DataRestricted() {
		recordProfileGateDeny(r, "flashback")
		writeJSONError(w, http.StatusForbidden,
			"the MySQL port cannot be changed from a session with a data access policy: the port reads every server without your session's redaction. Ask an operator without data restrictions.")
		return true
	}
	return false
}

// handleFlashbackPut turns the port on (at an address) or off, and read
// routing on or off ("routing", alone or with "enabled"). Read routing sends
// statements to each server's own MySQL with that server's forwarding
// account, so it is gated exactly like the port itself: settings:write, and
// never from a session with a data access policy. Turning it on
// for the first time also creates its password, returned once.
//
// Order matters on the way up: the port is bound BEFORE the setting is saved,
// so an address that cannot be opened is refused with nothing changed, and a
// setting that cannot be saved closes the port again rather than leaving one
// open that a restart would silently drop.
func (s *Server) handleFlashbackPut(w http.ResponseWriter, r *http.Request) {
	if flashbackRefuseRestricted(w, r) {
		return
	}
	var req struct {
		Enabled *bool  `json:"enabled"`
		Listen  string `json:"listen"`
		Routing *bool  `json:"routing"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if req.Enabled == nil && req.Routing == nil {
		writeJSONError(w, http.StatusBadRequest, `"enabled" or "routing" is required: "enabled" true to turn the port on, false to turn it off; "routing" true to turn Engine Routing on, false to turn it off`)
		return
	}
	fb := &s.flashback
	fb.mutate.Lock()
	defer fb.mutate.Unlock()
	path, control, saved, was, refusal := s.flashbackManageable()
	if refusal != "" {
		writeJSONError(w, http.StatusConflict, refusal)
		return
	}
	next := saved
	if req.Routing != nil {
		next.Routing, next.RoutingNotChosen = *req.Routing, false
	} else if req.Enabled != nil && *req.Enabled && !saved.routingChosen() {
		// The port is turned on for the first time and nobody chose
		// whether Engine Routing is on: it starts on (#2686). A choice that
		// was made keeps what it says, off included.
		next.Routing = true
	}
	if req.Enabled == nil {
		// Read routing alone: the port stays as it is, on or off, and the
		// router picks the change up from the file. Saved while the port is
		// off too, so it is in force from the moment the port is turned on.
		if err := saveFlashbackFile(path, &next); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.publishSaved(next)
		slog.Info("console: Engine Routing on "+s.sqlPortName()+" changed from the web interface", "routing", next.Routing)
		writeJSON(w, http.StatusOK, flashbackChangeDTO{flashbackStatusDTO: s.flashbackStatus()})
		return
	}
	next.Enabled = *req.Enabled
	// On or off, somebody chose now, and Engine Routing is from here on what
	// this file says: turning the port off and on again does not turn Engine
	// Routing on.
	next.PortNotChosen, next.RoutingNotChosen = false, false

	if !next.Enabled {
		if err := saveFlashbackFile(path, &next); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		// Closing cannot fail; the address is read back all the same, so the
		// status never names a port on trust.
		_ = control.Apply("")
		fb.mu.Lock()
		fb.saved, fb.listen, fb.lastErr = next, control.Listening(), ""
		fb.mu.Unlock()
		slog.Info("console: " + s.sqlPortName() + " turned off from the web interface")
		writeJSON(w, http.StatusOK, flashbackChangeDTO{flashbackStatusDTO: s.flashbackStatus()})
		return
	}

	addr := req.Listen
	if addr == "" {
		addr = saved.Listen
	}
	if addr == "" {
		addr = defaultFlashbackListen(s.listen)
	}
	listen, err := NormalizeFlashbackListen(addr, s.listen)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	next.Listen = listen
	created := ""
	if next.Password == "" {
		if created, err = newFlashbackPassword(); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		next.Password, next.PasswordCreatedAt = created, time.Now().UTC().Format(time.RFC3339)
	}
	// The password is in place before the port accepts its first handshake.
	s.publishSaved(next)
	// restore puts the saved setting back and takes the port's address from
	// the controller, not from what was asked: a move that was refused can
	// have cost the old address too (same port number, taken in between).
	restore := func() {
		now := control.Listening()
		fb.mu.Lock()
		fb.saved, fb.listen = saved, now
		if now != was {
			fb.lastErr = "the port was on " + was + " and could not be put back there"
		}
		fb.mu.Unlock()
	}
	if err := control.Apply(listen); err != nil {
		restore()
		writeJSONError(w, http.StatusConflict, "the port could not be opened on "+listen+": "+err.Error())
		return
	}
	if err := saveFlashbackFile(path, &next); err != nil {
		// Back to where it was; if that address is gone, closed. Never left
		// open on an address neither the file nor the status names.
		if rerr := control.Apply(was); rerr != nil {
			slog.Warn("console: "+s.sqlPortName()+" could not be put back after a failed save; it is closed", append(s.sqlPortWhereAttrs(was), "error", rerr)...)
			_ = control.Apply("")
		}
		restore()
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	fb.mu.Lock()
	fb.listen, fb.lastErr = listen, ""
	fb.mu.Unlock()
	slog.Info("console: "+s.sqlPortName()+" turned on from the web interface", append(s.sqlPortWhereAttrs(listen), "password_created", created != "")...)
	writeJSON(w, http.StatusOK, flashbackChangeDTO{flashbackStatusDTO: s.flashbackStatus(), Password: created})
}

// registrationPortFailedMessage is why the port was left off, as the
// registration token is told it when the reason carries an error's text
// (portOnForNewServer); the reason itself is in the log.
const registrationPortFailedMessage = "DBTrail could not turn it on from here; the reason is in the DBTrail service's log"

// registrationPortChosenOffMessage is why the port was left off, as the
// registration token is told it, when its settings file says it was turned
// off (or is from before that choice was written down).
const registrationPortChosenOffMessage = "it was turned off before, or its settings file is from before DBTrail wrote that choice down, so it is left off; the DBTrail service's log says how to turn it on"

// newServerPortDTO is what adding a server says about the MySQL port
// (#2686): its state, whether this request turned it on, and, only then,
// the password that was made for it. NotTurnedOn is why a port with nothing
// saved about it was left off.
type newServerPortDTO struct {
	flashbackStatusDTO
	TurnedOn    bool   `json:"turned_on"`
	Password    string `json:"password,omitempty"`
	NotTurnedOn string `json:"not_turned_on,omitempty"`
}

// portOnForNewServer turns the MySQL port on, with Engine Routing on, when the
// FIRST server was just added (first: DBTrail had no server before it, in the
// registry or given on the command line) and NOBODY chose whether the port is
// on or off (#2686): the step that used to be `port on` and `port routing on`.
//
// "Nobody chose" is not "no settings file". The file is also written by saves
// that say nothing about on or off: the monitor login, a password made ahead,
// Engine Routing alone. After one of those the first server still turns the
// port on, and what was saved is kept: the monitor login, the password (none
// is made, and none is in the answer: HasPassword says it has one), Engine
// Routing if it was chosen. FlashbackFile.portChosen is the test.
//
// Everything else is left as it is. A choice that was made is the operator's,
// off included, so a port turned off stays off however many servers are
// added; so does one in a file from before the choice was written down, which
// cannot say whether it was made. An installation that already had servers
// and never turned the port on keeps it off when it adds another one after an
// upgrade: the port opens only where nobody could have been relying on it
// being closed. A password made here is returned in this one answer.
//
// It never fails the request that added the server: what stopped it is in
// NotTurnedOn, and the server stays added.
//
// A session that may not change the port by its own routes turns nothing on
// here either: one without settings:write, and one with a data access policy
// (the port reads every server without that session's redaction,
// flashbackRefuseRestricted). One without settings:read, which GET
// /api/flashback asks for, is told whether the port is on and nothing more.
//
// The registration token (registration_token.go) is the one exception to
// the settings:write rule, and only that rule: a program that adds the first
// database of a cluster's DBTrail turns the port on as a person's first
// server does, so the connection line its users are shown answers. It is
// never given the password. It holds no settings:read, so it is told whether
// the port is on and whether this request turned it on, nothing more; a
// password made here is in the settings file and shown to nobody, and the
// log line says so and what an operator does next. The data access policy
// gate still stands for it (its policy has none).
func (s *Server) portOnForNewServer(r *http.Request, first bool) *newServerPortDTO {
	fb := &s.flashback
	fb.mutate.Lock()
	defer fb.mutate.Unlock()
	pol := policyFrom(r.Context())
	registration := authKindFrom(r.Context()) == authKindRegistration
	// answer is the port as it is now, with why it was not turned on.
	answer := func(why string) *newServerPortDTO {
		st := s.flashbackStatus()
		out := &newServerPortDTO{flashbackStatusDTO: st}
		if !st.Enabled {
			out.NotTurnedOn = why
		}
		if !pol.Allows(ext.PermSettingsRead) {
			out.flashbackStatusDTO = flashbackStatusDTO{Enabled: st.Enabled}
		}
		return out
	}
	// The program that holds the registration token does not show the port
	// to anyone, so for it the log is the only place an operator learns the
	// port was left off: every way it is left off logs one line (leftOff),
	// and a person's path, who sees the answer, logs as before.
	leftOff := func(why, next string) {
		if !registration {
			return
		}
		added := "a server"
		if first {
			added = "the first server"
		}
		slog.Warn("console: the registration token added "+added+" and "+s.sqlPortName()+" is off and was left off: "+strings.TrimRight(why, ".")+". "+next, "actor", registrationTokenActor)
	}
	// failed is answer for a reason that can carry an error's own text, with
	// a path of this machine in it. The registration token is given a fixed
	// sentence and the reason goes to the log, as with its other failures
	// (registrationSaveFailedMessage). next is what an operator does then.
	failed := func(why, next string) *newServerPortDTO {
		if !registration {
			return answer(why)
		}
		leftOff(why, next)
		return answer(registrationPortFailedMessage)
	}
	path, control, saved, _, refusal := s.flashbackManageable()
	if refusal != "" {
		return failed(refusal, "When that is resolved, turn it on:  dbtrail port on")
	}
	if saved.portChosen() {
		why := ""
		if registration && !saved.Enabled {
			why = registrationPortChosenOffMessage
			leftOff("it was turned off before, or its settings file is from before DBTrail wrote that choice down, and a choice is left as it is", "Turn it on:  dbtrail port on")
		}
		return answer(why)
	}
	if !first {
		leftOff("DBTrail already had servers when this one was added, and the port turns on by itself only with the first", "Turn it on:  dbtrail port on")
		return answer("DBTrail already had servers when this one was added, and the port turns on by itself only with the first. Turn it on:  dbtrail port on")
	}
	// The port's own routes need settings:write and refuse a session with a
	// data access policy. Adding a server needs servers:write only, so the
	// same two gates stand here, before anything is saved, opened or made:
	// without them this would hand the port's password, which reads every
	// server, to a session that may not change the port. The registration
	// token passes the first gate and is never handed the password (below).
	if !registration && !pol.Allows(ext.PermSettingsWrite) {
		return answer("this session may add servers and may not change settings, which turning the port on needs. Someone who may turns it on")
	}
	if pol.DataRestricted() {
		return answer("this session has a data access policy, and the port reads every server without it. An operator without data restrictions turns it on")
	}
	next := saved
	next.Enabled = true
	if !saved.routingChosen() {
		next.Routing = true
	}
	next.PortNotChosen, next.RoutingNotChosen = false, false
	if next.Listen == "" {
		next.Listen = defaultFlashbackListen(s.listen)
	}
	created := ""
	if next.Password == "" {
		pw, err := newFlashbackPassword()
		if err != nil {
			return failed("its password could not be made: "+err.Error(), "Fix the cause, then turn it on:  dbtrail port on. No later server turns it on by itself")
		}
		created = pw
		next.Password, next.PasswordCreatedAt = pw, time.Now().UTC().Format(time.RFC3339)
	}
	if err := saveFlashbackFile(path, &next); err != nil {
		return failed("its setting could not be saved: "+err.Error(), "Fix the cause, then turn it on:  dbtrail port on. No later server turns it on by itself")
	}
	_ = control.Apply(next.Listen)
	fb.mu.Lock()
	fb.saved, fb.listen, fb.lastErr = next, control.Listening(), ""
	fb.mu.Unlock()
	if registration {
		// The token is told that the port is on and that this turned it on.
		// The password, made here or ahead, is never in its answer.
		attrs := append(s.sqlPortWhereAttrs(next.Listen), "routing", next.Routing, "password_created", created != "", "actor", registrationTokenActor)
		if created != "" {
			slog.Info("console: "+s.sqlPortName()+" was turned on as the registration token added the first server. The password made for it was shown to nobody: on the Helm charts, connect with the Secret's port-password, which the port takes too; otherwise `dbtrail port new-password` replaces it and prints the new one", attrs...)
		} else {
			slog.Info("console: "+s.sqlPortName()+" was turned on as the registration token added the first server, with the password made before it", attrs...)
		}
		return &newServerPortDTO{flashbackStatusDTO: flashbackStatusDTO{Enabled: s.flashbackStatus().Enabled}, TurnedOn: true}
	}
	slog.Info("console: "+s.sqlPortName()+" was turned on as the first server was added",
		append(s.sqlPortWhereAttrs(next.Listen), "routing", next.Routing, "password_created", created != "")...)
	return &newServerPortDTO{flashbackStatusDTO: s.flashbackStatus(), TurnedOn: true, Password: created}
}

// EnsureFlashbackOn saves the port as on when NO setting was ever saved,
// creating its password, and reports whether it did. For an installation
// that used to open the port from where DBTrail is started
// (--flashback-listen) and upgrades to one whose port is served by the
// router, which follows this setting (#2341): the port that was always on
// stays on. Nothing is bound here.
//
// Once only. A setting that exists is the operator's, on or off: a port
// turned off in the web interface must not come back on at the next start
// because the old startup setting is still there. on reports what the
// saved setting says after the call.
//
// "Exists" is the file here, on purpose, where portOnForNewServer asks
// whether on or off was chosen. While the startup setting is given this runs
// at every start, before any route can save, and the versions that opened
// the port from it refused every save to this file. So a file that some
// other save made is from a time the setting was not given: an installation
// whose port was not always on, which is not the one this is for.
func (s *Server) EnsureFlashbackOn() (changed, on bool, err error) {
	fb := &s.flashback
	fb.mutate.Lock()
	defer fb.mutate.Unlock()
	path, control, saved, _, refusal := s.flashbackManageable()
	if refusal != "" {
		return false, false, errors.New(refusal)
	}
	if _, statErr := os.Stat(path); statErr == nil {
		return false, saved.Enabled, nil
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return false, false, statErr
	}
	next := saved
	next.Enabled = true
	next.PortNotChosen, next.RoutingNotChosen = false, false
	if next.Listen == "" {
		next.Listen = defaultFlashbackListen(s.listen)
	}
	if next.Password == "" {
		pw, err := newFlashbackPassword()
		if err != nil {
			return false, false, err
		}
		next.Password, next.PasswordCreatedAt = pw, time.Now().UTC().Format(time.RFC3339)
	}
	if err := saveFlashbackFile(path, &next); err != nil {
		return false, false, err
	}
	_ = control.Apply(next.Listen)
	fb.mu.Lock()
	fb.saved, fb.listen, fb.lastErr = next, control.Listening(), ""
	fb.mu.Unlock()
	slog.Info("console: the MySQL port was saved as on, as the startup setting that used to open it asked")
	return true, true, nil
}

// handleFlashbackPassword replaces the port's password and returns the new
// one, once. Connections already open stay open; the next handshake needs the
// new password.
func (s *Server) handleFlashbackPassword(w http.ResponseWriter, r *http.Request) {
	if flashbackRefuseRestricted(w, r) {
		return
	}
	fb := &s.flashback
	fb.mutate.Lock()
	defer fb.mutate.Unlock()
	path, _, saved, _, refusal := s.flashbackManageable()
	if refusal != "" {
		writeJSONError(w, http.StatusConflict, refusal)
		return
	}
	pw, err := newFlashbackPassword()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	next := saved
	next.Password, next.PasswordCreatedAt = pw, time.Now().UTC().Format(time.RFC3339)
	if err := saveFlashbackFile(path, &next); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrFlashbackFileReadOnly) {
			status = http.StatusConflict
		}
		writeJSONError(w, status, err.Error())
		return
	}
	s.publishSaved(next)
	slog.Info("console: " + s.sqlPortName() + " password replaced from the web interface")
	writeJSON(w, http.StatusOK, flashbackChangeDTO{flashbackStatusDTO: s.flashbackStatus(), Password: pw})
}
