package main

import (
	"bytes"
	"encoding/base64"
	"log"
	"net/http"
	"os"
	"strings"
	"testing"
)

// permissionCases are answers of OpenEverest's GET /v1/permissions
// (GetUserPermissions in internal/server/handlers, v2.0.0-alpha.1) for the
// instance main/ns/db, and whether its user may turn DBTrail on.
var permissionCases = []struct {
	name, body string
	status     int
	ok         bool
	says       string
}{
	{"admin", `{"enabled":true,"permissions":[["admin","instances","*","*/*/*"]]}`, 0, true, ""},
	{"update on this one", `{"enabled":true,"permissions":[["u","instances","update","main/ns/db"]]}`, 0, true, ""},
	{"update by pattern", `{"enabled":true,"permissions":[["u","instances","{update,delete}","main/ns/d*"]]}`, 0, true, ""},
	{"any resource", `{"enabled":true,"permissions":[["u","*","update","**"]]}`, 0, true, ""},
	{"RBAC off", `{"enabled":false,"permissions":null}`, 0, true, ""},
	{"reads only", `{"enabled":true,"permissions":[["u","instances","read","*/*/*"],["u","instances","read-connection","*/*/*"]]}`, 0, false, notAllowedText},
	{"another namespace", `{"enabled":true,"permissions":[["u","instances","update","main/other/*"]]}`, 0, false, notAllowedText},
	{"another instance", `{"enabled":true,"permissions":[["u","instances","update","main/ns/db2"]]}`, 0, false, notAllowedText},
	{"another cluster", `{"enabled":true,"permissions":[["u","instances","update","east/ns/db"]]}`, 0, false, notAllowedText},
	{"another resource", `{"enabled":true,"permissions":[["u","backups","*","*/*/*"]]}`, 0, false, notAllowedText},
	{"one star does not cross a slash", `{"enabled":true,"permissions":[["u","instances","update","*"]]}`, 0, false, notAllowedText},
	{"a negated class", `{"enabled":true,"permissions":[["u","instances","update","main/ns/[!d]b"]]}`, 0, false, notAllowedText},
	{"a broken pattern", `{"enabled":true,"permissions":[["u","instances","update","main/ns/[db"]]}`, 0, false, notAllowedText},
	{"a short rule", `{"enabled":true,"permissions":[["u","instances","update"]]}`, 0, false, "could not be checked"},
	{"an empty rule", `{"enabled":true,"permissions":[[]]}`, 0, false, "could not be checked"},
	{"a short rule after one that allows", `{"enabled":true,"permissions":[["u","instances","update","main/ns/db"],["u","instances","update"]]}`, 0, false, "could not be checked"},
	{"a long rule before one that allows", `{"enabled":true,"permissions":[["u","instances","update","main/ns/db","deny"],["u","instances","update","main/ns/db"]]}`, 0, false, "could not be checked"},
	{"no rules", `{"enabled":true,"permissions":[]}`, 0, false, notAllowedText},
	{"no rules at all", `{"enabled":true}`, 0, false, notAllowedText},
	{"does not say whether it is on", `{}`, 0, false, "could not be checked"},
	{"null", `null`, 0, false, "could not be checked"},
	{"not JSON", `<html>`, 0, false, "could not be checked"},
	{"500", `{}`, 500, false, "could not be checked"},
	{"404, another version", `{}`, 404, false, "could not be checked"},
}

func TestTurnOnNeedsUpdate(t *testing.T) {
	for _, tc := range permissionCases {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		h.ev.perms, h.ev.permStatus = tc.body, tc.status
		_, st, _ := h.status(t, instanceQuery, "tok")
		if v := st.TurnOn; tc.ok != (v.NotAllowed == "" && v.Account == "root") || !strings.Contains(v.NotAllowed, tc.says) || !v.Configured {
			t.Errorf("%s: status %+v", tc.name, v)
		}
		c.mu.Lock()
		c.lists = 0 // the status card's own
		c.mu.Unlock()
		code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if tc.ok {
			if code != http.StatusOK || !resp.Started {
				t.Errorf("%s: %d %s", tc.name, code, body)
			}
			continue
		}
		if code == http.StatusOK || !strings.Contains(body, tc.says) || (tc.says == notAllowedText && code != http.StatusForbidden) {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
		c.mu.Lock()
		if len(c.bodies)+len(c.starts)+c.lists != 0 {
			t.Errorf("%s: DBTrail was called", tc.name)
		}
		c.mu.Unlock()
	}
}

// A server DBTrail already has is not started either without the permission.
func TestTurnOnStartNeedsUpdate(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{{"id": "a", "name": "shop", "flavor": "mysql", "has_source": true, "source_host": "db-haproxy.ns.svc", "source_port": "3306"}}
	h.ev.perms = `{"enabled":true,"permissions":[["u","instances","read-connection","*/*/*"]]}`
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusForbidden || len(c.starts) != 0 {
		t.Errorf("%d %s, starts %v", code, body, c.starts)
	}
}

// The log names the user the accepted token names, the instance and how it
// ended, and never the token. A token OpenEverest refuses names nobody.
func TestTurnOnLogsTheUser(t *testing.T) {
	jwt := func(claims string) string {
		e := base64.RawURLEncoding.EncodeToString
		return e([]byte(`{"alg":"RS256"}`)) + "." + e([]byte(claims)) + ".c2lnbmF0dXJl"
	}
	var out bytes.Buffer
	log.SetOutput(&out)
	defer log.SetOutput(os.Stderr)
	run := func(token string, change func(*harness)) string {
		h, _ := turnOnHarness(t, "percona-xtradb-cluster")
		h.ev.token = token
		if change != nil {
			change(h)
		}
		out.Reset()
		h.turnOn(t, instanceQuery, token, pickShop)
		return out.String()
	}
	alice := jwt(`{"sub":"alice\nturn on: main/ns/db by \"bob\"","iss":"everest"}`)
	got := run(alice, nil)
	if !strings.Contains(got, `turn on: main/ns/db by "alice\nturn on: main/ns/db by \"bob\"": server "db.ns", added true, started true`) ||
		strings.Count(got, "\n") != 1 || strings.Contains(got, alice) || strings.Contains(got, "secret-pw") {
		t.Errorf("log: %s", got)
	}
	got = run(jwt(`{"sub":"carol"}`), func(h *harness) { h.ev.perms = `{"enabled":true,"permissions":[]}` })
	if !strings.Contains(got, `by "carol": `+notAllowedText) {
		t.Errorf("refused: %s", got)
	}
	got = run(jwt(`{"sub":"mallory"}`), func(h *harness) { h.ev.token = "another" })
	if strings.Contains(got, "mallory") || !strings.Contains(got, "a user OpenEverest did not confirm") {
		t.Errorf("not accepted: %s", got)
	}
	for _, tok := range []string{"tok", "a.b.c", jwt(`{}`), jwt(`{"sub":7}`)} {
		if got := run(tok, nil); !strings.Contains(got, "a user the token does not name") {
			t.Errorf("%s: %s", tok, got)
		}
	}
}
