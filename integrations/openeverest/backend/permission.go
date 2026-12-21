package main

// Whether the user may turn DBTrail on for an instance: OpenEverest's own
// permission to update it. Reading its connection details is a read, and
// turning DBTrail on is not: it makes DBTrail store an account's password and
// record the database's changes.
//
// GET /v1/permissions of the Everest API answers with the calling token's own
// rules, those of its groups and roles included, and changes nothing. The
// plugin matches them the way OpenEverest does (data/rbac/model.conf,
// v2.0.0-alpha.1): each part of a rule is a pattern of the doublestar library,
// and there are no deny rules.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"slices"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
)

// permissions is the Everest API's UserPermissions.
type permissions struct {
	// Enabled is false when OpenEverest runs without RBAC: then every user
	// may do everything there. A pointer, so an answer without it is not
	// taken for that.
	Enabled *bool `json:"enabled"`
	// Permissions are [subject, resource, action, object].
	Permissions [][]string `json:"permissions"`
}

// readable reports whether every rule has the four fields. One that does not
// is of a version this plugin does not know (a deny, for one), so none counts.
func (p permissions) readable() bool {
	return !slices.ContainsFunc(p.Permissions, func(r []string) bool { return len(r) != 4 })
}

// allow reports whether the rules, readable ones, let their user do action on
// the instance.
func (p permissions) allow(action string, ref instanceRef) bool {
	object := ref.k8sCluster + "/" + ref.namespace + "/" + ref.name
	covers := func(pattern, name string) bool {
		ok, err := doublestar.Match(pattern, name)
		return err == nil && ok
	}
	for _, r := range p.Permissions {
		if covers(r[1], "instances") && covers(r[2], action) && covers(r[3], object) {
			return true
		}
	}
	return false
}

// notAllowedText is the refusal of a user without the permission.
const notAllowedText = "turning on DBTrail needs the permission to update this database in OpenEverest (action update on instances), and you do not have it"

// mayTurnOn returns nil when OpenEverest lets the token's user update the
// instance, and otherwise a *statusError. An answer that did not come or
// cannot be read is a refusal.
func (s *server) mayTurnOn(ctx context.Context, token string, ref instanceRef) error {
	var p permissions
	if err := s.everest.get(ctx, token, s.everest.baseURL+"/v1/permissions", "the list of your permissions", &p); err != nil {
		return wrapStatus(err, "whether you may turn on DBTrail for this database could not be checked: ", "")
	}
	switch {
	case p.Enabled == nil, !p.readable():
		log.Printf("everest API, permissions: the answer does not say whether they are enforced, or has a rule without the four fields")
		return badGateway("whether you may turn on DBTrail for this database could not be checked: the OpenEverest API sent a list of permissions the plugin cannot read")
	case !*p.Enabled, p.allow("update", ref):
		return nil
	}
	return &statusError{status: http.StatusForbidden, message: notAllowedText}
}

// tokenSubject is the user a token names (its sub claim), for the log. The
// plugin does not verify the signature: call it only with a token the Everest
// API has just accepted.
func tokenSubject(token string) string {
	const unknown = "a user the token does not name"
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return unknown
	}
	var claims struct {
		Subject string `json:"sub"`
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err == nil {
		err = json.Unmarshal(b, &claims)
	}
	if err != nil || claims.Subject == "" {
		return unknown
	}
	return cutText(claims.Subject, 200)
}

// refusalText is an error's message for the status answer.
func refusalText(err error) string {
	var se *statusError
	if errors.As(err, &se) {
		return se.message
	}
	return "whether you may turn on DBTrail for this database could not be checked"
}
