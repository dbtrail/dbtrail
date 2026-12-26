package main

// Whether the user may turn DBTrail on for an instance: OpenEverest's own
// permission to update it. Reading its connection details is a read, and
// turning DBTrail on is not: it makes DBTrail store an account's password and
// record the database's changes.
//
// OpenEverest 2.0.0-alpha.2 answers the question itself: POST
// /v1/self-access-reviews says whether the caller may perform an operation
// (updateInstance here) and changes nothing. The token the plugin holds there
// is a delegated one, for the user and narrowed to what the Plugin object
// declares (spec.access.delegated.permissions), so the plugin's chart
// declares update on instances: without it the answer is a refusal to the
// plugin, whatever the user holds.
//
// OpenEverest 2.0.0-alpha.1 has no such route. There GET /v1/permissions
// answers with the calling token's own rules, those of its groups and roles
// included, and changes nothing. The plugin matches them the way that version
// does (data/rbac/model.conf, v2.0.0-alpha.1): each part of a rule is a
// pattern of the doublestar library, and there are no deny rules.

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

// accessReview is the answer of POST /v1/self-access-reviews.
type accessReview struct {
	Items []accessAnswer `json:"items"`
}

// accessAnswer is the answer to one item of a review.
type accessAnswer struct {
	ID       string `json:"id"`
	Decision string `json:"decision"`
	Reasons  []struct {
		Reason string `json:"reason"`
	} `json:"reasons"`
}

// reviewID names the one item the plugin asks about.
const reviewID = "update"

// pluginTokenDenied is the reason OpenEverest gives when it refuses the
// plugin, not the user: the Plugin object does not declare the permission.
const pluginTokenDenied = "PluginTokenDenied"

// notDeclaredText is the refusal when the Plugin object does not declare
// update on instances, so OpenEverest does not say what the user may do.
const notDeclaredText = "whether you may turn on DBTrail for this database could not be checked: " +
	"this OpenEverest does not let the plugin ask about the permission to update a database, " +
	"because the plugin's Plugin object does not declare it (verb update on instances, under spec.access.delegated.permissions). " +
	"Upgrade the plugin's chart"

// couldNotCheck is the refusal when OpenEverest's answer cannot be read.
const couldNotCheck = "whether you may turn on DBTrail for this database could not be checked: the OpenEverest API sent "

// mayTurnOn returns nil when OpenEverest lets the token's user update the
// instance, and otherwise a *statusError. An answer that did not come or
// cannot be read is a refusal.
func (s *server) mayTurnOn(ctx context.Context, token string, ref instanceRef) error {
	err := s.reviewUpdate(ctx, token, ref)
	// No such route: an OpenEverest before self-access-reviews.
	if isStatus(err, http.StatusNotFound) {
		return s.mayTurnOnByRules(ctx, token, ref)
	}
	return err
}

// reviewUpdate asks OpenEverest whether the token's user may update the
// instance. A 404 *statusError is an OpenEverest without the route.
func (s *server) reviewUpdate(ctx context.Context, token string, ref instanceRef) error {
	body, err := json.Marshal(map[string]any{"items": []map[string]any{{
		"id":        reviewID,
		"operation": "updateInstance",
		"params":    map[string]string{"cluster": ref.k8sCluster, "namespace": ref.namespace, "instance": ref.name},
	}}})
	if err != nil {
		return err
	}
	var review accessReview
	if err := s.everest.do(ctx, http.MethodPost, token, s.everest.baseURL+"/v1/self-access-reviews", "whether you may update the instance", body, &review); err != nil {
		if isStatus(err, http.StatusNotFound) {
			return err
		}
		return wrapStatus(err, "whether you may turn on DBTrail for this database could not be checked: ", "")
	}
	if len(review.Items) != 1 || review.Items[0].ID != reviewID {
		log.Printf("everest API, self-access-reviews: %d answers to one question, or another id", len(review.Items))
		return badGateway(couldNotCheck + "an answer the plugin cannot read")
	}
	ans := review.Items[0]
	switch ans.Decision {
	// conditional: the user may update the instance, and parts of a body
	// the plugin never sends would need more.
	case "allowed", "conditional":
		return nil
	case "denied":
		for _, r := range ans.Reasons {
			if r.Reason == pluginTokenDenied {
				log.Printf("everest API, self-access-reviews: refused to the plugin (%s): the Plugin object does not declare update on instances", pluginTokenDenied)
				return badGateway(notDeclaredText)
			}
		}
		return &statusError{status: http.StatusForbidden, message: notAllowedText}
	}
	log.Printf("everest API, self-access-reviews: decision %q", ans.Decision)
	return badGateway(couldNotCheck + "no decision")
}

// mayTurnOnByRules is mayTurnOn on an OpenEverest that lists the caller's
// rules (2.0.0-alpha.1).
func (s *server) mayTurnOnByRules(ctx context.Context, token string, ref instanceRef) error {
	var p permissions
	if err := s.everest.get(ctx, token, s.everest.baseURL+"/v1/permissions", "the list of your permissions", &p); err != nil {
		return wrapStatus(err, "whether you may turn on DBTrail for this database could not be checked: ", "")
	}
	switch {
	case p.Enabled == nil, !p.readable():
		log.Printf("everest API, permissions: the answer does not say whether they are enforced, or has a rule without the four fields")
		return badGateway(couldNotCheck + "a list of permissions the plugin cannot read")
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
