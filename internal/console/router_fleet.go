package console

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Several routers behind one port (#3585, design section 5). The port can be
// served by more than one router process: each keeps its own counts, so the
// web interface asks every one and adds them up. The operator gives the
// routers as a list of addresses (comma-separated), or as one address that
// starts with dns+, whose name is looked up at every read and every address
// it resolves to is asked: a Kubernetes headless Service, whose name resolves
// to one address per pod.
//
// One address without dns+ is today's case and stays byte for byte what it
// was (routerView and pgRouterView take the old path for it): only a list or
// a dns+ address gets the per-router list and the sums.
//
// Concurrency: one read starts one goroutine per router; each writes only its
// own element of a slice made before they start, and the reader looks at the
// slice only after wg.Wait. Nothing is shared between them but the HTTP
// client, which is safe for that. No lock is needed or taken. The whole read
// (name lookups and every request) runs under one deadline,
// routerStatusTimeout, so ten slow routers cost about what one does.

// processInstance names this process to whoever reads its router status
// (#3585): random, made once at start. Two addresses that reach one router
// (a pod's IPv4 and IPv6 from a dual-stack headless Service, 127.0.0.1 and
// localhost) give the same instance, and the router is counted once. An
// address cannot tell that: it is text, and one router has many.
var processInstance = func() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return ""
	}
	return hex.EncodeToString(b)
}()

// ProcessInstance is this process's instance, for a router's status
// document; "" when no random bytes could be had, which a reader takes as
// an older router (told apart by its address only).
func ProcessInstance() string { return processInstance }

// routerDNSPrefix marks an address whose name is looked up at every read.
// Explicit on purpose: looking up every name would ask "localhost" twice
// (127.0.0.1 and ::1) when a router listens on both, and count it twice.
const routerDNSPrefix = "dns+"

// routerAddressLimit is the most routers one read asks. A name that resolves
// to more is cut, and the page says how many were not asked.
const routerAddressLimit = 64

// routerReadyzMaxBytes bounds the /readyz answer read.
const routerReadyzMaxBytes = 64 << 10

// routerReadyzReasonsMax and routerReadyzReasonMaxBytes bound what is kept of
// a /readyz refusal: its reasons are fixed sentences, a few of them.
const (
	routerReadyzReasonsMax     = 10
	routerReadyzReasonMaxBytes = 300
)

// ParseRouterURLs reads --router-url and --pg-router-url: one address, as
// ParseRouterURL reads it, or several separated by commas, each of which may
// start with dns+ (http only: the address asked is then an IP, which a
// certificate would not name). Empty entries (a doubled or trailing comma)
// are skipped, and an address given twice (the host compared without case,
// with or without /status) is kept once. The result is the resolved
// addresses joined by commas: one address resolves to exactly what
// ParseRouterURL makes of it. A refusal names an address by its position,
// never by what was typed, which may carry a password.
func ParseRouterURLs(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	parts := strings.Split(raw, ",")
	out := []string{}
	seen := map[string]bool{}
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		where := ""
		if len(parts) > 1 {
			where = fmt.Sprintf("address %d of the list: ", i+1)
		}
		dns := false
		if len(p) >= len(routerDNSPrefix) && strings.EqualFold(p[:len(routerDNSPrefix)], routerDNSPrefix) {
			dns, p = true, p[len(routerDNSPrefix):]
		}
		u, err := ParseRouterURL(p)
		if err != nil {
			return "", errors.New(where + err.Error())
		}
		if dns && !strings.HasPrefix(u, "http://") {
			return "", errors.New(where + "an address that starts with dns+ is asked over http only (each address its name resolves to is asked by its IP, which a certificate does not name), e.g. dns+http://dbtrail-port-routers:9091")
		}
		if dns {
			u = routerDNSPrefix + u
		}
		key := routerAddressKey(u)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, u)
	}
	if len(out) > routerAddressLimit {
		return "", fmt.Errorf("the list has %d addresses, and at most %d are asked", len(out), routerAddressLimit)
	}
	return strings.Join(out, ","), nil
}

// routerAddressKey is the form two addresses are compared in: the host
// without case (DNS names have none), the rest as resolved.
func routerAddressKey(u string) string {
	pu, err := url.Parse(strings.TrimPrefix(u, routerDNSPrefix))
	if err != nil {
		return u
	}
	pu.Host = strings.ToLower(pu.Host)
	pu.Scheme = strings.ToLower(pu.Scheme)
	if strings.HasPrefix(u, routerDNSPrefix) {
		return routerDNSPrefix + pu.String()
	}
	return pu.String()
}

// routerAddresses splits a list ParseRouterURLs made.
func routerAddresses(list string) []string {
	if list == "" {
		return nil
	}
	return strings.Split(list, ",")
}

// routerSingle says the list is today's case: one address, not dns+.
func routerSingle(list string) bool {
	return list != "" && !strings.Contains(list, ",") && !strings.HasPrefix(list, routerDNSPrefix)
}

// routerTarget is one router to ask, or one dns+ address that gave none.
type routerTarget struct {
	// URL is the status document's address asked; for a dns+ address that
	// resolved to nothing, the dns+ address itself.
	URL string
	// From is the dns+ address URL came from, "" for one given as is.
	From string
	// Err is why there is nothing to ask at URL (a name that resolves to no
	// address now, or that could not be looked up).
	Err string
}

// routerResolver looks a name up; net.DefaultResolver.LookupHost unless a
// test sets another.
type routerResolver func(ctx context.Context, host string) ([]string, error)

// expandRouters turns the list into the routers to ask now: a dns+ address
// becomes one target per address its name resolves to, in a stable order.
// The same router reached twice is asked once. Past routerAddressLimit the
// rest are not asked and counted in notAsked.
func expandRouters(ctx context.Context, resolve routerResolver, list string) (targets []routerTarget, notAsked int) {
	if resolve == nil {
		resolve = net.DefaultResolver.LookupHost
	}
	seen := map[string]bool{}
	add := func(t routerTarget) {
		key := t.URL
		if t.Err == "" {
			key = routerAddressKey(t.URL)
		}
		if seen[key] {
			return
		}
		seen[key] = true
		if len(targets) >= routerAddressLimit {
			notAsked++
			return
		}
		targets = append(targets, t)
	}
	for _, a := range routerAddresses(list) {
		if !strings.HasPrefix(a, routerDNSPrefix) {
			add(routerTarget{URL: a})
			continue
		}
		u, err := url.Parse(strings.TrimPrefix(a, routerDNSPrefix))
		if err != nil {
			add(routerTarget{URL: a, Err: "the address cannot be read"})
			continue
		}
		port := u.Port()
		if port == "" {
			port = "80"
		}
		ips, err := resolve(ctx, u.Hostname())
		if err != nil {
			why := err.Error()
			var de *net.DNSError
			if errors.As(err, &de) && de.IsNotFound {
				why = "no such name"
			}
			add(routerTarget{URL: a, Err: "its name could not be looked up: " + why})
			continue
		}
		if len(ips) == 0 {
			add(routerTarget{URL: a, Err: "its name resolves to no address now: no router is running behind it"})
			continue
		}
		ips = slices.Clone(ips)
		slices.Sort(ips)
		for _, ip := range slices.Compact(ips) {
			v := *u
			v.Host = net.JoinHostPort(ip, port)
			add(routerTarget{URL: v.String(), From: a})
		}
	}
	return targets, notAsked
}

// Router states on the page.
const (
	routerStateReady    = "ready"
	routerStateNotReady = "not_ready"
	// routerStateUnknown: it answered its numbers and has no /readyz (a
	// router older than readiness), or /readyz said nothing readable.
	routerStateUnknown = "unknown"
	// routerStateNoAnswer: no numbers from it, for the reason in Error.
	routerStateNoAnswer = "no_answer"
)

// routerRead is one router's answer.
type routerRead[T any] struct {
	target  routerTarget
	doc     *T
	err     error
	state   string
	reasons []string
	// readyWhy is why readiness is not known (state unknown).
	readyWhy string
	// alsoAt is the other addresses that reached this same router
	// (sameRouterReads).
	alsoAt []string
}

// routerFetch reads one router's document.
type routerFetch[T any] func(ctx context.Context, client *http.Client, addr string) (*T, error)

// readRouters asks every target at once, each for its document and its
// /readyz, and waits for all of them. See the concurrency note above.
func readRouters[T any](ctx context.Context, client *http.Client, targets []routerTarget, fetch routerFetch[T]) []routerRead[T] {
	reads := make([]routerRead[T], len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		reads[i].target = t
		if t.Err != "" {
			reads[i].err, reads[i].state = errors.New(t.Err), routerStateNoAnswer
			continue
		}
		wg.Add(1)
		go func(r *routerRead[T]) {
			defer wg.Done()
			var ready, why string
			var reasons []string
			done := make(chan struct{})
			go func() {
				defer close(done)
				ready, reasons, why = fetchRouterReadyz(ctx, client, r.target.URL)
			}()
			r.doc, r.err = fetch(ctx, client, r.target.URL)
			<-done
			if r.err != nil {
				r.state = routerStateNoAnswer
				return
			}
			r.state, r.reasons, r.readyWhy = ready, reasons, why
		}(&reads[i])
	}
	wg.Wait()
	return reads
}

// sameRouterReads keeps one read per router. Reads whose documents carry
// the same instance reached one router at several addresses: the first is
// kept and names the others in alsoAt, so the router is listed and added
// up once. A read with no instance (a router older than it, or no document)
// stays as it is: its address is all that tells it apart.
func sameRouterReads[T any](reads []routerRead[T], instance func(*T) string) []routerRead[T] {
	out := make([]routerRead[T], 0, len(reads))
	at := map[string]int{}
	for _, r := range reads {
		id := ""
		if r.err == nil && r.doc != nil {
			id = instance(r.doc)
		}
		if id != "" {
			if i, ok := at[id]; ok {
				out[i].alsoAt = append(out[i].alsoAt, r.target.URL)
				continue
			}
			at[id] = len(out)
		}
		out = append(out, r)
	}
	return out
}

// fetchRouterReadyz asks the router's /readyz, beside its /status: 200 is
// ready, 503 not ready with its reasons, anything else unknown, with why
// (a 404 is a router older than readiness; a timeout, another status or a
// connection that failed are said as such). Its reasons are fixed sentences
// with counts and ages (the router keeps names out of them); they are cut
// all the same, as an answer from another program could be anything.
func fetchRouterReadyz(ctx context.Context, client *http.Client, statusURL string) (string, []string, string) {
	addr := strings.TrimSuffix(statusURL, "/status") + "/readyz"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return routerStateUnknown, nil, "its /readyz cannot be asked"
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) && ue.Timeout() {
			return routerStateUnknown, nil, fmt.Sprintf("its /readyz gave no answer within %s", client.Timeout)
		}
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return routerStateUnknown, nil, fmt.Sprintf("its /readyz could not be reached: %v", err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return routerStateReady, nil, ""
	case http.StatusServiceUnavailable:
	case http.StatusNotFound:
		return routerStateUnknown, nil, "it has no /readyz: it is older than readiness"
	default:
		return routerStateUnknown, nil, fmt.Sprintf("its /readyz answered HTTP %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, routerReadyzMaxBytes))
	var doc struct {
		Reasons []string `json:"reasons"`
	}
	_ = json.Unmarshal(body, &doc)
	out := []string{}
	for _, r := range doc.Reasons {
		if len(out) == routerReadyzReasonsMax {
			break
		}
		if len(r) > routerReadyzReasonMaxBytes {
			r = strings.ToValidUTF8(r[:routerReadyzReasonMaxBytes], "") + "…"
		}
		out = append(out, r)
	}
	return routerStateNotReady, out, ""
}

// routerEntryDTO is one router in GET /api/router's and /api/pg-router's
// routers list.
type routerEntryDTO struct {
	// URL is the address asked; From the dns+ address it came from.
	URL  string `json:"url"`
	From string `json:"from,omitempty"`
	// State is ready, not_ready, unknown (it answered its numbers and does
	// not say whether it is ready) or no_answer.
	State string `json:"state"`
	// Error is why there are no numbers from it (State no_answer).
	Error string `json:"error,omitempty"`
	// Reasons is why it is not ready, as it says.
	Reasons []string `json:"reasons,omitempty"`
	// ReadyUnknown is why readiness is not known (State unknown).
	ReadyUnknown string `json:"ready_unknown,omitempty"`
	// AlsoAt is the other addresses that reached this same router (its
	// status gave the same instance): it is listed and added up once.
	AlsoAt []string `json:"also_at,omitempty"`
	// CountsUnknown: it answered, and what it finished could not be read
	// from its answer (Error says why). It is not counted as zero.
	CountsUnknown bool `json:"counts_unknown,omitempty"`
	// CountingSince is when its counts started (its start).
	CountingSince string `json:"counting_since,omitempty"`
	// CopiesUnreadable is the servers whose copy this router has and
	// cannot read, as its /status says (copies_unreadable).
	CopiesUnreadable []string `json:"copies_unreadable,omitempty"`
	routerTotals
}

// routerTotals is what a router finished, added up over its servers.
type routerTotals struct {
	// Statements is the statements it finished, on either side; Errors how
	// many of them the client got an error for; Refused the statements it
	// refused before running them.
	Statements uint64 `json:"statements"`
	Errors     uint64 `json:"errors"`
	Refused    uint64 `json:"refused"`
}

func (t *routerTotals) add(o routerTotals) {
	t.Statements += o.Statements
	t.Errors += o.Errors
	t.Refused += o.Refused
}

// routerFleetDTO is what a list or a dns+ address adds to a router view.
type routerFleetDTO struct {
	// Routers is every router asked, in a stable order (absent for one
	// address given as is, today's case).
	Routers []routerEntryDTO `json:"routers,omitempty"`
	// RoutersTotal adds up the routers that answered.
	RoutersTotal *routerTotals `json:"routers_total,omitempty"`
	// RoutersNotAsked counts the routers past routerAddressLimit.
	RoutersNotAsked int `json:"routers_not_asked,omitempty"`
	// RoutersDiffer names what is not the same on every router that
	// answered and is shown from the first one: a setting, or a server's
	// mode ("sql_mode of <id>"). Routers reading the same files agree; one
	// that differs is reading other files, or was not restarted.
	RoutersDiffer []string `json:"routers_differ,omitempty"`
}

// fleetEntries makes the routers list and its total from the reads, given
// each document's totals (or why they cannot be read) and counting start.
func fleetEntries[T any](reads []routerRead[T], totals func(*T) (routerTotals, error), since func(*T) string, unreadable func(*T) []string) ([]routerEntryDTO, *routerTotals) {
	entries := make([]routerEntryDTO, 0, len(reads))
	var sum *routerTotals
	for _, r := range reads {
		e := routerEntryDTO{URL: r.target.URL, From: r.target.From, State: r.state, Reasons: r.reasons, ReadyUnknown: r.readyWhy, AlsoAt: r.alsoAt}
		if r.err != nil {
			e.Error = r.err.Error()
		} else {
			e.CountingSince, e.CopiesUnreadable = since(r.doc), unreadable(r.doc)
			t, err := totals(r.doc)
			if err != nil {
				// Not zero: unknown, and said. The total leaves it out.
				e.Error, e.CountsUnknown = err.Error(), true
				entries = append(entries, e)
				continue
			}
			e.routerTotals = t
			if sum == nil {
				sum = &routerTotals{}
			}
			sum.add(e.routerTotals)
		}
		entries = append(entries, e)
	}
	return entries, sum
}

// fleetNoAnswer is the view's error when no router gave its numbers.
func fleetNoAnswer(entries []routerEntryDTO, notAsked int) string {
	if len(entries) == 0 {
		return "no router was found to ask"
	}
	if len(entries) == 1 {
		return "the only router found gave no numbers: " + entries[0].Error
	}
	return fmt.Sprintf("none of the %d routers gave its numbers (the first: %s)", len(entries), entries[0].Error)
}

// routerFleetView is routerView for a list or a dns+ address: every router
// is asked, their documents are added up into Status (mergeRouterDocs), and
// each is listed with its state.
func (s *Server) routerFleetView(ctx context.Context) routerViewDTO {
	ctx, cancel := context.WithTimeout(ctx, routerStatusTimeout)
	defer cancel()
	client := s.routerClient
	if client == nil {
		client = newRouterClient(routerStatusTimeout)
	}
	out := routerViewDTO{Configured: true, URL: s.routerURL}
	targets, notAsked := expandRouters(ctx, s.routerResolve, s.routerURL)
	token := s.routerToken
	reads := sameRouterReads(readRouters(ctx, client, targets, func(ctx context.Context, client *http.Client, addr string) (*RouterStatusDoc, error) {
		return fetchRouterStatus(ctx, client, addr, token)
	}), func(d *RouterStatusDoc) string { return d.Instance })
	out.Routers, out.RoutersTotal = fleetEntries(reads, func(d *RouterStatusDoc) (routerTotals, error) { return routerDocTotals(d), nil }, func(d *RouterStatusDoc) string { return d.CountingSince },
		func(d *RouterStatusDoc) []string { return d.CopiesUnreadable })
	out.RoutersNotAsked = notAsked
	docs := []*RouterStatusDoc{}
	for _, r := range reads {
		if r.err == nil {
			docs = append(docs, r.doc)
		}
	}
	if len(docs) == 0 {
		out.Error = fleetNoAnswer(out.Routers, notAsked)
		return out
	}
	out.Status, out.RoutersDiffer = mergeRouterDocs(docs)
	out.Newer = out.Status.Version > RouterStatusVersion
	out.ReadAt = time.Now().UTC().Format(time.RFC3339)
	return out
}

// routerDocTotals adds up what one MySQL router finished.
func routerDocTotals(d *RouterStatusDoc) routerTotals {
	var t routerTotals
	for _, n := range d.Servers {
		t.Refused += n.Refused
		for _, a := range n.Answers {
			t.Statements += a.Count
			t.Errors += a.Errors
		}
		if n.Unrouted != nil {
			t.Statements += n.Unrouted.Count
			t.Errors += n.Unrouted.Errors
		}
	}
	return t
}
