package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// #3585: the list of routers as an operator types it. One address must
// resolve to exactly what ParseRouterURL makes of it: that is today's case,
// unchanged.
func TestParseRouterURLs(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", ""},
		{"   ", ""},
		{",", ""},
		{" , ,", ""},
		{"http://router:9091", "http://router:9091/status"},
		{"http://ROUTER:9091/", "http://ROUTER:9091/status"},
		{"http://a:9091,http://b:9091", "http://a:9091/status,http://b:9091/status"},
		{" http://a:9091 ,, http://b:9091/status , ", "http://a:9091/status,http://b:9091/status"},
		// The same router twice: by case of its host, with and without /status.
		{"http://router:9091,http://ROUTER:9091/status", "http://router:9091/status"},
		{"http://router:9091/status,http://router:9091/", "http://router:9091/status"},
		{"dns+http://routers:9091", "dns+http://routers:9091/status"},
		{"DNS+http://routers:9091", "dns+http://routers:9091/status"},
		{"dns+http://routers:9091,dns+http://ROUTERS:9091", "dns+http://routers:9091/status"},
		// dns+ and the same address as is are two things: one is looked up.
		{"dns+http://r:9091,http://r:9091", "dns+http://r:9091/status,http://r:9091/status"},
		{"http://[::1]:9091,http://127.0.0.1:9091", "http://[::1]:9091/status,http://127.0.0.1:9091/status"},
	} {
		got, err := ParseRouterURLs(c.in)
		if err != nil || got != c.want {
			t.Errorf("ParseRouterURLs(%q) = %q, %v: want %q", c.in, got, err, c.want)
		}
	}
	for _, in := range []string{"http://router:9091", " http://127.0.0.1:9091/status ", "https://router.internal", "http://[::1]:9091"} {
		one, err1 := ParseRouterURL(in)
		list, err2 := ParseRouterURLs(in)
		if one != list || err1 != nil || err2 != nil {
			t.Errorf("one address %q: ParseRouterURL %q %v, ParseRouterURLs %q %v: must be the same", in, one, err1, list, err2)
		}
	}
	for _, c := range []struct{ in, says string }{
		{"http://a:9091,admin:hunter2@b:9091", "address 2 of the list"},
		{"http://a:9091,http://admin:hunter2@b:9091", "user or a password"},
		{"http://admin:hunter2@b:9091", "user or a password"},
		{"dns+https://routers:9091", "http only"},
		{"dns+routers:9091", "http://"},
		{"http://a:9091,,ftp://b", "address 3 of the list"},
	} {
		got, err := ParseRouterURLs(c.in)
		if err == nil || got != "" || !strings.Contains(err.Error(), c.says) {
			t.Errorf("ParseRouterURLs(%q) = %q, %v: want a refusal that says %q", c.in, got, err, c.says)
		}
		if err != nil && strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the refusal repeats a password: %v", err)
		}
	}
	var many []string
	for i := range routerAddressLimit + 1 {
		many = append(many, fmt.Sprintf("http://r%d:9091", i))
	}
	if _, err := ParseRouterURLs(strings.Join(many, ",")); err == nil || !strings.Contains(err.Error(), "at most 64") {
		t.Errorf("a list of %d: %v, want a refusal", len(many), err)
	}
	if got, err := ParseRouterURLs(strings.Join(many[:routerAddressLimit], ",")); err != nil || strings.Count(got, ",") != routerAddressLimit-1 {
		t.Errorf("a list of %d: %v", routerAddressLimit, err)
	}
}

func TestRouterSingle(t *testing.T) {
	for in, want := range map[string]bool{
		"": false, "http://a:9091/status": true, "http://a:9091/status,http://b:9091/status": false,
		"dns+http://a:9091/status": false,
	} {
		if got := routerSingle(in); got != want {
			t.Errorf("routerSingle(%q) = %v, want %v", in, got, want)
		}
	}
}

// fakeResolver answers names from a map; a name it lacks is not found.
func fakeResolver(names map[string][]string) routerResolver {
	return func(_ context.Context, host string) ([]string, error) {
		ips, ok := names[host]
		if !ok {
			return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
		}
		return ips, nil
	}
}

// A dns+ address is looked up at every read: 0, 1 and 3 addresses, a name
// that is not found, IPv6, an address reached twice, and the limit.
func TestExpandRouters(t *testing.T) {
	res := fakeResolver(map[string][]string{
		"none":  {},
		"one":   {"10.0.0.1"},
		"three": {"10.0.0.3", "10.0.0.1", "10.0.0.2", "10.0.0.2"},
		"six":   {"fd00::1"},
	})
	urls := func(ts []routerTarget) []string {
		var out []string
		for _, t := range ts {
			s := t.URL
			if t.Err != "" {
				s += " ! " + t.Err
			}
			out = append(out, s)
		}
		return out
	}
	for _, c := range []struct {
		list string
		want []string
	}{
		{"", nil},
		{"http://a:9091/status", []string{"http://a:9091/status"}},
		{"dns+http://none:9091/status", []string{"dns+http://none:9091/status ! its name resolves to no address now: no router is running behind it"}},
		{"dns+http://missing:9091/status", []string{"dns+http://missing:9091/status ! its name could not be looked up: no such name"}},
		{"dns+http://one:9091/status", []string{"http://10.0.0.1:9091/status"}},
		{"dns+http://three:9091/status", []string{"http://10.0.0.1:9091/status", "http://10.0.0.2:9091/status", "http://10.0.0.3:9091/status"}},
		{"dns+http://six:9091/status", []string{"http://[fd00::1]:9091/status"}},
		{"dns+http://one/status", []string{"http://10.0.0.1:80/status"}},
		// The same router reached by the name and by its address is asked once.
		{"dns+http://three:9091/status,http://10.0.0.2:9091/status", []string{"http://10.0.0.1:9091/status", "http://10.0.0.2:9091/status", "http://10.0.0.3:9091/status"}},
		{"dns+http://one:9091/status,dns+http://three:9091/status", []string{"http://10.0.0.1:9091/status", "http://10.0.0.2:9091/status", "http://10.0.0.3:9091/status"}},
	} {
		got, notAsked := expandRouters(context.Background(), res, c.list)
		if fmt.Sprint(urls(got)) != fmt.Sprint(c.want) || notAsked != 0 {
			t.Errorf("expandRouters(%q) = %q, %d not asked: want %q", c.list, urls(got), notAsked, c.want)
		}
	}
	// From says where an address came from.
	got, _ := expandRouters(context.Background(), res, "dns+http://one:9091/status,http://a:1/status")
	if got[0].From != "dns+http://one:9091/status" || got[1].From != "" {
		t.Errorf("From: %+v", got)
	}
	var ips []string
	for i := range 70 {
		ips = append(ips, fmt.Sprintf("10.1.0.%d", i))
	}
	got, notAsked := expandRouters(context.Background(), fakeResolver(map[string][]string{"big": ips}), "dns+http://big:9091/status")
	if len(got) != routerAddressLimit || notAsked != 70-routerAddressLimit {
		t.Errorf("70 addresses: %d asked, %d not asked", len(got), notAsked)
	}
}

// fakeRouter is a router's /status and /readyz.
type fakeRouter struct {
	doc        string
	readyDelay time.Duration
	readyCode  int
	readyBody  string
	delay      time.Duration
	statusHits atomic.Int64
	auth       atomic.Value
}

// downRouterURL is the address of a router that does not answer: a server
// started and closed at once. Call it AFTER every other server of the test
// is started. A server started later can be given the port this one freed,
// and the address then answers: in CI the ready router of
// TestRouterFleetPanelSaysRefused got it, and the list showed 3 routers
// where it holds 4 (#3847).
func downRouterURL(t *testing.T) string {
	t.Helper()
	down := httptest.NewServer(http.NotFoundHandler())
	url := down.URL
	down.Close()
	return url
}

func (f *fakeRouter) server(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f.delay > 0 {
			select {
			case <-time.After(f.delay):
			case <-r.Context().Done():
				return
			}
		}
		switch r.URL.Path {
		case "/status":
			f.statusHits.Add(1)
			f.auth.Store(r.Header.Get("Authorization"))
			w.Write([]byte(f.doc))
		case "/readyz":
			if f.readyDelay > 0 {
				select {
				case <-time.After(f.readyDelay):
				case <-r.Context().Done():
					return
				}
			}
			if f.readyCode == 0 {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(f.readyCode)
			w.Write([]byte(f.readyBody))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	return ts
}

func routerDoc(t *testing.T, since string, servers map[string]RouterServerNumbers) string {
	t.Helper()
	d := RouterStatusDoc{Version: 1, Listen: ":3309", ReadOnly: true, CostThreshold: 10000, ScanRows: 100000, PerServerMode: true, FreshByDefault: true,
		RouterNumbers: RouterNumbers{CountingSince: since, Servers: servers,
			Pool: &RouterPoolNumbers{Workers: 4, Running: 1, ThreadsEach: 2, MemoryEach: "2048MiB", StatementsPerWorker: 500}}}
	data, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func i64(v int64) *int64 { return &v }

// Several routers: each asked, each listed with its state, the numbers of
// those that answered added up. One down, one slow past the wait, one that
// answers what is not a router's document, one too old for /readyz: none
// breaks the read, and the read takes one wait, not one per router.
func TestRouterFleetView(t *testing.T) {
	ready := &fakeRouter{readyCode: 200, readyBody: `{"ready":true}`,
		doc: routerDoc(t, "2026-12-10T10:00:00Z", map[string]RouterServerNumbers{
			"s1": {Copy: 3, MySQL: 5, Refused: 1, Reasons: map[string]uint64{"expensive_plan": 3, "cheap_plan": 5},
				Answers: map[string]RouteAnswers{"copy": {Count: 3, Errors: 1, Seconds: 1.5, SlowestSeconds: 1}, "mysql": {Count: 5, Seconds: 0.5, SlowestSeconds: 0.2}},
				DataAgeSeconds: i64(4), DataAsOf: "2026-12-10T10:59:56Z", CopySnapshot: "2026-12-10T10:55:00Z", SQLMode: "fresh", SQLModeFrom: "default"},
		})}
	notReady := &fakeRouter{readyCode: 503, readyBody: `{"ready":false,"reasons":["the router is stopping: it takes no new connections"]}`,
		doc: strings.Replace(routerDoc(t, "2026-12-10T09:00:00Z", map[string]RouterServerNumbers{
			"s1": {Copy: 2, MySQL: 1, Reasons: map[string]uint64{"expensive_plan": 2, "cheap_plan": 1},
				Answers:        map[string]RouteAnswers{"copy": {Count: 2, Seconds: 3, SlowestSeconds: 2.5}, "mysql": {Count: 1, Errors: 1, Seconds: 0.1, SlowestSeconds: 0.1}},
				DataAgeSeconds: i64(9), DataAsOf: "2026-12-10T10:59:51Z", CopySnapshot: "2026-12-10T10:50:00Z", SQLMode: "fresh", SQLModeFrom: "default"},
			"s2": {Copy: 7, Reasons: map[string]uint64{"expensive_plan": 7}, Answers: map[string]RouteAnswers{"copy": {Count: 7}}},
		}), `{"version":1,`, `{"version":1,"copies_unreadable":["s2"],`, 1)}
	old := &fakeRouter{doc: routerDoc(t, "2026-12-10T11:00:00Z", map[string]RouterServerNumbers{
		"s2": {MySQL: 2, Reasons: map[string]uint64{"cheap_plan": 2}, Answers: map[string]RouteAnswers{"mysql": {Count: 2}}},
	})}
	slow := &fakeRouter{readyCode: 200, delay: 10 * time.Second, doc: routerDoc(t, "2026-12-10T10:00:00Z", map[string]RouterServerNumbers{})}
	other := &fakeRouter{readyCode: 200, doc: `{"hello":"world"}`}
	answering := []string{ready.server(t).URL, notReady.server(t).URL, old.server(t).URL, slow.server(t).URL, other.server(t).URL}
	downURL := downRouterURL(t)

	list := strings.Join(append(answering, downURL), ",")
	resolved, err := ParseRouterURLs(list)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{routerURL: resolved, routerClient: newRouterClient(routerStatusTimeout)}
	start := time.Now()
	v := s.routerView(context.Background())
	took := time.Since(start)
	if took > routerStatusTimeout+time.Second {
		t.Errorf("the read took %s: a slow router must cost one wait (%s), not one per router", took, routerStatusTimeout)
	}
	if !v.Configured || v.Error != "" || v.Status == nil || len(v.Routers) != 6 {
		t.Fatalf("view: %+v", v)
	}
	states := []string{}
	for _, r := range v.Routers {
		states = append(states, r.State)
	}
	if want := "[ready not_ready unknown no_answer no_answer no_answer]"; fmt.Sprint(states) != want {
		t.Errorf("states %v, want %s", states, want)
	}
	if r := v.Routers[1]; len(r.Reasons) != 1 || !strings.Contains(r.Reasons[0], "stopping") {
		t.Errorf("not ready without its reason: %+v", r)
	}
	if r := v.Routers[3]; !strings.Contains(r.Error, "no answer within") {
		t.Errorf("slow: %q", r.Error)
	}
	if r := v.Routers[4]; !strings.Contains(r.Error, "not a router's status document") {
		t.Errorf("other program: %q", r.Error)
	}
	if r := v.Routers[5]; !strings.Contains(r.Error, "could not be reached") {
		t.Errorf("down: %q", r.Error)
	}
	if fmt.Sprint(v.Routers[1].CopiesUnreadable) != "[s2]" || v.Routers[0].CopiesUnreadable != nil || fmt.Sprint(v.Status.CopiesUnreadable) != "[s2]" {
		t.Errorf("copies unreadable: router %v, status %v", v.Routers[1].CopiesUnreadable, v.Status.CopiesUnreadable)
	}
	if r := v.Routers[0]; r.Statements != 8 || r.Errors != 1 || r.Refused != 1 || r.CountingSince != "2026-12-10T10:00:00Z" {
		t.Errorf("one router's totals: %+v", r)
	}
	if tot := v.RoutersTotal; tot == nil || tot.Statements != 8+10+2 || tot.Errors != 2 || tot.Refused != 1 {
		t.Errorf("total: %+v", v.RoutersTotal)
	}
	st := v.Status
	s1 := st.Servers["s1"]
	if s1.Copy != 5 || s1.MySQL != 6 || s1.Refused != 1 || s1.Reasons["expensive_plan"] != 5 || s1.Reasons["cheap_plan"] != 6 {
		t.Errorf("s1 counts: %+v", s1)
	}
	if a := s1.Answers["copy"]; a.Count != 5 || a.Errors != 1 || a.Seconds != 4.5 || a.SlowestSeconds != 2.5 {
		t.Errorf("s1 copy answers: %+v", a)
	}
	if *s1.DataAgeSeconds != 9 || s1.DataAsOf != "2026-12-10T10:59:51Z" || s1.CopySnapshot != "2026-12-10T10:50:00Z" {
		t.Errorf("s1 lag and snapshot must be the worst and the oldest: %+v", s1)
	}
	if s2 := st.Servers["s2"]; s2.Copy != 7 || s2.MySQL != 2 {
		t.Errorf("s2: %+v", s2)
	}
	if st.CountingSince != "2026-12-10T09:00:00Z" || st.Pool.Workers != 12 || st.Pool.Running != 3 || st.Pool.ThreadsEach != 2 {
		t.Errorf("counting since %s, pool %+v", st.CountingSince, st.Pool)
	}
	if len(v.RoutersDiffer) != 0 {
		t.Errorf("routers reading the same files differ in %v", v.RoutersDiffer)
	}
	// The page's JSON carries the list.
	data, _ := json.Marshal(v)
	for _, k := range []string{`"routers":[`, `"routers_total":`, `"state":"not_ready"`} {
		if !strings.Contains(string(data), k) {
			t.Errorf("the JSON lacks %s: %s", k, data)
		}
	}
}

// One address given as is reads as it did before routers could be several:
// no list, no total, no /readyz asked.
func TestRouterViewSingleUnchanged(t *testing.T) {
	var readyz atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			readyz.Add(1)
		}
		w.Write([]byte(routerDocJSON))
	}))
	defer ts.Close()
	url, _ := ParseRouterURLs(ts.URL)
	v := (&Server{routerURL: url, routerClient: newRouterClient(routerStatusTimeout)}).routerView(context.Background())
	data, _ := json.Marshal(v)
	for _, k := range []string{"routers", "routers_total", "routers_differ", "routers_not_asked"} {
		if strings.Contains(string(data), `"`+k+`"`) {
			t.Errorf("one address: the answer carries %s: %s", k, data)
		}
	}
	if readyz.Load() != 0 {
		t.Errorf("one address: /readyz was asked")
	}
	// A router that is down reads as before, the same words.
	ts.Close()
	v = (&Server{routerURL: url, routerClient: newRouterClient(routerStatusTimeout)}).routerView(context.Background())
	if v.Routers != nil || !strings.HasPrefix(v.Error, "it could not be reached: ") {
		t.Errorf("one address down: %+v", v)
	}
}

// No router answers: the page says so, and lists each with why.
func TestRouterFleetViewNoneAnswers(t *testing.T) {
	down1, down2 := httptest.NewServer(http.NotFoundHandler()), httptest.NewServer(http.NotFoundHandler())
	u, u2 := down1.URL, down2.URL
	down1.Close()
	down2.Close()
	list, _ := ParseRouterURLs(u + "," + u2)
	v := (&Server{routerURL: list}).routerView(context.Background())
	if v.Status != nil || !strings.HasPrefix(v.Error, "none of the 2 routers gave its numbers (the first: it could not be reached") || len(v.Routers) != 2 || v.RoutersTotal != nil {
		t.Errorf("%+v", v)
	}

	s := &Server{routerURL: "dns+http://none:9091/status", routerResolve: fakeResolver(map[string][]string{"none": {}})}
	v = s.routerView(context.Background())
	if !v.Configured || v.Status != nil || !strings.Contains(v.Error, "resolves to no address now") || len(v.Routers) != 1 || v.Routers[0].State != routerStateNoAnswer {
		t.Errorf("a name with no address: %+v", v)
	}
	s.routerResolve = func(context.Context, string) ([]string, error) { return nil, errors.New("server misbehaving") }
	if v = s.routerView(context.Background()); !strings.Contains(v.Error, "could not be looked up: server misbehaving") {
		t.Errorf("a lookup that fails: %+v", v)
	}
}

// A dns+ address asks every address of its name, each once.
func TestRouterFleetViewDNS(t *testing.T) {
	a := &fakeRouter{readyCode: 200, doc: routerDoc(t, "2026-12-10T10:00:00Z", map[string]RouterServerNumbers{"s": {Copy: 1, Reasons: map[string]uint64{}, Answers: map[string]RouteAnswers{"copy": {Count: 1}}}})}
	ts := a.server(t)
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))
	// Two names for the same router: 127.0.0.1 twice in the answer.
	s := &Server{routerURL: "dns+http://routers:" + port + "/status",
		routerResolve: fakeResolver(map[string][]string{"routers": {"127.0.0.1", "127.0.0.1"}})}
	v := s.routerView(context.Background())
	if len(v.Routers) != 1 || v.Routers[0].State != routerStateReady || v.Routers[0].From == "" || a.statusHits.Load() != 1 {
		t.Errorf("%+v, %d asks", v, a.statusHits.Load())
	}
	if v.Status == nil || v.Status.Servers["s"].Copy != 1 {
		t.Errorf("status: %+v", v.Status)
	}
}

// The merge rules, field by field (mergeRouterDocs' comment).
func TestMergeRouterDocs(t *testing.T) {
	tr, fa := true, false
	a := &RouterStatusDoc{Version: 1, Listen: ":3309", CostThreshold: 10, Fresh: &tr, PerServerMode: true, FreshByDefault: true, CopiesUnreadable: []string{"z", "s"},
		CopySnapshotsReadAt: "2026-12-10T10:00:30Z",
		RouterNumbers: RouterNumbers{CountingSince: "2026-12-10T10:00:00Z", Servers: map[string]RouterServerNumbers{
			"s": {Copy: 1, Reasons: map[string]uint64{"x": 1}, CannotRoute: false, DataAgeMaxSeconds: i64(5), BehindSourceSeconds: i64(2), BehindSourceRan: "A",
				DataAgeUnknown: 1, SQLMode: "fresh", SQLModeFrom: "saved",
				FreshWait:        &RouterFreshWait{LimitMS: 100, Statements: 2, Skipped: map[string]uint64{"a": 1}, MedianWaitMS: ptrF(3)},
				JoinOrders:       map[string]uint64{"written": 1},
				HeavyOlderOnCopy: map[string]uint64{"tails_not_ready": 2},
				Unrouted:         &RouteAnswers{Count: 1, SlowestSeconds: 1},
				Statements: &RouterStatementTable{Limit: 2, NotCounted: 1, Rows: []RouterStatementRow{
					{Statement: "select a", Side: "copy", RouteAnswers: RouteAnswers{Count: 1, Seconds: 1}, Reasons: map[string]uint64{"x": 1},
						Fresh: &RouterStatementFresh{LastAgeSeconds: i64(1), MinAgeSeconds: i64(1), MaxAgeSeconds: i64(1), Known: 1}},
					{Statement: "select b", Side: "mysql", RouteAnswers: RouteAnswers{Count: 4, Seconds: 0.5}, Reasons: map[string]uint64{"y": 4}},
				}}},
		}}}
	b := &RouterStatusDoc{Version: 2, Listen: ":3310", CostThreshold: 10, Fresh: &fa, PerServerMode: false, FreshByDefault: true, CopiesUnreadable: []string{"s", "m"},
		CopySnapshotsReadAt: "2026-12-10T09:59:00Z",
		RouterNumbers: RouterNumbers{CountingSince: "2026-12-10T11:00:00Z", StatementTable: true, Servers: map[string]RouterServerNumbers{
			"s": {Copy: 2, Reasons: map[string]uint64{"x": 2, "z": 1}, CannotRoute: true, DataAgeMaxSeconds: i64(7), BehindSourceSeconds: i64(1), BehindSourceRan: "B",
				DataAgeUnknown: 2, DataAgeUnknownReason: "why", SQLMode: "fast", SQLModeFrom: "saved",
				FreshWait:        &RouterFreshWait{LimitMS: 100, Statements: 3, Skipped: map[string]uint64{"a": 1, "b": 2}, MedianWaitMS: ptrF(9)},
				JoinOrders:       map[string]uint64{"written": 2, "failed": 1},
				HeavyOlderOnCopy: map[string]uint64{"tails_not_ready": 1},
				Unrouted:         &RouteAnswers{Count: 2, SlowestSeconds: 3},
				Statements: &RouterStatementTable{Limit: 2, NotCounted: 2, Rows: []RouterStatementRow{
					{Statement: "select a", Side: "copy", RouteAnswers: RouteAnswers{Count: 2, Seconds: 2}, Reasons: map[string]uint64{"x": 2},
						Fresh: &RouterStatementFresh{LastAgeSeconds: i64(8), LastAsOf: "late", MinAgeSeconds: i64(0), MaxAgeSeconds: i64(8), Known: 2}},
					{Statement: "select c", Side: "copy", RouteAnswers: RouteAnswers{Count: 5, Seconds: 0.1}, Reasons: map[string]uint64{"x": 5}},
				}}},
		}}}
	aJSON, _ := json.Marshal(a)
	got, differ := mergeRouterDocs([]*RouterStatusDoc{a, b})
	if after, _ := json.Marshal(a); string(after) != string(aJSON) {
		t.Errorf("the merge changed its input")
	}
	if got.Version != 2 || got.Listen != ":3309" || !*got.Fresh || got.PerServerMode || !got.StatementTable {
		t.Errorf("top: %+v", got)
	}
	if fmt.Sprint(got.CopiesUnreadable) != "[m s z]" {
		t.Errorf("copies unreadable: %v, want every server any router names, once", got.CopiesUnreadable)
	}
	if got.CountingSince != "2026-12-10T10:00:00Z" || got.CopySnapshotsReadAt != "2026-12-10T09:59:00Z" {
		t.Errorf("times: %s %s", got.CountingSince, got.CopySnapshotsReadAt)
	}
	for _, d := range []string{"listen", "fresh", "per_server_mode", "sql_mode of s"} {
		found := false
		for _, x := range differ {
			found = found || x == d
		}
		if !found {
			t.Errorf("differ %v lacks %s", differ, d)
		}
	}
	s := got.Servers["s"]
	if s.Copy != 3 || s.Reasons["x"] != 3 || s.Reasons["z"] != 1 || !s.CannotRoute || *s.DataAgeMaxSeconds != 7 || s.DataAgeUnknown != 3 || s.DataAgeUnknownReason != "why" {
		t.Errorf("server: %+v", s)
	}
	if *s.BehindSourceSeconds != 2 || s.BehindSourceRan != "A" {
		t.Errorf("behind source must be the worst: %d %s", *s.BehindSourceSeconds, s.BehindSourceRan)
	}
	if s.SQLMode != "fresh" {
		t.Errorf("sql_mode is the first router's: %s", s.SQLMode)
	}
	if fw := s.FreshWait; fw.Statements != 5 || fw.Skipped["a"] != 2 || fw.Skipped["b"] != 2 || fw.MedianWaitMS != nil {
		t.Errorf("fresh wait: %+v", fw)
	}
	if s.JoinOrders["written"] != 3 || s.JoinOrders["failed"] != 1 || s.HeavyOlderOnCopy["tails_not_ready"] != 3 {
		t.Errorf("join orders %v, heavy %v", s.JoinOrders, s.HeavyOlderOnCopy)
	}
	if s.Unrouted.Count != 3 || s.Unrouted.SlowestSeconds != 3 {
		t.Errorf("unrouted %+v", s.Unrouted)
	}
	st := s.Statements
	if len(st.Rows) != 2 || st.Rows[0].Statement != "select a" || st.Rows[0].Count != 3 || st.Rows[0].Seconds != 3 || st.Rows[1].Statement != "select b" {
		t.Fatalf("rows: %+v", st.Rows)
	}
	// select c (5 statements) is past the limit of 2: counted as not counted.
	if st.NotCounted != 1+2+5 {
		t.Errorf("not counted %d", st.NotCounted)
	}
	if f := st.Rows[0].Fresh; *f.LastAgeSeconds != 8 || f.LastAsOf != "late" || *f.MinAgeSeconds != 0 || *f.MaxAgeSeconds != 8 || f.Known != 3 {
		t.Errorf("row fresh %+v", f)
	}
	// One router: the merge is the document.
	one, differ := mergeRouterDocs([]*RouterStatusDoc{a})
	if j, _ := json.Marshal(one); string(j) != string(aJSON) || differ != nil {
		t.Errorf("one document merged:\n%s\nwant\n%s (differ %v)", j, aJSON, differ)
	}
	// Two medians: kept from the one router that has one.
	b.Servers["s"].FreshWait.MedianWaitMS = nil
	got, _ = mergeRouterDocs([]*RouterStatusDoc{a, b})
	if m := got.Servers["s"].FreshWait.MedianWaitMS; m == nil || *m != 3 {
		t.Errorf("one median: %v", m)
	}
}

func ptrF(v float64) *float64 { return &v }

// Two routers that kept the same statement: one row, its counts added.
func TestRouterFleetStatementRowsJoin(t *testing.T) {
	doc := routerDoc(t, "2026-12-10T10:00:00Z", map[string]RouterServerNumbers{"s": {Reasons: map[string]uint64{},
		Statements: &RouterStatementTable{Limit: 10, Rows: []RouterStatementRow{{Statement: "select c from t", Side: "copy", RouteAnswers: RouteAnswers{Count: 2}, Reasons: map[string]uint64{}}}}}})
	a, b := &fakeRouter{readyCode: 200, doc: doc}, &fakeRouter{readyCode: 200, doc: doc}
	list, _ := ParseRouterURLs(a.server(t).URL + "," + b.server(t).URL)
	v := (&Server{routerURL: list}).routerView(context.Background())
	st := v.Status.Servers["s"].Statements
	if st == nil || len(st.Rows) != 1 || st.Rows[0].Count != 4 {
		t.Fatalf("merged rows: %+v", st)
	}
}

// The PostgreSQL router: a token is sent, a wrong one says what to set, and
// each router is listed with what it finished.
func TestPGRouterFleetView(t *testing.T) {
	const tok = "s3cret-token"
	mk := func(mode string, copyN uint64) *httptest.Server {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/readyz":
				w.Write([]byte(`{"ready":true}`))
			case "/status":
				if r.Header.Get("Authorization") != "Bearer "+tok {
					http.Error(w, "no", http.StatusUnauthorized)
					return
				}
				fmt.Fprintf(w, `{"version":1,"listen":":5433","counting_since":"2026-12-10T10:00:00Z","servers":{"p":{"copy":%d,"source":1,"refused":2,"reasons":{},"answers":{"copy":{"count":%d,"errors":1},"source":{"count":1}},"sql_mode":"%s","sql_mode_from":"default"}},"per_server_mode":true}`, copyN, copyN, mode)
			}
		}))
		t.Cleanup(ts.Close)
		return ts
	}
	a, b := mk("fresh", 3), mk("fast", 4)
	list, _ := ParseRouterURLs(a.URL + "," + b.URL)
	s := &Server{pgRouterURL: list, pgRouterToken: tok}
	v := s.pgRouterView(context.Background())
	if v.Status == nil || v.Status.Servers["p"].SQLMode != "fresh" || len(v.Routers) != 2 {
		t.Fatalf("%+v", v)
	}
	if v.Routers[0].State != routerStateReady || v.Routers[0].Statements != 4 || v.Routers[0].Errors != 1 || v.Routers[0].Refused != 2 {
		t.Errorf("router a: %+v", v.Routers[0])
	}
	if v.RoutersTotal.Statements != 9 || v.RoutersTotal.Refused != 4 {
		t.Errorf("total %+v", v.RoutersTotal)
	}
	if fmt.Sprint(v.RoutersDiffer) != "[sql_mode of p]" {
		t.Errorf("differ %v", v.RoutersDiffer)
	}
	// The modes document passed on to the page carries no counts.
	if data, _ := json.Marshal(v.Status); strings.Contains(string(data), `"copy":`) {
		t.Errorf("counts in the modes: %s", data)
	}

	s.pgRouterToken = "wrong"
	v = s.pgRouterView(context.Background())
	if v.Status != nil || !strings.Contains(v.Routers[0].Error, "HTTP 401") || !strings.Contains(v.Routers[0].Error, "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN") {
		t.Errorf("a wrong token: %+v", v)
	}
	// One address and a token: the token is sent there too.
	one, _ := ParseRouterURLs(a.URL)
	if v := (&Server{pgRouterURL: one, pgRouterToken: tok}).pgRouterView(context.Background()); v.Status == nil || v.Routers != nil {
		t.Errorf("one address with a token: %+v", v)
	}
	if v := (&Server{pgRouterURL: one}).pgRouterView(context.Background()); !strings.Contains(v.Error, "HTTP 401") {
		t.Errorf("one address, no token: %+v", v)
	}
}

// A 403 from a router with no token on an address beyond its machine says
// what to set.
func TestPGRouterViewForbiddenHint(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "x", http.StatusForbidden)
	}))
	defer ts.Close()
	one, _ := ParseRouterURLs(ts.URL)
	v := (&Server{pgRouterURL: one}).pgRouterView(context.Background())
	if !strings.Contains(v.Error, "HTTP 403") || !strings.Contains(v.Error, "BINTRAIL_PG_ROUTER_STATUS_TOKEN") {
		t.Errorf("%+v", v)
	}
}

// mergeRouterDocs copies fields by name: a field added to a router's
// document and not to the merge is dropped from the page in silence as soon
// as there are two routers (copies_unreadable nearly was). Each field below
// has its rule in mergeRouterDocs' comment; a new one fails here until it
// gets one.
func TestMergeRouterDocsKnowsEveryField(t *testing.T) {
	known := map[string][]string{
		"RouterStatusDoc": {"Version", "Listen", "ReadOnly", "CostThreshold", "ScanRows", "CopySnapshotsReadAt", "CopiesUnreadable",
			"Fresh", "SQLModeForced", "SQLModeForcedFrom", "FreshByDefault", "PerServerMode", "RouterNumbers"},
		"RouterNumbers":     {"CountingSince", "Instance", "Pool", "StatementTable", "Servers"},
		"RouterPoolNumbers": {"Workers", "Running", "Waiting", "ThreadsEach", "MemoryEach", "WorkerProcessesStarted", "StatementsPerWorker", "CoresNote",
			"IfMemory", "IfMemoryStarted", "IfMemoryNoRoom", "IfMemoryUnreadable"},
		"RouterServerNumbers": {"Copy", "MySQL", "Refused", "Reasons", "CannotRoute", "AccountRefused", "SessionUntracked", "CopySnapshot",
			"DataAsOf", "DataAgeSeconds", "DataAgeMaxSeconds", "SQLMode", "SQLModeFrom", "SQLModeWarming", "DataAgeUnknown",
			"DataAgeUnknownReason", "DataAgePending", "BehindSourceSeconds", "BehindSourceRan", "BehindSourcePending",
			"BehindSourceUnknownReason", "FreshWait", "Answers", "JoinOrders", "HeavyOlderOnCopy", "Unrouted", "Statements"},
		"RouterFreshWait":      {"LimitMS", "Statements", "Reached", "RanOut", "Cancelled", "Skipped", "MedianWaitMS", "PositionRefused", "LastSkipDetail"},
		"RouteAnswers":         {"Count", "Errors", "Timeouts", "Seconds", "SlowestSeconds"},
		"RouterStatementTable": {"Rows", "NotCounted", "Limit"},
		"RouterStatementRow":   {"Statement", "Side", "RouteAnswers", "Reasons", "Fresh"},
		"RouterStatementFresh": {"LastAgeSeconds", "LastAsOf", "MinAgeSeconds", "MaxAgeSeconds", "Known", "Unknown", "UnknownReason", "Pending", "Tailed", "Snapshot"},
	}
	for _, v := range []any{RouterStatusDoc{}, RouterNumbers{}, RouterPoolNumbers{}, RouterServerNumbers{}, RouterFreshWait{},
		RouteAnswers{}, RouterStatementTable{}, RouterStatementRow{}, RouterStatementFresh{}} {
		typ := reflect.TypeOf(v)
		var have []string
		for i := range typ.NumField() {
			have = append(have, typ.Field(i).Name)
		}
		want := slices.Clone(known[typ.Name()])
		slices.Sort(have)
		slices.Sort(want)
		if !slices.Equal(have, want) {
			t.Errorf("%s has fields %v; mergeRouterDocs has a rule for %v. Give the new field its rule (added, the worst, the first router's...) in router_fleet_merge.go, then list it here", typ.Name(), have, want)
		}
	}
}

// routerDocID is routerDoc from the router process named id.
func routerDocID(t *testing.T, id, since string, servers map[string]RouterServerNumbers) string {
	t.Helper()
	var d RouterStatusDoc
	if err := json.Unmarshal([]byte(routerDoc(t, since, servers)), &d); err != nil {
		t.Fatal(err)
	}
	d.Instance = id
	data, _ := json.Marshal(d)
	return string(data)
}

// One router reached at two addresses is one router (#3585): by its IP and
// by a name of it, or, on a dual-stack headless Service, by its IPv4 and its
// IPv6. Its status names its process, and that is what is compared: listed
// once, counted once, the other address named beside it. A router older
// than the instance can only be told apart by its address.
func TestRouterFleetSameRouterAtTwoAddresses(t *testing.T) {
	servers := map[string]RouterServerNumbers{"s": {Copy: 4, Refused: 1, Reasons: map[string]uint64{}, Answers: map[string]RouteAnswers{"copy": {Count: 4}}}}
	one := &fakeRouter{readyCode: 200, doc: routerDocID(t, "proc-a", "2026-12-10T10:00:00Z", servers)}
	ts := one.server(t)
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))
	list, _ := ParseRouterURLs("http://127.0.0.1:" + port + ",http://localhost:" + port)
	v := (&Server{routerURL: list}).routerView(context.Background())
	if len(v.Routers) != 1 || v.Routers[0].Statements != 4 || v.Routers[0].Refused != 1 || fmt.Sprint(v.Routers[0].AlsoAt) != "[http://localhost:"+port+"/status]" {
		t.Fatalf("one router by its IP and a name: %+v", v.Routers)
	}
	if v.Status.Servers["s"].Copy != 4 || v.RoutersTotal.Statements != 4 || len(v.RoutersDiffer) != 0 {
		t.Errorf("counted more than once: copy %d, total %+v, differ %v", v.Status.Servers["s"].Copy, v.RoutersTotal, v.RoutersDiffer)
	}

	// Dual stack: the name gives the pod's IPv4 and IPv6.
	ln, err := net.Listen("tcp", "[::]:0")
	if err == nil {
		dual := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/readyz" {
				return
			}
			w.Write([]byte(one.doc))
		}))
		dual.Listener = ln
		dual.Start()
		defer dual.Close()
		_, dport, _ := net.SplitHostPort(ln.Addr().String())
		s := &Server{routerURL: "dns+http://routers:" + dport + "/status", routerResolve: fakeResolver(map[string][]string{"routers": {"127.0.0.1", "::1"}})}
		v = s.routerView(context.Background())
		if len(v.Routers) != 1 || v.Routers[0].Statements != 4 || len(v.Routers[0].AlsoAt) != 1 || v.Status.Servers["s"].Copy != 4 {
			t.Errorf("one pod by its IPv4 and IPv6: %+v, status copy %d", v.Routers, v.Status.Servers["s"].Copy)
		}
	} else {
		t.Logf("no IPv6 here, the dual-stack half is not run: %v", err)
	}

	// Two processes: two routers.
	other := &fakeRouter{readyCode: 200, doc: routerDocID(t, "proc-b", "2026-12-10T10:00:00Z", servers)}
	list, _ = ParseRouterURLs(ts.URL + "," + other.server(t).URL)
	if v = (&Server{routerURL: list}).routerView(context.Background()); len(v.Routers) != 2 || v.RoutersTotal.Statements != 8 {
		t.Errorf("two routers: %+v", v.Routers)
	}
	// A router older than the instance, at two addresses: its address is all
	// there is, so two rows.
	old := &fakeRouter{readyCode: 200, doc: routerDoc(t, "2026-12-10T10:00:00Z", servers)}
	ots := old.server(t)
	_, oport, _ := net.SplitHostPort(strings.TrimPrefix(ots.URL, "http://"))
	list, _ = ParseRouterURLs("http://127.0.0.1:" + oport + ",http://localhost:" + oport)
	if v = (&Server{routerURL: list}).routerView(context.Background()); len(v.Routers) != 2 {
		t.Errorf("an older router at two addresses: %+v", v.Routers)
	}
	// The instance is in the router's own numbers.
	if ProcessInstance() == "" || len(ProcessInstance()) != 24 {
		t.Errorf("ProcessInstance() = %q", ProcessInstance())
	}
}

// The same rule for the PostgreSQL router (#3585): its status names its
// process too, and one pg-router reached at two addresses (a pod's IPv4 and
// IPv6 on a headless Service) is listed and counted once; two processes are
// two routers, and one older than the instance has only its address.
func TestPGRouterFleetSameRouterAtTwoAddresses(t *testing.T) {
	pgDoc := func(instance string) string {
		inst := ""
		if instance != "" {
			inst = `"instance":"` + instance + `",`
		}
		return `{"version":1,"listen":":5433","counting_since":"2026-12-10T10:00:00Z",` + inst + `"servers":{"p":{"copy":3,"source":1,"refused":2,"reasons":{},"answers":{"copy":{"count":3,"errors":1},"source":{"count":1}},"sql_mode":"fresh","sql_mode_from":"default"}},"per_server_mode":true}`
	}
	twoAddresses := func(doc string) string {
		ts := (&fakeRouter{readyCode: 200, doc: doc}).server(t)
		_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))
		list, err := ParseRouterURLs("http://127.0.0.1:" + port + ",http://localhost:" + port)
		if err != nil {
			t.Fatal(err)
		}
		return list
	}

	list := twoAddresses(pgDoc("pg-a"))
	v := (&Server{pgRouterURL: list}).pgRouterView(context.Background())
	if len(v.Routers) != 1 || len(v.Routers[0].AlsoAt) != 1 || !strings.Contains(v.Routers[0].AlsoAt[0], "localhost") {
		t.Fatalf("one pg-router at two addresses is not one router: %+v", v.Routers)
	}
	if r := v.Routers[0]; r.Statements != 4 || r.Errors != 1 || r.Refused != 2 {
		t.Errorf("one pg-router at two addresses: %+v", r)
	}
	if v.RoutersTotal == nil || v.RoutersTotal.Statements != 4 || v.RoutersTotal.Refused != 2 {
		t.Errorf("counted more than once: %+v", v.RoutersTotal)
	}

	// Two processes: two routers, each counted.
	a := (&fakeRouter{readyCode: 200, doc: pgDoc("pg-a")}).server(t)
	b := (&fakeRouter{readyCode: 200, doc: pgDoc("pg-b")}).server(t)
	list, _ = ParseRouterURLs(a.URL + "," + b.URL)
	if v = (&Server{pgRouterURL: list}).pgRouterView(context.Background()); len(v.Routers) != 2 || v.RoutersTotal.Statements != 8 {
		t.Errorf("two pg-routers: %+v, total %+v", v.Routers, v.RoutersTotal)
	}

	// No instance (a pg-router older than it) at two addresses: two rows.
	if v = (&Server{pgRouterURL: twoAddresses(pgDoc(""))}).pgRouterView(context.Background()); len(v.Routers) != 2 {
		t.Errorf("an older pg-router at two addresses: %+v", v.Routers)
	}
}

// A median cannot be added up: with two or more routers that have one it is
// dropped, in any order and with any number of them.
func TestMergeRouterDocsMedianWithThree(t *testing.T) {
	mk := func(m *float64) *RouterStatusDoc {
		return &RouterStatusDoc{Version: 1, RouterNumbers: RouterNumbers{CountingSince: "2026-12-10T10:00:00Z", Servers: map[string]RouterServerNumbers{
			"s": {Reasons: map[string]uint64{}, FreshWait: &RouterFreshWait{LimitMS: 100, Statements: 1, MedianWaitMS: m}}}}}
	}
	for name, c := range map[string]struct {
		docs []*RouterStatusDoc
		want string
	}{
		"three with one":       {[]*RouterStatusDoc{mk(ptrF(1)), mk(ptrF(2)), mk(ptrF(900))}, "<nil>"},
		"two with one":         {[]*RouterStatusDoc{mk(ptrF(1)), mk(ptrF(2))}, "<nil>"},
		"one of three has one": {[]*RouterStatusDoc{mk(nil), mk(ptrF(7)), mk(nil)}, "7"},
		"two of three":         {[]*RouterStatusDoc{mk(nil), mk(ptrF(7)), mk(ptrF(3))}, "<nil>"},
	} {
		got, _ := mergeRouterDocs(c.docs)
		m := got.Servers["s"].FreshWait.MedianWaitMS
		s := "<nil>"
		if m != nil {
			s = fmt.Sprint(*m)
		}
		if s != c.want || got.Servers["s"].FreshWait.Statements != uint64(len(c.docs)) {
			t.Errorf("%s: median %s, statements %d; want %s", name, s, got.Servers["s"].FreshWait.Statements, c.want)
		}
	}
}

// Readiness not known is said with its real reason: only a 404 is a router
// older than readiness.
func TestRouterFleetReadyzReasons(t *testing.T) {
	doc := routerDoc(t, "2026-12-10T10:00:00Z", map[string]RouterServerNumbers{})
	r404 := &fakeRouter{doc: doc}
	r500 := &fakeRouter{doc: doc, readyCode: 500}
	slow := &fakeRouter{doc: doc, readyCode: 200, readyDelay: 10 * time.Second}
	list, _ := ParseRouterURLs(r404.server(t).URL + "," + r500.server(t).URL + "," + slow.server(t).URL)
	v := (&Server{routerURL: list}).routerView(context.Background())
	want := []string{"it has no /readyz: it is older than readiness", "its /readyz answered HTTP 500", "its /readyz gave no answer within"}
	for i, w := range want {
		if r := v.Routers[i]; r.State != routerStateUnknown || !strings.HasPrefix(r.ReadyUnknown, w) {
			t.Errorf("router %d: %s %q, want unknown with %q", i, r.State, r.ReadyUnknown, w)
		}
	}
}

// A pg-router whose counts are not of a shape this console reads is said so,
// never listed as one that finished nothing, and left out of the total.
func TestPGRouterFleetCountsUnreadable(t *testing.T) {
	odd := `{"version":1,"listen":":5433","counting_since":"2026-12-10T10:00:00Z","servers":{"p":{"copy":5,"source":1,"refused":0,"reasons":{},"answers":[]}},"per_server_mode":true}`
	good := `{"version":1,"listen":":5433","counting_since":"2026-12-10T10:00:00Z","instance":"pg-b","servers":{"p":{"copy":1,"source":0,"refused":0,"reasons":{},"answers":{"copy":{"count":1}}}},"per_server_mode":true}`
	a, b := &fakeRouter{readyCode: 200, doc: odd}, &fakeRouter{readyCode: 200, doc: good}
	list, _ := ParseRouterURLs(a.server(t).URL + "," + b.server(t).URL)
	v := (&Server{pgRouterURL: list}).pgRouterView(context.Background())
	r := v.Routers[0]
	if !r.CountsUnknown || !strings.Contains(r.Error, "could not be read") || r.Statements != 0 || v.RoutersTotal == nil || v.RoutersTotal.Statements != 1 {
		t.Errorf("unreadable counts: %+v, total %+v", r, v.RoutersTotal)
	}
	if v.Status == nil {
		t.Errorf("its modes were readable and are shown")
	}
}
