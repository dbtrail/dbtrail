package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// #3637: the MySQL router's status is asked with the token when one is set,
// with none otherwise, and a 401 or 403 is said with what to set, never with
// the token.
func TestFetchRouterStatus_token(t *testing.T) {
	var got string
	code := http.StatusOK
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		if code != http.StatusOK {
			http.Error(w, "no", code)
			return
		}
		w.Write([]byte(`{"version":1,"servers":{},"counting_since":"2026-12-12T00:00:00Z"}`))
	}))
	defer ts.Close()
	client := newRouterClient(routerStatusTimeout)

	if _, err := fetchRouterStatus(context.Background(), client, ts.URL+"/status", "tok-3637"); err != nil || got != "Bearer tok-3637" {
		t.Errorf("with a token: Authorization %q, %v", got, err)
	}
	if _, err := fetchRouterStatus(context.Background(), client, ts.URL+"/status", ""); err != nil || got != "" {
		t.Errorf("with none: Authorization %q, %v", got, err)
	}
	for c, want := range map[int][]string{
		http.StatusUnauthorized: {"HTTP 401", "BINTRAIL_CONSOLE_ROUTER_TOKEN", "BINTRAIL_ROUTER_STATUS_TOKEN"},
		http.StatusForbidden:    {"HTTP 403", "beyond its own machine", "BINTRAIL_ROUTER_STATUS_TOKEN", "BINTRAIL_CONSOLE_ROUTER_TOKEN", "its log says"},
	} {
		code = c
		_, err := fetchRouterStatus(context.Background(), client, ts.URL+"/status", "tok-3637")
		if err == nil {
			t.Fatalf("%d: no error", c)
		}
		for _, w := range want {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%d: no %q in %q", c, w, err)
			}
		}
		if strings.Contains(err.Error(), "tok-3637") || strings.Contains(err.Error(), "PG_ROUTER") {
			t.Errorf("%d: %q repeats the token or names the PostgreSQL router's", c, err)
		}
	}
}

// #3637: with a list of routers (router_fleet.go), every router is asked
// with the token too, not only the one address of routerView.
func TestRouterFleetView_sendsTheToken(t *testing.T) {
	servers := map[string]RouterServerNumbers{"s1": {Copy: 1, Reasons: map[string]uint64{}, Answers: map[string]RouteAnswers{"copy": {Count: 1}}}}
	a := &fakeRouter{readyCode: 200, readyBody: `{"ready":true}`, doc: routerDocID(t, "proc-a", "2026-12-10T10:00:00Z", servers)}
	b := &fakeRouter{readyCode: 200, readyBody: `{"ready":true}`, doc: routerDocID(t, "proc-b", "2026-12-10T10:00:00Z", servers)}
	list, err := ParseRouterURLs(a.server(t).URL + "," + b.server(t).URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{"fleet-tok", ""} {
		v := (&Server{routerURL: list, routerToken: tok}).routerView(context.Background())
		if len(v.Routers) != 2 {
			t.Fatalf("token %q: routers %+v", tok, v.Routers)
		}
		want := ""
		if tok != "" {
			want = "Bearer " + tok
		}
		for name, f := range map[string]*fakeRouter{"first": a, "second": b} {
			if got, _ := f.auth.Load().(string); got != want {
				t.Errorf("token %q: the %s router was asked with Authorization %q, want %q", tok, name, got, want)
			}
		}
	}
}
