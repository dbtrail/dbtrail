package streamrun

import (
	"net"
	"net/http"
	"testing"

	"github.com/dbtrail/dbtrail/internal/observe"
)

// The metrics page watch, the routers and bintrail stream share serves Go's
// profiles only when BINTRAIL_DEBUG_PPROF is on (#3443), beside the routes a
// caller adds.
func TestMetricsServerDebugProfiles_3443(t *testing.T) {
	for _, c := range []struct {
		value string
		want  int
	}{{"", http.StatusNotFound}, {"true", http.StatusOK}} {
		t.Setenv(observe.DebugProfilesEnv, c.value)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		ln.Close()
		stop, err := StartMetricsServerWith(addr, map[string]http.Handler{
			"GET /status": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }),
		})
		if err != nil {
			t.Fatal(err)
		}
		for path, want := range map[string]int{"/debug/pprof/heap": c.want, "/metrics": http.StatusOK, "/status": http.StatusNoContent} {
			resp, err := http.Get("http://" + addr + path)
			if err != nil {
				stop()
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != want {
				t.Errorf("%s=%q: %s status %d, want %d", observe.DebugProfilesEnv, c.value, path, resp.StatusCode, want)
			}
		}
		stop()
	}
}
