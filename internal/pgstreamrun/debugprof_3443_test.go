package pgstreamrun

import (
	"net/http"
	"testing"

	"github.com/dbtrail/dbtrail/internal/observe"
)

// The PostgreSQL capture's metrics page serves Go's profiles only when
// BINTRAIL_DEBUG_PPROF is on (#3443).
func TestMetricsServerDebugProfiles_3443(t *testing.T) {
	for _, c := range []struct {
		value string
		want  int
	}{{"", http.StatusNotFound}, {"1", http.StatusOK}} {
		t.Setenv(observe.DebugProfilesEnv, c.value)
		addr := serveMetrics(t)
		resp, err := http.Get("http://" + addr + "/debug/pprof/heap")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("%s=%q: /debug/pprof/heap status %d, want %d", observe.DebugProfilesEnv, c.value, resp.StatusCode, c.want)
		}
		scrapeMetrics(t, addr) // the metrics are still there
	}
}
