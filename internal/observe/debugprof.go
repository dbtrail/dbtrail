package observe

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
)

// Go's own profiles of the process, on the page its metrics are already on
// (#3443). Off unless DebugProfilesEnv is true.
//
// They show where the process's Go memory is held, by the line that
// allocated it (heap, allocs), and what every goroutine is doing
// (goroutine): what a memory measurement needs and /metrics does not say.
// Read with `go tool pprof http://<metrics address>/debug/pprof/heap`.
//
// net/http/pprof is not imported: importing it registers its handlers on
// http.DefaultServeMux in every program that links this package, and a
// program that serves that mux would expose them without being asked. These
// handlers are mounted on the one mux given, and only when asked for.

// DebugProfilesEnv turns the profiles on: 1 or true.
const DebugProfilesEnv = "BINTRAIL_DEBUG_PPROF"

// debugProfiles are the profiles served, by name.
var debugProfiles = []string{"heap", "allocs", "goroutine", "threadcreate", "block", "mutex"}

// DebugProfilesOn reads DebugProfilesEnv. A value that is not a boolean is
// off, and says so.
func DebugProfilesOn(logger *slog.Logger) bool {
	v := strings.TrimSpace(os.Getenv(DebugProfilesEnv))
	if v == "" {
		return false
	}
	on, err := strconv.ParseBool(v)
	if err != nil {
		if logger != nil {
			logger.Warn("Go profiles stay off: the value is not 1, true, 0 or false", "setting", DebugProfilesEnv, "value", v)
		}
		return false
	}
	return on
}

// MountDebugProfiles adds /debug/pprof/<name> to mux when DebugProfilesEnv
// is on, and reports whether it did. ?debug=1 answers in text; ?gc=1 runs a
// garbage collection before a heap profile, so it shows what is live now.
func MountDebugProfiles(mux *http.ServeMux, logger *slog.Logger) bool {
	if !DebugProfilesOn(logger) {
		return false
	}
	mux.HandleFunc("GET /debug/pprof/{name}", serveDebugProfile)
	if logger != nil {
		logger.Info("Go profiles are served beside the metrics", "path", "/debug/pprof/{"+strings.Join(debugProfiles, ",")+"}", "setting", DebugProfilesEnv)
	}
	return true
}

func serveDebugProfile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	known := false
	for _, n := range debugProfiles {
		known = known || n == name
	}
	p := pprof.Lookup(name)
	if !known || p == nil {
		http.Error(w, fmt.Sprintf("no profile %q; there are: %s", name, strings.Join(debugProfiles, ", ")), http.StatusNotFound)
		return
	}
	debug, _ := strconv.Atoi(r.URL.Query().Get("debug"))
	if name == "heap" && r.URL.Query().Get("gc") == "1" {
		runtime.GC()
	}
	if debug > 0 {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, name))
	}
	if err := p.WriteTo(w, debug); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
