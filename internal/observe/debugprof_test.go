package observe

import (
	"bytes"
	"compress/gzip"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Go's profiles beside the metrics (#3443): off unless BINTRAIL_DEBUG_PPROF
// is a true boolean.

func TestDebugProfilesOn_3443(t *testing.T) {
	for _, c := range []struct {
		value string
		on    bool
		warns bool
	}{
		{"", false, false},
		{"   ", false, false},
		{"0", false, false},
		{"false", false, false},
		{"FALSE", false, false},
		{"1", true, false},
		{"true", true, false},
		{"TRUE", true, false},
		{" 1 ", true, false},
		{"yes", false, true},
		{"off", false, true},
		{"2", false, true},
	} {
		t.Run(c.value, func(t *testing.T) {
			t.Setenv(DebugProfilesEnv, c.value)
			var log bytes.Buffer
			got := DebugProfilesOn(slog.New(slog.NewTextHandler(&log, nil)))
			if got != c.on {
				t.Errorf("%s=%q: on = %v, want %v", DebugProfilesEnv, c.value, got, c.on)
			}
			if warned := strings.Contains(log.String(), "level=WARN"); warned != c.warns {
				t.Errorf("%s=%q: warned = %v, want %v; log:\n%s", DebugProfilesEnv, c.value, warned, c.warns, log.String())
			}
			if c.warns && !strings.Contains(log.String(), DebugProfilesEnv) {
				t.Errorf("the warning does not name the setting:\n%s", log.String())
			}
		})
	}
}

// get serves one request through a mux the way the metrics servers build it.
func get(t *testing.T, mux *http.ServeMux, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestMountDebugProfilesOffServesNothing_3443(t *testing.T) {
	t.Setenv(DebugProfilesEnv, "")
	mux := http.NewServeMux()
	if MountDebugProfiles(mux, Nop()) {
		t.Fatal("mounted with the setting unset")
	}
	if rec := get(t, mux, "/debug/pprof/heap"); rec.Code != http.StatusNotFound {
		t.Errorf("/debug/pprof/heap with the setting unset: status %d, want 404", rec.Code)
	}
}

func TestMountDebugProfilesOn_3443(t *testing.T) {
	t.Setenv(DebugProfilesEnv, "1")
	mux := http.NewServeMux()
	if !MountDebugProfiles(mux, Nop()) {
		t.Fatal("not mounted with the setting on")
	}
	// The binary form, as go tool pprof reads it: gzip-compressed protobuf.
	for _, name := range []string{"heap", "allocs", "goroutine"} {
		rec := get(t, mux, "/debug/pprof/"+name)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", name, rec.Code, rec.Body.String())
		}
		zr, err := gzip.NewReader(rec.Body)
		if err != nil {
			t.Fatalf("%s: not gzip, so not a pprof profile: %v", name, err)
		}
		if b, err := io.ReadAll(zr); err != nil || len(b) == 0 {
			t.Fatalf("%s: an empty or broken profile (%d bytes, %v)", name, len(b), err)
		}
	}
	// The text form, with a collection first.
	rec := get(t, mux, "/debug/pprof/heap?debug=1&gc=1")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "heap profile:") {
		t.Errorf("heap?debug=1: status %d, body starts %q", rec.Code, firstBytes(rec.Body.String()))
	}
	if !strings.Contains(rec.Body.String(), "# HeapInuse") {
		t.Errorf("heap?debug=1 lacks the runtime's memory statistics")
	}
	// A name that is not a profile.
	if rec := get(t, mux, "/debug/pprof/cmdline"); rec.Code != http.StatusNotFound {
		t.Errorf("/debug/pprof/cmdline: status %d, want 404 (the command line is not served)", rec.Code)
	}
}

// Nothing is registered on http.DefaultServeMux, which net/http/pprof would
// do on import in every program that links this package.
func TestDebugProfilesNeverOnTheDefaultMux_3443(t *testing.T) {
	t.Setenv(DebugProfilesEnv, "1")
	MountDebugProfiles(http.NewServeMux(), Nop())
	_, pattern := http.DefaultServeMux.Handler(httptest.NewRequest(http.MethodGet, "/debug/pprof/heap", nil))
	if pattern != "" {
		t.Errorf("http.DefaultServeMux answers /debug/pprof/heap with pattern %q", pattern)
	}
}

func firstBytes(s string) string {
	if len(s) > 80 {
		return s[:80]
	}
	return s
}
