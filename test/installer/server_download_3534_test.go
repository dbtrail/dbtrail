package installer

import (
	"strconv"
	"strings"
	"testing"
)

// #3534: one short outage of the history store's download service failed the
// install, as curl --retry 3 gave up within seconds. A failure that usually
// passes on its own (an HTTP 408, 429 or 5xx, a connection refused, cut or
// stalled) is tried again for about a minute and a half at each address; one
// that does not (a 404, a full disk) is not. When every address only failed
// that way, the error says the download service did not answer and that
// running the same command again is enough.

const (
	hsFirstTry  = "curl https://dev.mysql.com/get/Downloads/MySQL-8.4/" + hsTop + ".tar.xz"
	hsSecondTry = "curl https://downloads.mysql.com/archives/get/p/23/file/" + hsTop + ".tar.xz"
	hsBusyMsg   = "the history store's download service did not answer"
	// The tries, not a time: a try that does not connect or stalls takes up
	// to 30 or 60 seconds of its own on top of the waits.
	hsTriedMsg = "(each of its addresses was tried 6 times)."
	hsRerunMsg = "Run the same command again in a few minutes; nothing needs to be undone first."
	hsGoneMsg  = "could not download the history store (the addresses tried are in"
)

// waits are the seconds of each sleep the run asked for, in order.
func waits(t *testing.T, calls string) []int {
	t.Helper()
	var out []int
	for _, line := range strings.Split(calls, "\n") {
		s, ok := strings.CutPrefix(line, "sleep ")
		if !ok {
			continue
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatalf("a sleep of %q", s)
		}
		out = append(out, n)
	}
	return out
}

func tries(calls, addr string) int {
	n := 0
	for _, line := range strings.Split(calls, "\n") {
		if line == addr {
			n++
		}
	}
	return n
}

func TestServerInstaller_aShortOutageOfTheDownloadIsWaitedOut(t *testing.T) {
	for _, c := range []struct{ name, answers string }{
		{"one 502", "502 200"},
		{"a cut", "cut 200"},
		{"a 503 then a 429", "503 429 200"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := mustInstall(t, newServerRoot(t), "STUB_HS_ANSWERS="+c.answers)
			want := len(strings.Fields(c.answers))
			if got := tries(r.calls, hsFirstTry); got != want {
				t.Errorf("the first address was tried %d times, want %d:\n%s", got, want, r.calls)
			}
			if tries(r.calls, hsSecondTry) != 0 {
				t.Errorf("the second address was tried although the first one answered")
			}
			if got := waits(t, r.calls); len(got) != want-1 || got[0] != 5 {
				t.Errorf("waits %v, want %d of them starting at 5 seconds", got, want-1)
			}
			if !strings.Contains(r.out, "the download did not answer; trying again in 5 seconds") {
				t.Errorf("the wait is not said on the screen:\n%s", r.out)
			}
			if !r.exists("opt/dbtrail-history/8.4.9/bin/mysqld") {
				t.Errorf("the history store is not installed")
			}
		})
	}
}

// Every address answering 5xx for the whole time is said in words, and a
// second run on the same machine finishes the install.
func TestServerInstaller_aLongOutageIsSaidAndARerunFinishes(t *testing.T) {
	root := newServerRoot(t)
	r := installServer(t, root, "STUB_HS_ANSWERS=502")
	if !r.failed {
		t.Fatalf("the install did not fail:\n%s", r.out)
	}
	if strings.Contains(r.out, "tried for") {
		t.Errorf("the error promises a time:\n%s", r.out)
	}
	for _, s := range []string{hsBusyMsg, hsTriedMsg, hsRerunMsg, "/var/log/dbtrail-install.log"} {
		if !strings.Contains(r.out, s) {
			t.Errorf("the error does not say %q:\n%s", s, r.out)
		}
	}
	if strings.Contains(r.out, hsGoneMsg) {
		t.Errorf("an outage is reported as a missing file:\n%s", r.out)
	}
	if a, b := tries(r.calls, hsFirstTry), tries(r.calls, hsSecondTry); a != 6 || b != 6 {
		t.Errorf("tried %d and %d times, want 6 at each address", a, b)
	}
	w := waits(t, r.calls)
	if len(w) != 10 {
		t.Fatalf("waits %v, want 5 at each address", w)
	}
	// About a minute and a half per address, never more than two minutes.
	for i, half := range [][]int{w[:5], w[5:]} {
		sum := 0
		for _, s := range half {
			sum += s
		}
		if sum < 60 || sum > 120 {
			t.Errorf("address %d waits %v, %d seconds in all", i+1, half, sum)
		}
	}
	if r.exists("opt/dbtrail-history/8.4.9") || r.exists("var/lib/dbtrail-history") || r.exists("etc/dbtrail-history/state") {
		t.Errorf("the failed run left part of the history store behind")
	}
	// The same command again, once the service answers.
	mustInstall(t, root)
}

// A 404 is not an outage: the next address is tried at once, as the second
// one is where an older version stays once a newer one is out.
func TestServerInstaller_aMissingFileIsNotWaitedFor(t *testing.T) {
	r := mustInstall(t, newServerRoot(t), "STUB_HS_ANSWERS=404 200")
	if a, b := tries(r.calls, hsFirstTry), tries(r.calls, hsSecondTry); a != 1 || b != 1 {
		t.Errorf("tried %d and %d times, want once at each address", a, b)
	}
	if w := waits(t, r.calls); len(w) != 0 {
		t.Errorf("a 404 was waited on: %v", w)
	}

	r = installServer(t, newServerRoot(t), "STUB_HS_ANSWERS=404")
	if !r.failed || !strings.Contains(r.out, hsGoneMsg) || strings.Contains(r.out, hsBusyMsg) {
		t.Errorf("a 404 at both addresses is not reported as a missing file:\n%s", r.out)
	}
	if w := waits(t, r.calls); len(w) != 0 {
		t.Errorf("a 404 was waited on: %v", w)
	}

	// One address down and the other without the file: not an outage alone,
	// so the error does not promise that a re-run is enough.
	r = installServer(t, newServerRoot(t), "STUB_HS_ANSWERS=502 502 502 502 502 502 404")
	if !r.failed || !strings.Contains(r.out, hsGoneMsg) || strings.Contains(r.out, hsBusyMsg) {
		t.Errorf("a 502 then a 404 is reported as an outage:\n%s", r.out)
	}
}

// A file that cannot be written is no outage either: tried once, and said.
func TestServerInstaller_aFullDiskIsNotWaitedFor(t *testing.T) {
	r := installServer(t, newServerRoot(t), "STUB_HS_ANSWERS=full")
	if !r.failed || !strings.Contains(r.out, "is that disk full?") || strings.Contains(r.out, hsBusyMsg) {
		t.Errorf("a full disk is not said:\n%s", r.out)
	}
	if a, b := tries(r.calls, hsFirstTry), tries(r.calls, hsSecondTry); a != 1 || b != 0 {
		t.Errorf("tried %d and %d times, want once at the first address", a, b)
	}
	if w := waits(t, r.calls); len(w) != 0 {
		t.Errorf("a full disk was waited on: %v", w)
	}
}

// The download gives up on a connection that does not open or stalls (a hung
// one waited forever before), but never on a slow one that still moves: no
// time limit on the whole 820 MB.
func TestServerInstaller_aStalledDownloadIsCut(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	seen := false
	for _, line := range strings.Split(r.calls, "\n") {
		if !strings.HasPrefix(line, "curlflags ") || !strings.Contains(line, ".tar.xz") {
			continue
		}
		seen = true
		for _, f := range []string{"--connect-timeout ", "--speed-limit ", "--speed-time "} {
			if !strings.Contains(line, f) {
				t.Errorf("the download has no %s: %s", f, line)
			}
		}
		for _, f := range []string{"--max-time", "--retry"} {
			if strings.Contains(line, f) {
				t.Errorf("the download has %s: %s", f, line)
			}
		}
	}
	if !seen {
		t.Fatalf("no download of the history store:\n%s", r.calls)
	}
}
