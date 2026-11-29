package console

import (
	"encoding/json"
	"strings"
	"testing"
)

// portCertPanelJS draws the Connect a SQL client panel and returns all its
// text, <code> included.
const portCertPanelJS = `
const all = (n) => !n ? "" : typeof n === "string" ? n : n.nodeType === 3 ? n.textContent : (n._text || "") + " " + (n.children || []).map(all).join(" ");
const run = (s) => vm.runInContext(s, ctx);
run('currentServer = "s1"; defaultServerId = "s1"; capsKnown = true; capsCache = { monitor: true };');
const servers = [{ id: "s1", name: "shop", kind: "registry" }];
const fb = JSON.parse(process.argv[4]);
const out = {};
out.with = all(run("sqlClientPanel")(servers, fb.with, "", null, {}));
out.without = all(run("sqlClientPanel")(servers, fb.without, "", null, {}));
console.log(JSON.stringify(out));
`

// TestSQLPanelShowsThePortCertificate (#3257): the panel gives the
// fingerprint of the certificate DBTrail made for the port, and how to have
// a client check it; with no certificate made, it says nothing of one.
func TestSQLPanelShowsThePortCertificate(t *testing.T) {
	dir := t.TempDir()
	if _, err := EnsurePortCert(dir); err != nil {
		t.Fatal(err)
	}
	with := (&Server{flashback: flashbackState{startup: true, listen: ":3308"}, portCertDir: dir}).flashbackStatus()
	if with.TLSFingerprint == "" {
		t.Fatal("no fingerprint in the port's status")
	}
	fb, err := json.Marshal(map[string]flashbackStatusDTO{
		"with":    with,
		"without": (&Server{flashback: flashbackState{startup: true, listen: ":3308"}}).flashbackStatus(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	raw := runNodeConnectArgs(t, renderHarnessJS+portCertPanelJS, string(fb))
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	text := strings.Join(strings.Fields(got["with"]), " ")
	t.Logf("panel: %s", text)
	for _, want := range []string{with.TLSFingerprint, "bintrail-console port cert > dbtrail-port.pem", "--ssl-mode=VERIFY_CA --ssl-ca=dbtrail-port.pem", "nobody in the middle"} {
		if !strings.Contains(text, want) {
			t.Errorf("the panel does not say %q", want)
		}
	}
	if strings.Contains(strings.ToLower(text), "skip-verify") {
		t.Error("the panel suggests skipping verification")
	}
	if strings.Contains(got["without"], "SHA-256") {
		t.Error("with no certificate made, the panel names a fingerprint")
	}
}
