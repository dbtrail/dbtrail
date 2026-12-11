package console

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// #3549 on the console. A MySQL capture that receives nothing from its source
// reads failed and retrying with the code source_lost, while its run stays
// alive and reconnects by itself. So the console treats it as live: its row
// offers Stop (Start does nothing for it), its source is not changed or
// deleted under it, and no button or fix sends the operator to Start. A failed
// capture without the code (a PostgreSQL outage, any failed run) is unchanged.

const sourceLostText = "no data from the source (since 2026-12-11T14:28:38Z): the connection to the source is lost and reconnecting fails: dial tcp 127.0.0.1:23306: connect: connection refused. Capture reconnects by itself and resumes from where it stopped when the source is back (retrying)"

func sourceLostStatus(text string) MonitorStatus {
	return MonitorStatus{State: "failed", Retrying: true, ErrorCode: MonitorErrSourceLost, LastError: text,
		Since: "2026-12-11T14:28:38Z", SourceConnected: true}
}

func TestSourceLostEditAndDelete_3549(t *testing.T) {
	for _, c := range []struct {
		name    string
		st      MonitorStatus
		refused bool
	}{
		{"source lost: the run is alive", sourceLostStatus(sourceLostText), true},
		{"failed and retrying, no code (a PostgreSQL outage)", MonitorStatus{State: "failed", Retrying: true, LastError: "the PostgreSQL source cannot be reached (retrying)"}, false},
		{"failed, another code", MonitorStatus{State: "failed", Retrying: true, ErrorCode: MonitorErrSameReplicationID}, false},
	} {
		srv, ctrl := newSupervisorServer(t)
		e, err := srv.cm.reg.Add(ServerEntry{Name: "shop", DSN: "u:p@tcp(idx:3306)/i", SourceDSN: "repl:pw@tcp(db1:3306)/"})
		if err != nil {
			t.Fatal(err)
		}
		ctrl.status = c.st
		rec, out := doServersReq(t, srv, "PATCH", "/api/servers/"+e.ID, `{"source_host":"db2"}`)
		if c.refused && (rec.Code != 409 || !strings.Contains(string(out), "being monitored")) {
			t.Errorf("%s: a change of the source answered %d %s, want 409", c.name, rec.Code, out)
		}
		if !c.refused && rec.Code != 200 {
			t.Errorf("%s: a change of the source answered %d %s, want 200", c.name, rec.Code, out)
		}
		rec, out = doServersReq(t, srv, "DELETE", "/api/servers/"+e.ID, "")
		if c.refused && rec.Code != 409 {
			t.Errorf("%s: a delete answered %d %s, want 409", c.name, rec.Code, out)
		}
		if !c.refused && rec.Code != 204 {
			t.Errorf("%s: a delete answered %d %s, want 204", c.name, rec.Code, out)
		}
	}
}

func TestFirstRunSourceLost_3549(t *testing.T) {
	yes := true
	step := func(st MonitorStatus) FirstRunStep {
		for _, s := range firstRunSteps(firstRunInput{Monitor: st, IndexExists: &yes}).Steps {
			if s.State == firstRunFailed {
				return s
			}
		}
		t.Fatalf("no failed step for %+v", st)
		return FirstRunStep{}
	}
	lost := step(sourceLostStatus(sourceLostText))
	if lost.Fix != sourceLostFix || lost.Detail != sourceLostText || strings.Contains(lost.Fix, "press Start on this server in Servers to") {
		t.Errorf("source lost: detail %q fix %q", lost.Detail, lost.Fix)
	}
	plain := step(MonitorStatus{State: "failed", Retrying: true, LastError: "boom (retrying)"})
	if !strings.HasPrefix(plain.Fix, "Capture retries on its own. Fix the cause above, or press Start") {
		t.Errorf("a failed run without the code changed its fix: %q", plain.Fix)
	}
}

// The page says the daemon's fix for the code in its own card: one text.
// Saving the server's form does not press Start for a live capture either.
func TestSourceLostFixIsOneText_3549(t *testing.T) {
	js := readAsset(t, "app.js")
	if save := jsFunctionBody(t, js, "saveServer"); !strings.Contains(save, "!monitorRowLive(saved)") {
		t.Error("saveServer starts a capture whose source is lost: Start does nothing for it, and the form reads as failed startup checks")
	}
	if !strings.Contains(sourceLostFix, "password changed") {
		t.Errorf("the fix names only a moved source: %q", sourceLostFix)
	}
	if want := "const SOURCE_LOST_FIX = " + mustJSON(t, sourceLostFix) + ";"; !strings.Contains(js, want) {
		t.Errorf("app.js does not say the daemon's fix for source_lost:\n  want %s", want)
	}
	for _, bad := range []string{"—", "–"} {
		if strings.Contains(sourceLostFix, bad) {
			t.Errorf("the fix holds %q", bad)
		}
	}
}

func TestSourceLostOnScreen_3549(t *testing.T) {
	node := nodeOrSkip(t)
	appJS, err := filepath.Abs("assets/app.js")
	if err != nil {
		t.Fatal(err)
	}

	// The Overview card, through the real model and painter.
	type c = map[string]any
	input := func(st MonitorStatus) c {
		var mon c
		if err := json.Unmarshal([]byte(mustJSON(t, st)), &mon); err != nil {
			t.Fatal(err)
		}
		return c{"input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "delta_to": "2026-12-11 14:28:30"},
			"baselines": c{},
			"server":    c{"id": "a", "kind": "registry", "has_source": true, "monitor_state": st.State},
			"monitor":   mon,
			"schema":    c{"state": "idle"}, "uncaptured": c{}}}
	}
	denied := strings.Replace(sourceLostText, "dial tcp 127.0.0.1:23306: connect: connection refused",
		"handleAuthResult: ERROR 1045 (28000): Access denied for user 'dbtrail'@'172.17.0.1' (using password: YES)", 1)
	cases := map[string]c{
		"lost":         input(sourceLostStatus(sourceLostText)),
		"lost-denied":  input(sourceLostStatus(denied)),
		"pg-retrying":  input(MonitorStatus{State: "failed", Retrying: true, Since: "2026-12-11T14:28:38Z", LastError: "the PostgreSQL source cannot be reached: dial tcp: connection refused (retrying)"}),
	}
	arg, err := json.Marshal(cases)
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + strings.Replace(flowHarnessJS, `cardOnScreen: find(sec, "flow-card").length,`,
		`cardOnScreen: find(sec, "flow-card").length,
    keys: m.cards.map((k) => k.key),`, 1)
	if !strings.Contains(script, "keys:") {
		t.Fatal("the flow harness changed shape; the keys are not read back")
	}
	path := filepath.Join(t.TempDir(), "card3549.js")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS, string(arg)).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var cards map[string]struct {
		flowOut
		Keys []string
	}
	if err := json.Unmarshal(raw, &cards); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	for name, o := range cards {
		if len(o.Cards) != 1 || o.Cards[0].Kind != "capture-failed" {
			t.Fatalf("%s: cards = %+v", name, o.Cards)
		}
		t.Logf("%s card: %q lines %q buttons %v key %v", name, o.Cards[0].Title, o.Cards[0].Lines, o.Buttons, o.Keys)
	}
	lost := cards["lost"]
	if !strings.HasPrefix(lost.Cards[0].Title, "Capture cannot reach the source, and keeps reconnecting") {
		t.Errorf("lost: title %q says stopped while capture keeps reconnecting", lost.Cards[0].Title)
	}
	// The drawing's capture piece (not the card, which says it too).
	drawn := false
	for _, p := range lost.Pieces {
		if p.Line == "reconnecting" {
			drawn = true
		}
		if p.Line == "stopped" {
			t.Errorf("lost: the flow drawing says stopped: %+v", p)
		}
	}
	if !drawn {
		t.Errorf("lost: the flow drawing does not say reconnecting: %+v", lost.Pieces)
	}
	if !strings.HasPrefix(cards["pg-retrying"].Cards[0].Title, "Capture stopped") {
		t.Errorf("a failed capture without the code changed its title: %q", cards["pg-retrying"].Cards[0].Title)
	}
	if got := lost.Cards[0].Lines; len(got) != 2 || got[0] != sourceLostText || got[1] != sourceLostFix {
		t.Errorf("lost: lines = %q", got)
	}
	if hasLabel(lost.Buttons, "Start") || !hasLabel(lost.Buttons, "Details") {
		t.Errorf("lost: buttons %v; Start does nothing for a capture whose run is alive", lost.Buttons)
	}
	// The reason follows the client's latest error; the outage is the same,
	// so a card closed once stays closed.
	if len(lost.Keys) != 1 || len(cards["lost-denied"].Keys) != 1 || lost.Keys[0] != cards["lost-denied"].Keys[0] {
		t.Errorf("the card's key follows the error text: %q then %q", lost.Keys, cards["lost-denied"].Keys)
	}
	pg := cards["pg-retrying"]
	if !hasLabel(pg.Buttons, "Start") || len(pg.Cards[0].Lines) != 1 {
		t.Errorf("a failed capture without the code changed: lines %q buttons %v", pg.Cards[0].Lines, pg.Buttons)
	}

	// The server row's button and chip, and the first-run card.
	yes := true
	report := func(st MonitorStatus) string {
		return mustJSON(t, firstRunSteps(firstRunInput{Monitor: st, IndexExists: &yes}))
	}
	row := func(st MonitorStatus) string {
		var dto map[string]any
		if err := json.Unmarshal([]byte(mustJSON(t, serverDTO{ID: "a", Kind: "registry", HasSource: true, SourceHost: "db1", SourceUser: "dbtrail",
			MonitorState: st.State, MonitorErrorCode: st.ErrorCode, Editable: true, Deletable: true})), &dto); err != nil {
			t.Fatal(err)
		}
		return mustJSON(t, dto)
	}
	lostSt := sourceLostStatus(sourceLostText)
	pgSt := MonitorStatus{State: "failed", Retrying: true, LastError: "the PostgreSQL source cannot be reached (retrying)"}
	script = renderHarnessJS + `
document.importNode = (n) => n;
vm.runInContext("capsKnown = true; capsCache = { monitor: true, permissions: {} };", ctx);
const walk = (n, f) => { if (!n) return; f(n); for (const c of n.children || []) walk(c, f); };
const txt = (n) => (n.nodeType === 3 ? n.textContent : (n._text || "") + (n.children || []).map(txt).join(""));
const serverRow = vm.runInContext("serverRow", ctx);
const button = (s) => { let b = ""; walk(serverRow(s), (n) => { const t = txt(n); if (!b && n.tag === "button" && (t === "Stop" || t === "Start")) b = t; }); return b; };
const chip = vm.runInContext("monitorChip", ctx);
const tip = (s) => { const c = chip(s); return (c.attrs || {}).title || ""; };
const card = vm.runInContext("firstRunCard", ctx);
const fixes = (rep) => { const out = []; walk(card(rep), (n) => { if ((" " + (n.className || "") + " ").includes(" fr-fix ")) out.push(txt(n)); }); return out; };
console.log(JSON.stringify({
  lost: button(` + row(lostSt) + `), pg: button(` + row(pgSt) + `), running: button(` + row(MonitorStatus{State: "running"}) + `),
  stopped: button(` + row(MonitorStatus{State: "stopped"}) + `),
  chipLost: tip(` + row(lostSt) + `), fixLost: fixes(` + report(lostSt) + `),
  heroLost: vm.runInContext("snapshotHeroTone", ctx)({ snapshots: [{}] }, {}, ` + row(lostSt) + `).why,
  heroPG: vm.runInContext("snapshotHeroTone", ctx)({ snapshots: [{}] }, {}, ` + row(pgSt) + `).why }));
`
	path = filepath.Join(t.TempDir(), "row3549.js")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err = exec.Command(node, path, appJS).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got struct {
		Lost, PG, Running, Stopped, ChipLost, HeroLost, HeroPG string
		FixLost                              []string
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode %q: %v", raw, err)
	}
	t.Logf("row buttons: lost %q pg %q running %q stopped %q; chip %q; first-run fix %q", got.Lost, got.PG, got.Running, got.Stopped, got.ChipLost, got.FixLost)
	if want := "Capture cannot reach the source and keeps reconnecting, so nothing new reaches the copy."; got.HeroLost != want {
		t.Errorf("snapshot summary = %q\n  want %q", got.HeroLost, want)
	}
	if got.HeroPG != "Capture is stopped, so nothing new reaches the copy." {
		t.Errorf("snapshot summary without the code changed: %q", got.HeroPG)
	}
	if got.Lost != "Stop" {
		t.Errorf("source lost: the row offers %q, want Stop: its run is alive and Start does nothing for it", got.Lost)
	}
	if got.PG != "Start" || got.Running != "Stop" || got.Stopped != "Start" {
		t.Errorf("rows without the code changed: pg %q running %q stopped %q", got.PG, got.Running, got.Stopped)
	}
	if want := "capture receives nothing from the source and reconnects on its own; it resumes where it stopped once the source answers"; got.ChipLost != want {
		t.Errorf("chip title = %q\n  want %q", got.ChipLost, want)
	}
	// The way to Servers follows the fix (the harness drops the space a
	// browser puts between them).
	if len(got.FixLost) != 1 || !strings.HasPrefix(got.FixLost[0], sourceLostFix) || !strings.HasSuffix(got.FixLost[0], "Open Servers ›") {
		t.Errorf("first-run fix = %q", got.FixLost)
	}
}
