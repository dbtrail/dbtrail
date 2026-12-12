package console

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// flowHarnessJS drives ovFlowModel (pure) and flowSection (paint) over the
// fake DOM. Each case is the raw payloads a page read would hand the model;
// the test reads back the seven pieces, the cards, and what the paint put
// on screen.
const flowHarnessJS = `
FakeEl.prototype.replaceWith = function () {};
const find = (n, cls, out = []) => { if (!n || !n.children) return out; if ((" " + n.className + " ").includes(" " + cls + " ")) out.push(n);
  for (const c of n.children) find(c, cls, out); return out; };
const text = (n) => (n ? n.textContent : "");
const model = (inp) => vm.runInContext("ovFlowModel", ctx)(inp);
const paint = (inp, pctx) => vm.runInContext("flowSection", ctx)(model(inp), pctx || { serverId: "a", registry: true, monitorCap: true });
vm.runInContext("capsCache = { monitor: true, permissions: {} };", ctx);
const cases = JSON.parse(process.argv[3]);
document.importNode = (n) => n;
const out = {};
for (const [name, c] of Object.entries(cases)) {
  const inp = Object.assign({ monitorCap: true, may: () => true }, c.input);
  if (c.deny) inp.may = (p) => !c.deny.includes(p);
  const m = model(inp);
  const sec = paint(inp, c.pctx);
  out[name] = {
    pieces: m.pieces.map((p) => ({ title: p.title, tone: p.tone, line: p.line, sub: p.sub, big: p.big || "", action: p.action ? p.action.label : "" })),
    cards: m.cards.map((k) => ({ kind: k.kind, title: k.title, lines: k.lines, actions: k.actions.map((a) => a.label) })),
    cut: m.cut ? m.cut.piece + "@" + m.cut.at : "",
    screen: text(sec),
    okClasses: find(sec, "ok").length,
    // the cards' buttons only, never a fix link; the strip carries no
    // action row of its own since #1950 (the use cards are the actions),
    // which "actions" and "ctaButtons" pin as empty
    buttons: find(sec, "flow-card").flatMap((k) => find(k, "btn")).map(text),
    fixLinks: find(sec, "flow-fix").map(text),
    cta: m.cta || "", viewsSQL: !!m.viewsSQL, actions: find(sec, "flow-actions").map(text), ctaButtons: find(sec, "flow-cta").map(text),
    verdict: find(sec, "flow-verdict").map(text).join("").trim(),
    cardOnScreen: find(sec, "flow-card").length,
  };
}
process.stdout.write(JSON.stringify(out));
`

type flowPiece struct {
	Title, Tone, Line, Sub, Big, Action string
}
type flowCardOut struct {
	Kind    string
	Title   string
	Lines   []string
	Actions []string
}
type flowOut struct {
	Pieces       []flowPiece
	Cards        []flowCardOut
	Cut          string
	Screen       string
	OkClasses    int
	Buttons      []string
	FixLinks     []string
	CTA          string `json:"cta"`
	ViewsSQL     bool   `json:"viewsSQL"`
	Verdict      string
	Actions      []string `json:"actions"`
	CTAButtons   []string `json:"ctaButtons"`
	CardOnScreen int
}

func TestOverviewFlowModel(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv(requireNodeEnv) != "" {
			t.Fatalf("%s is set and node is not on PATH", requireNodeEnv)
		}
		t.Skip("node is not installed")
	}
	appJS, err := filepath.Abs("assets/app.js")
	if err != nil {
		t.Fatal(err)
	}
	type c = map[string]any
	snap := c{"time": "2026-09-23 14:30:07", "age_hours": 0.083, "tables": []string{"a.b", "a.c"}, "kinds": []string{"dir", "s3"}}
	sched := c{"every": "5m", "runnable": true, "next_run": "2026-09-23T14:35:00Z"}
	registry := c{"id": "a", "kind": "registry", "has_source": true, "source_host": "db1"}
	// #2201: a copy written 54 s ago while capture is an hour behind.
	fresh := func(extra c) c {
		o := c{"time": "2026-09-23 14:59:06", "age_hours": 0.015, "tables": []string{"a.b"}, "kinds": []string{"dir"}}
		for k, v := range extra {
			o[k] = v
		}
		return o
	}
	behindCov := func(extra c) c {
		o := c{"freshness": "idle", "continuity": "ok", "lag_seconds": 3900, "delta_to": "2026-09-23 13:54:00", "capture": c{"state": "behind"}}
		for k, v := range extra {
			o[k] = v
		}
		return o
	}
	growing := c{"grown_seconds": 300, "over_seconds": 300}
	lagCase := func(cov c, snaps []any) c {
		return c{"input": c{"coverage": cov, "baselines": c{"configured": true, "snapshots": snaps, "schedule": sched},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}}
	}
	// #3612: the falling-behind card, per install and family.
	installCase := func(install string, pg bool) c {
		in := lagCase(behindCov(c{"lag_growth": growing}), []any{fresh(nil)})
		inp := in["input"].(c)
		if install != "" {
			inp["install"] = install
		}
		if pg {
			srv := c{}
			for k, v := range registry {
				srv[k] = v
			}
			srv["flavor"] = "postgres"
			inp["server"] = srv
		}
		return in
	}
	cases := map[string]c{
		"falling-kubernetes":    installCase("kubernetes", false),
		"falling-kubernetes-pg": installCase("kubernetes", true),
		"falling-container":     installCase("container", false),
		"falling-container-pg":  installCase("container", true),
		"falling-system":        installCase("system", false),
		"falling-system-pg":     installCase("system", true),
		"falling-unknown-pg":    installCase("", true),
		// A value this build does not know reads as unknown.
		"falling-other": installCase("nomad", false),
		// The data is as old as the newest change the copy holds, not as
		// young as its files: recorded by the update that wrote it...
		"lag-hour-recorded": lagCase(behindCov(nil), []any{fresh(c{"data_as_of": "2026-09-23 13:53:00"})}),
		// ...or, with nothing on record, at least as old as capture's lag.
		"lag-hour-unrecorded": lagCase(behindCov(nil), []any{fresh(nil)}),
		// The gap kept widening, and the source says capture is behind: say
		// so, and name the first things to check.
		"lag-growing-behind": lagCase(behindCov(c{"lag_growth": growing}), []any{fresh(nil)}),
		// Same, while capture is still reading new changes.
		"lag-growing-current": lagCase(c{"freshness": "current", "continuity": "ok", "lag_seconds": 200, "delta_to": "2026-09-23 14:56:00",
			"lag_growth": c{"grown_seconds": 150, "over_seconds": 300, "indexing": true}}, []any{fresh(nil)}),
		// Running, gap growing, nothing new indexed, source not asked: a
		// database that took one write and went quiet looks the same. No card.
		"lag-growing-current-quiet": lagCase(c{"freshness": "current", "continuity": "ok", "lag_seconds": 230, "delta_to": "2026-09-23 14:55:00",
			"lag_growth": c{"grown_seconds": 230, "over_seconds": 240}}, []any{fresh(nil)}),
		// The issue's case on a console that cannot ask the source (serve):
		// over five minutes behind (idle), still indexing, slower than the
		// source writes. The card.
		"lag-growing-idle-indexing": lagCase(c{"freshness": "idle", "continuity": "ok", "lag_seconds": 3900, "delta_to": "2026-09-23 13:54:00",
			"lag_growth": c{"grown_seconds": 225, "over_seconds": 300, "indexing": true}}, []any{fresh(nil)}),
		// An update from a full read that capture had not reached: it holds
		// the full read's instant (14:29), half an hour before its files.
		"update-after-full-read": lagCase(behindCov(c{"lag_seconds": 7200, "delta_to": "2026-09-23 12:59:00"}),
			[]any{fresh(c{"data_as_of": "2026-09-23 14:29:06"})}),
		// The coverage read failed: the record still dates the data.
		"recorded-coverage-down": {"input": c{"coverage": c{"continuity": "unavailable"}, "baselines": c{"configured": true, "snapshots": []any{fresh(c{"data_as_of": "2026-09-23 13:59:06"})}, "schedule": sched},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// Idle and the source not asked: a quiet database widens the same
		// gap. No card.
		"lag-growing-quiet": lagCase(c{"freshness": "idle", "continuity": "ok", "lag_seconds": 3900, "delta_to": "2026-09-23 13:54:00",
			"lag_growth": growing}, []any{fresh(nil)}),
		// Capture stopped: its own card and the cut say it; no second card.
		"lag-growing-stalled": lagCase(c{"freshness": "stalled", "continuity": "ok", "lag_seconds": 3900, "delta_to": "2026-09-23 13:54:00",
			"checkpoint_age_seconds": 900, "lag_growth": growing}, []any{fresh(nil)}),
		// The supervisor says capture failed while the index still looks
		// current: the break's card, never a second one.
		"lag-growing-failed": {"input": c{
			"coverage": c{"freshness": "current", "continuity": "ok", "lag_seconds": 200, "delta_to": "2026-09-23 14:56:00",
				"lag_growth": c{"grown_seconds": 150, "over_seconds": 300, "indexing": true}},
			"baselines": c{"configured": true, "snapshots": []any{fresh(nil)}, "schedule": sched},
			"server":    c{"id": "a", "kind": "registry", "has_source": true, "monitor_state": "failed"},
			"monitor":   c{"state": "failed", "last_error": "dial tcp: connection refused"},
			"schema":    c{"state": "idle"}, "uncaptured": c{}}},
		// Nothing written for three hours, the source says capture holds it
		// all, and the copy holds the newest change: the copy is current as
		// of its own instant.
		"quiet-up-to-date": lagCase(c{"freshness": "idle", "continuity": "ok", "lag_seconds": 10800, "delta_to": "2026-09-23 12:00:00",
			"capture": c{"state": "up_to_date"}}, []any{c{"time": "2026-09-23 14:30:07", "age_hours": 0.083, "tables": []string{"a.b"}, "data_as_of": "2026-09-23 12:00:00"}}),
		// A full read is current as of its own instant while capture lags.
		"full-read-ahead": lagCase(behindCov(c{"lag_seconds": 5400, "delta_to": "2026-09-23 13:30:00"}),
			[]any{c{"time": "2026-09-23 14:30:07", "age_hours": 0.083, "tables": []string{"a.b"}, "data_as_of": "2026-09-23 14:30:07"}}),
		// The source's clock runs five minutes ahead of this host: the lag
		// is clamped at zero, and the age is never negative.
		"skew-source-ahead": lagCase(c{"freshness": "current", "continuity": "ok", "lag_seconds": 0, "delta_to": "2026-09-23 15:05:00"},
			[]any{fresh(c{"data_as_of": "2026-09-23 15:00:00"})}),
		// No copy yet while capture is behind: still "no copy yet".
		"lag-no-copy": lagCase(behindCov(nil), []any{}),
		// No capture yet: the copy's own age.
		"copy-no-capture": {"input": c{"coverage": c{}, "baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// P4: nothing answered, nothing green.
		"empty": {"input": c{"coverage": c{}, "baselines": c{}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// C2 + U2 + B2 + T2: the healthy path.
		"healthy": {"input": c{
			"coverage":   c{"freshness": "current", "continuity": "ok", "lag_seconds": 12, "delta_to": "2026-09-23 14:58:52"},
			"baselines":  c{"configured": true, "snapshots": []any{snap}, "schedule": sched, "local_retention": c{"keep_newest": 3}},
			"server":     registry,
			"schema":     c{"state": "succeeded", "finished_at": "2026-09-23T14:31:00Z"},
			"uncaptured": c{"tables_captured": 47}}},
		// C3: idle is green and says "connected", never "up to date".
		"idle": {"input": c{"coverage": c{"freshness": "idle", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"}, "baselines": c{}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// #1950: the copy station says how far back a row can be taken, off the
		// coverage read's own window start; never downstream of a break.
		"rewind-same-day": {"input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "lag_seconds": 12, "delta_from": "2026-09-23 09:00:00", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched}, "server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		"rewind-earlier": {"input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "lag_seconds": 12, "delta_from": "2026-09-20T09:00:00Z", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched}, "server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		"rewind-cut": {"input": c{
			"coverage":  c{"freshness": "stalled", "continuity": "ok", "delta_from": "2026-09-23 09:00:00", "delta_to": "2026-09-23 14:02:10", "checkpoint_age_seconds": 2460},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// C4 + U11: capture stalled by the index's verdict; the young copy goes grey "as of".
		"stalled-index": {"input": c{
			"coverage":  c{"freshness": "stalled", "continuity": "ok", "delta_to": "2026-09-23 14:02:10", "checkpoint_age_seconds": 2460},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched},
			"server":    nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// C8 + C12: the supervisor's "failed" wins over a current-looking index, with the Start card.
		"failed": {"input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "lag_seconds": 3, "delta_to": "2026-09-23 14:02:10"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched},
			"server":    c{"id": "a", "kind": "registry", "has_source": true, "monitor_state": "failed"},
			"monitor":   c{"state": "failed", "last_error": "dial tcp: connection refused"},
			"schema":    c{"state": "idle"}, "uncaptured": c{"tables_captured": 47}}},
		// C9: stalled by the supervisor: recipe, no Start.
		"stalled-monitor": {"input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:02:10"},
			"baselines": c{}, "server": c{"id": "a", "kind": "registry", "has_source": true, "monitor_state": "stalled"},
			"schema": c{"state": "idle"}, "uncaptured": c{}}},
		// C10: stopped on purpose: neutral, with Start.
		"stopped": {"input": c{"coverage": c{"freshness": "idle", "delta_to": "2026-09-23 13:00:00"}, "baselines": c{},
			"server": c{"id": "a", "kind": "registry", "has_source": true, "monitor_state": "stopped"}, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// C5: a permanent gap.
		"gap": {"input": c{"coverage": c{"freshness": "current", "continuity": "gap_lost", "delta_to": "2026-09-23 14:02:10"}, "baselines": c{}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// C6: state unknown is amber, and dims nothing.
		"unknown": {"input": c{"coverage": c{"freshness": "unknown"}, "baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// The next run's word follows the daemon's plan (next_method): a refresh
		// touches only the recorded changes, a read touches the database, and a
		// run that cannot start gets no time even though next_method is set.
		"next-refresh": {"input": c{"coverage": c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true, "next_run": "2026-09-23T14:35:00Z", "next_method": "refresh"}},
			"server":    registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		"next-read": {"input": c{"coverage": c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true, "next_run": "2026-09-23T14:35:00Z", "next_method": "backup"}},
			"server":    registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		"next-blocked": {"input": c{"coverage": c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true, "next_run": "2026-09-23T14:35:00Z", "next_method": "backup", "next_method_error": "the snapshot location could not be read"}},
			"server":    registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// U8: a schema change refused the update and the fallback has not succeeded: the decision card.
		"fold-refused": {"input": c{
			"coverage": c{"freshness": "current", "continuity": "ok", "lag_seconds": 5, "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true, "next_run": "2026-09-23T15:00:00Z",
				"last_fallback": c{"at": "2026-09-23T14:35:00Z", "reason": "x"},
				"last_run":      c{"method": "dump", "why": "fold refused: (table shop.orders: column note added)", "why_code": "fold_refused", "ok": false, "started_at": "2026-09-23T14:35:00Z", "error": "boom"}}},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{"tables_captured": 47}}},
		// U9: without query:execute the reason text stays off the page.
		"fold-refused-noperm": {"deny": []string{"query:execute"}, "input": c{
			"coverage": c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true,
				"last_fallback": c{"at": "2026-09-23T14:35:00Z", "reason": "x"},
				"last_run":      c{"method": "dump", "why": "fold refused: (table shop.orders: column note added)", "why_code": "fold_refused", "ok": false, "started_at": "2026-09-23T14:35:00Z"}}},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// T7: the fallback full read already succeeded: amber note, no card.
		"fold-refused-recovered": {"input": c{
			"coverage": c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true,
				"last_fallback": c{"at": "2026-09-23T14:35:00Z", "reason": "x"},
				"last_run":      c{"method": "dump", "why": "fold refused: (x)", "why_code": "fold_refused", "ok": true, "finished_at": "2026-09-23T14:41:00Z"}}},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// U10: no schedule, the daemon's own loop failed.
		"refresh-failed": {"input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "refresh": c{"state": "failed", "last_error": "refresh refused: table shop.orders changed shape", "finished_at": "2026-09-23T14:40:00Z"}},
			"server":    registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// U3 / U4 / U6 / U7: the copy's age against its interval.
		"age-warn": {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": true, "snapshots": []any{c{"time": "2026-09-23 14:30:07", "age_hours": 0.2, "tables": []string{}}}, "schedule": sched}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		"age-bad":  {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": true, "snapshots": []any{c{"time": "2026-09-23 14:30:07", "age_hours": 0.67, "tables": []string{}}}, "schedule": sched}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		"age-hour": {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": true, "snapshots": []any{c{"time": "2026-09-23T14:30:07Z", "age_hours": 0.5, "tables": []string{}}}, "schedule": c{"every": "1h", "runnable": true}}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		"age-day":  {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "1d", "runnable": true}}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// U5: a copy with nothing moving it.
		"no-schedule": {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": true, "snapshots": []any{snap}}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// U12: a saved schedule nothing can run.
		"schedule-unrunnable": {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": false, "reason": "no index connection"}}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// B1: nowhere to put a copy.
		"no-location": {"input": c{"coverage": c{"freshness": "current"}, "baselines": c{"configured": false, "snapshots": []any{}}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		// T1 / T3 / T4: the definitions box.
		"schema-serve":   {"input": c{"coverage": c{}, "baselines": c{}, "server": nil, "schema": c{"unavailable": true}, "uncaptured": c{"tables_captured": 47}, "monitorCap": false}},
		"schema-running": {"input": c{"coverage": c{}, "baselines": c{}, "server": registry, "schema": c{"state": "running", "since": "2026-09-23T14:35:00Z"}, "uncaptured": c{}}},
		"schema-failed":  {"input": c{"coverage": c{}, "baselines": c{}, "server": registry, "schema": c{"state": "failed", "last_error": "access denied"}, "uncaptured": c{}}},
		// The server list did not answer: capture cannot be green off the index alone, and the copy loses its colour.
		"servers-down": {"input": c{"coverage": c{"freshness": "idle", "continuity": "ok", "delta_to": "2026-09-23 14:58:52"}, "baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched}, "server": nil, "serverUnknown": true, "schema": c{"unavailable": true, "status": 0}, "uncaptured": c{}}},
		// /api/baselines failed: said as a failure, never "no copy yet".
		"baselines-down": {"input": c{"coverage": c{"freshness": "current", "lag_seconds": 2}, "baselines": c{"unavailable": true}, "server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// coverage unavailable: the copy keeps its age but not its colour.
		"coverage-down": {"input": c{"coverage": c{"continuity": "unavailable"}, "baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched}, "server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}}},
		// A 500 on the schema snapshot is a failure; a 403 is "not from here".
		"schema-500": {"input": c{"coverage": c{}, "baselines": c{}, "server": registry, "schema": c{"unavailable": true, "status": 500}, "uncaptured": c{}}},
		"schema-403": {"input": c{"coverage": c{}, "baselines": c{}, "server": registry, "schema": c{"unavailable": true, "status": 403}, "uncaptured": c{}}},
		// #1860: before the definitions were read once, the DBTrail box says so
		// in words; a finished read that found no tables says 0.
		"first-read": {"input": c{"coverage": c{"freshness": "idle"}, "baselines": c{}, "server": registry, "schema": c{"state": "idle"}, "uncaptured": c{"tables_captured": 0}}},
		"read-empty": {"input": c{"coverage": c{"freshness": "idle"}, "baselines": c{}, "server": registry, "schema": c{"state": "succeeded", "finished_at": "2026-09-23T14:31:00Z"}, "uncaptured": c{"tables_captured": 0}}},
		// #1853: the two "not capturing from here" causes with a fix from here, and
		// the one without; and "no schedule set" naming its fix.
		"no-source":          {"input": c{"coverage": c{"freshness": "none"}, "baselines": c{}, "server": c{"id": "a", "kind": "registry", "has_source": false}, "schema": c{"unavailable": true, "status": 403}, "uncaptured": c{}}},
		"boot-index":         {"input": c{"coverage": c{"freshness": "none"}, "baselines": c{}, "server": c{"id": "default", "kind": "cli"}, "schema": c{"unavailable": true, "status": 403}, "uncaptured": c{}}},
		"no-source-serve":    {"input": c{"coverage": c{"freshness": "none"}, "baselines": c{}, "server": c{"id": "a", "kind": "registry", "has_source": false}, "schema": c{"unavailable": true}, "uncaptured": c{}, "monitorCap": false}, "pctx": c{"serverId": "a", "registry": false, "monitorCap": false}},
		"boot-index-serve":   {"input": c{"coverage": c{"freshness": "none"}, "baselines": c{}, "server": c{"id": "default", "kind": "cli"}, "schema": c{"unavailable": true}, "uncaptured": c{}, "monitorCap": false}, "pctx": c{"serverId": "default", "registry": false, "monitorCap": false}},
		"no-source-readonly": {"deny": []string{"servers:write", "settings:write"}, "input": c{"coverage": c{"freshness": "none"}, "baselines": c{}, "server": c{"id": "a", "kind": "registry", "has_source": false}, "schema": c{"unavailable": true, "status": 403}, "uncaptured": c{}}},
		// K4: no buttons for a session that may not read the database, or on a serve.
		"fold-refused-noperm-create": {"deny": []string{"baseline:create", "settings:read"}, "input": c{
			"coverage": c{"freshness": "current", "delta_to": "2026-09-23 14:58:52"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": c{"every": "5m", "runnable": true,
				"last_fallback": c{"at": "2026-09-23T14:35:00Z", "reason": "x"},
				"last_run":      c{"why": "fold refused: (x)", "why_code": "fold_refused", "ok": false, "started_at": "2026-09-23T14:35:00Z"}}},
			"server": registry, "schema": c{"state": "idle"}, "uncaptured": c{}},
			"pctx": c{"serverId": "a", "registry": true, "monitorCap": true}},
	}
	// The paint's permission gate reads sessionMay, which reads capsCache;
	// the deny list is applied there too for the one case that needs it.
	arg, err := json.Marshal(cases)
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + strings.Replace(flowHarnessJS,
		`vm.runInContext("capsCache = { monitor: true, permissions: {} };", ctx);`,
		`vm.runInContext("capsCache = { monitor: true, permissions: {} };", ctx);
const setPerms = (deny) => vm.runInContext("capsCache.permissions = " + JSON.stringify(Object.fromEntries((deny || []).map((p) => [p, false]))) + ";", ctx);
const origPaint = paint;`, 1)
	script = strings.Replace(script, `  const m = model(inp);
  const sec = paint(inp, c.pctx);`, `  setPerms(c.deny);
  const m = model(inp);
  const sec = paint(inp, c.pctx);`, 1)
	path := filepath.Join(t.TempDir(), "flow.js")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS, string(arg)).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var out map[string]flowOut
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	get := func(name string) flowOut {
		o, ok := out[name]
		if !ok {
			t.Fatalf("case %q missing from node output", name)
		}
		return o
	}
	want := func(name string, i int, tone, line string) {
		t.Helper()
		p := get(name).Pieces[i]
		if p.Tone != tone || !strings.Contains(p.Line, line) {
			t.Errorf("%s piece %d (%s): tone=%q line=%q sub=%q; want tone %q, line containing %q", name, i, p.Title, p.Tone, p.Line, p.Sub, tone, line)
		}
	}
	const (
		source = iota
		capture
		engine
		update
		bucket
		sqlArrow
		reader
	)

	// P4: nothing answered, nothing green, no decision.
	e := get("empty")
	if e.OkClasses != 0 || len(e.Cards) != 0 || e.Cut != "" {
		t.Errorf("empty: ok classes %d, cards %d, cut %q; want none", e.OkClasses, len(e.Cards), e.Cut)
	}
	want("empty", capture, "none", "no data yet")
	want("empty", update, "none", "no copy yet")
	if get("empty").Pieces[update].Title != "no schedule set" {
		t.Errorf("empty: update label = %q, want 'no schedule set'", get("empty").Pieces[update].Title)
	}

	for name, want := range map[string]string{
		"next-refresh": "data as of 14:30 · next refresh 14:35",
		"next-read":    "data as of 14:30 · next read 14:35",
		"next-blocked": "data as of 14:30 · next run cannot start",
	} {
		if got := get(name).Pieces[update].Sub; got != want {
			t.Errorf("%s: update sub = %q, want %q", name, got, want)
		}
	}
	h := get("healthy")
	want("healthy", capture, "ok", "12s behind")
	want("healthy", engine, "ok", "47 tables")
	if !strings.Contains(h.Pieces[engine].Sub, "definitions read 14:31") {
		t.Errorf("healthy: engine sub = %q", h.Pieces[engine].Sub)
	}
	if h.Pieces[update].Tone != "ok" || h.Pieces[update].Big != "4m 58s ago" || h.Pieces[update].Title != "every 5 min" || h.Pieces[update].Sub != "data as of 14:30 · next 14:35" {
		t.Errorf("healthy: update = %+v", h.Pieces[update])
	}
	want("healthy", bucket, "none", "2 tables")
	if b := get("no-schedule").Pieces[bucket].Line; b != "2 tables" {
		t.Errorf("no-schedule: bucket line %q", b)
	}
	// The bucket box carries the one retention figure the API has per server
	// (what this machine keeps); without it the sub is the storage kinds alone.
	if h.Pieces[bucket].Sub != "disk + S3 · keeps 3 snapshots" {
		t.Errorf("healthy: bucket sub = %q", h.Pieces[bucket].Sub)
	}
	if b := get("stalled-index").Pieces[bucket]; b.Tone != "off" || b.Sub != "" {
		t.Errorf("stalled-index: bucket downstream of a break = %+v", b)
	}
	if h.Pieces[reader].Line != "DuckDB here" || h.Pieces[reader].Sub != "your tools" || h.Pieces[sqlArrow].Line != "4 ways" {
		t.Errorf("healthy: reader/sql = %+v %+v", h.Pieces[reader], h.Pieces[sqlArrow])
	}
	if strings.Contains(h.Screen, "Athena") || strings.Contains(h.Screen, "ClickHouse") {
		t.Errorf("healthy: the reader box names tools the console cannot vouch for: %q", h.Screen)
	}
	if len(h.Cards) != 0 || h.Cut != "" {
		t.Errorf("healthy: cards %d cut %q", len(h.Cards), h.Cut)
	}
	// "behind" once, on the binlog arrow.
	if n := strings.Count(strings.ToLower(h.Screen), "behind"); n != 1 {
		t.Errorf("healthy: 'behind' appears %d times on screen, want 1: %q", n, h.Screen)
	}

	// #2201: the copy's age is its data's.
	for name, w := range map[string]struct{ big, sub, tone string }{
		"lag-hour-recorded":      {"1h 7m ago", "data as of 13:53 · written 14:59 · next 14:35", "warn"},
		"lag-hour-unrecorded":    {"1h 5m ago", "data as of 13:54 · written 14:59 · next 14:35", "warn"},
		"quiet-up-to-date":       {"4m 58s ago", "data as of 14:30 · next 14:35", "ok"},
		"full-read-ahead":        {"4m 58s ago", "data as of 14:30 · next 14:35", "ok"},
		"skew-source-ahead":      {"5m ago", "data as of 15:00 · written 14:59 · next 14:35", "ok"},
		"copy-no-capture":        {"4m 58s ago", "data as of 14:30 · next 14:35", "ok"},
		"update-after-full-read": {"30m 54s ago", "data as of 14:29 · written 14:59 · next 14:35", "warn"},
		// Colour dropped (capture state unknown), age kept.
		"recorded-coverage-down": {"1h ago", "data as of 13:59 · written 14:59 · next 14:35", "none"},
	} {
		if p := get(name).Pieces[update]; p.Big != w.big || p.Sub != w.sub || p.Tone != w.tone {
			t.Errorf("%s: copy arrow = big %q sub %q tone %q; want %q, %q, %q", name, p.Big, p.Sub, p.Tone, w.big, w.sub, w.tone)
		}
	}
	if p := get("lag-no-copy").Pieces[update]; p.Line != "no copy yet" || p.Big != "" {
		t.Errorf("lag-no-copy: copy arrow = %+v, want no copy yet", p)
	}
	fallingBehind := func(name string) *flowCardOut {
		for i, k := range get(name).Cards {
			if k.Kind == "capture-falling-behind" {
				return &get(name).Cards[i]
			}
		}
		return nil
	}
	for _, name := range []string{"lag-growing-behind", "lag-growing-current", "lag-growing-idle-indexing"} {
		o := get(name)
		k := fallingBehind(name)
		if k == nil || k.Title != "Capture is falling further behind" || !hasLabel(k.Actions, "Details") {
			t.Errorf("%s: cards = %+v, want the falling-behind card with Details", name, o.Cards)
			continue
		}
		if o.Pieces[capture].Tone != "warn" || o.Pieces[capture].Line != "falling behind" {
			t.Errorf("%s: capture arrow = %+v, want warn 'falling behind'", name, o.Pieces[capture])
		}
		// The recipe names the first things to check, in words on screen.
		for _, w := range []string{"Index buffer pool", "innodb_buffer_pool_size", "write rate"} {
			if !strings.Contains(o.Screen, w) {
				t.Errorf("%s: the screen does not name %q: %q", name, w, o.Screen)
			}
		}
		// #3612: where the console cannot tell how DBTrail was installed,
		// no tool of one install.
		for _, w := range []string{"docker compose", ".env", "helm", "systemctl"} {
			if strings.Contains(o.Screen, w) {
				t.Errorf("%s: the screen names %q with no install known: %q", name, w, o.Screen)
			}
		}
		if strings.Contains(o.Screen, "—") {
			t.Errorf("%s: an em dash on screen: %q", name, o.Screen)
		}
	}
	// #3612: the first check in the words of each install; a PostgreSQL
	// server's never says MySQL.
	recipeOf := func(name string) string {
		s := get(name).Screen
		i, j := strings.Index(s, "Index buffer pool:"), strings.Index(s, "Source write rate")
		if i < 0 || j < i {
			return ""
		}
		return s[i:j]
	}
	for name, w := range map[string]struct{ want, not []string }{
		"falling-kubernetes":    {[]string{"historyStore.bufferPool", "helm upgrade", "--reset-values", "historyStore.externalDsnSecret"}, []string{"docker compose", ".env", "systemctl", "install-server.sh"}},
		"falling-kubernetes-pg": {[]string{"historyStore.bufferPool", "helm upgrade"}, []string{"docker compose", "systemctl"}},
		"falling-container":     {[]string{"INDEX_BUFFER_POOL in .env", "docker compose up -d", "the index MySQL"}, []string{"helm", "systemctl"}},
		"falling-container-pg":  {[]string{"INDEX_BUFFER_POOL in .env", "docker compose up -d", "the history store"}, []string{"helm", "systemctl"}},
		"falling-system":        {[]string{"install-server.sh", "sudo systemctl edit dbtrail-history", "ExecStart=", "systemctl cat dbtrail-history", "--innodb-buffer-pool-size=8G", "sudo systemctl restart dbtrail-history"}, []string{"docker compose", ".env", "helm"}},
		"falling-system-pg":     {[]string{"sudo systemctl edit dbtrail-history", "sudo systemctl restart dbtrail-history"}, []string{"docker compose", "helm"}},
		"falling-unknown-pg":    {[]string{"the history store", "innodb_buffer_pool_size"}, []string{"docker compose", ".env", "helm", "systemctl"}},
		"falling-other":         {[]string{"the index MySQL", "innodb_buffer_pool_size"}, []string{"docker compose", ".env", "helm", "systemctl"}},
	} {
		if fallingBehind(name) == nil {
			t.Errorf("%s: no falling-behind card: %+v", name, get(name).Cards)
			continue
		}
		r := recipeOf(name)
		t.Logf("%s: %s", name, r)
		for _, s := range w.want {
			if !strings.Contains(r, s) {
				t.Errorf("%s: the first check does not name %q: %q", name, s, r)
			}
		}
		for _, s := range w.not {
			if strings.Contains(r, s) {
				t.Errorf("%s: the first check names %q: %q", name, s, r)
			}
		}
		if strings.HasSuffix(name, "-pg") && strings.Contains(strings.ToLower(get(name).Screen), "mysql") {
			t.Errorf("%s: a PostgreSQL server's page says MySQL: %q", name, get(name).Screen)
		}
		if strings.Contains(r, "—") {
			t.Errorf("%s: an em dash: %q", name, r)
		}
	}
	if k := fallingBehind("lag-growing-behind"); k == nil || len(k.Lines) == 0 || k.Lines[0] != "Capture is 1h 5m behind your database, and nothing newer was indexed in the last 5m. The copy cannot hold anything newer than what capture has read." {
		t.Errorf("lag-growing-behind: card = %+v", k)
	}
	if k := fallingBehind("lag-growing-current"); k == nil || len(k.Lines) == 0 || k.Lines[0] != "Capture is 3m 20s behind your database, and the gap grew 2m 30s in the last 5m. The copy cannot hold anything newer than what capture has read." {
		t.Errorf("lag-growing-behind: card = %+v", k)
	}
	if p := get("lag-growing-current").Pieces[capture]; p.Sub != "3m 20s behind" {
		t.Errorf("lag-growing-current: capture sub = %q", p.Sub)
	}
	for _, name := range []string{"lag-growing-quiet", "lag-growing-current-quiet", "lag-growing-stalled", "lag-growing-failed", "lag-hour-unrecorded", "healthy"} {
		if k := fallingBehind(name); k != nil {
			t.Errorf("%s: a falling-behind card where none belongs: %+v", name, *k)
		}
	}
	if p := get("lag-growing-quiet").Pieces[capture]; p.Tone != "ok" || p.Line != "connected" {
		t.Errorf("lag-growing-quiet: capture arrow = %+v, want the quiet state untouched", p)
	}

	i := get("idle")
	want("idle", capture, "ok", "connected")
	// The source was not asked here, so the database box says no word
	// (#1794): "up to date" is said only on the source's own answer, which
	// TestFlowDrawingSaysUpToDateOnlyWhenTheSourceSaidSo covers.
	if i.Pieces[capture].Sub != "nothing new since 14:58" || i.Pieces[source].Line != "" {
		t.Errorf("idle: capture sub %q source line %q", i.Pieces[capture].Sub, i.Pieces[source].Line)
	}
	if strings.Contains(strings.ToLower(i.Screen), "up to date") {
		t.Errorf("idle: promised 'up to date': %q", i.Screen)
	}

	s := get("stalled-index")
	want("stalled-index", capture, "bad", "stopped 14:02")
	if s.Pieces[capture].Sub != "position saved 41m ago" {
		t.Errorf("stalled-index: sub = %q", s.Pieces[capture].Sub)
	}
	if s.Cut != "capture@14:02" {
		t.Errorf("stalled-index: cut = %q", s.Cut)
	}
	for _, idx := range []int{engine, update, bucket} {
		p := s.Pieces[idx]
		if p.Tone != "off" || p.Line != "as of 14:02" || p.Big != "" {
			t.Errorf("stalled-index: downstream piece %d = %+v, want off 'as of 14:02' with no big number", idx, p)
		}
	}
	if s.OkClasses != 0 {
		t.Errorf("stalled-index: %d green pieces on screen; the young copy must not read green under a stopped capture", s.OkClasses)
	}

	f := get("failed")
	want("failed", capture, "bad", "stopped")
	if len(f.Cards) != 1 || f.Cards[0].Kind != "capture-failed" || f.Cards[0].Lines[0] != "dial tcp: connection refused" {
		t.Errorf("failed: cards = %+v", f.Cards)
	}
	if !hasLabel(f.Buttons, "Start") || f.CardOnScreen != 1 {
		t.Errorf("failed: buttons %v, cards on screen %d", f.Buttons, f.CardOnScreen)
	}

	sm := get("stalled-monitor")
	if len(sm.Cards) != 1 || sm.Cards[0].Kind != "capture-stalled" || hasLabel(sm.Buttons, "Start") {
		t.Errorf("stalled-monitor: cards %+v buttons %v (no Start exists for a stall)", sm.Cards, sm.Buttons)
	}
	if !strings.Contains(sm.Screen, "SHOW BINARY LOGS") {
		t.Errorf("stalled-monitor: the recipe is missing: %q", sm.Screen)
	}

	st := get("stopped")
	want("stopped", capture, "none", "stopped")
	if !hasLabel(st.Buttons, "Start") || st.OkClasses != 0 {
		t.Errorf("stopped: buttons %v ok %d", st.Buttons, st.OkClasses)
	}

	want("gap", capture, "bad", "changes lost for good")
	u := get("unknown")
	want("unknown", capture, "warn", "state could not be read")
	if u.Cut != "" || u.Pieces[update].Big == "" {
		t.Errorf("unknown: an unknown capture state must dim nothing: cut %q update %+v", u.Cut, u.Pieces[update])
	}

	fr := get("fold-refused")
	if fr.Pieces[update].Tone != "bad" || fr.Pieces[update].Line != "update stopped 14:35" || fr.Pieces[update].Big != "" {
		t.Errorf("fold-refused: update = %+v", fr.Pieces[update])
	}
	if fr.Cut != "update@14:30" || fr.Pieces[bucket].Tone != "off" || fr.Pieces[bucket].Line != "as of 14:30" {
		t.Errorf("fold-refused: cut %q bucket %+v", fr.Cut, fr.Pieces[bucket])
	}
	if fr.Pieces[capture].Tone != "ok" || fr.Pieces[engine].Tone == "off" {
		t.Errorf("fold-refused: upstream pieces must keep their state: capture %+v engine %+v", fr.Pieces[capture], fr.Pieces[engine])
	}
	if len(fr.Cards) != 1 || fr.Cards[0].Kind != "update-blocked" || !strings.Contains(fr.Cards[0].Lines[0], "shop.orders") {
		t.Errorf("fold-refused: cards = %+v", fr.Cards)
	}
	if fr.Buttons[0] != "Wait for the scheduled read at 15:00" || fr.Buttons[1] != "Read database now" {
		t.Errorf("fold-refused: buttons = %v (the safe option first, the expensive one second)", fr.Buttons)
	}
	np := get("fold-refused-noperm")
	if strings.Contains(np.Screen, "shop.orders") || len(np.Cards) != 1 {
		t.Errorf("fold-refused-noperm: the reason text leaked to a session without query:execute: %q", np.Screen)
	}
	rc := get("fold-refused-recovered")
	if len(rc.Cards) != 0 || rc.Pieces[engine].Tone != "warn" || !strings.Contains(rc.Pieces[engine].Sub, "copy read in full 14:41") || rc.Pieces[update].Tone != "ok" {
		t.Errorf("fold-refused-recovered: cards %d engine %+v update %+v", len(rc.Cards), rc.Pieces[engine], rc.Pieces[update])
	}
	rf := get("refresh-failed")
	if rf.Pieces[update].Line != "update stopped 14:40" || len(rf.Cards) != 1 || !strings.Contains(rf.Cards[0].Lines[0], "shop.orders") {
		t.Errorf("refresh-failed: update %+v cards %+v", rf.Pieces[update], rf.Cards)
	}
	if rf.Buttons[0] != "Wait" {
		t.Errorf("refresh-failed: with no schedule the safe button is a plain Wait, got %v", rf.Buttons)
	}

	if get("age-warn").Pieces[update].Tone != "warn" || get("age-bad").Pieces[update].Tone != "bad" || get("age-hour").Pieces[update].Tone != "ok" {
		t.Errorf("age tones: warn %q bad %q hour %q", get("age-warn").Pieces[update].Tone, get("age-bad").Pieces[update].Tone, get("age-hour").Pieces[update].Tone)
	}
	if get("age-hour").Pieces[update].Sub != "data as of 14:30" {
		t.Errorf("age-hour: RFC3339 stamp not read: %q", get("age-hour").Pieces[update].Sub)
	}
	if get("age-day").Pieces[update].Title != "every 24 h" {
		t.Errorf("age-day: label %q", get("age-day").Pieces[update].Title)
	}
	ns := get("no-schedule")
	if ns.Pieces[update].Title != "no schedule set" || ns.Pieces[update].Tone != "none" || ns.Pieces[update].Big == "" {
		t.Errorf("no-schedule: %+v", ns.Pieces[update])
	}
	su := get("schedule-unrunnable")
	if su.Pieces[update].Tone != "warn" || su.Pieces[update].Line != "schedule cannot run" || su.Pieces[update].Sub != "no index connection" {
		t.Errorf("schedule-unrunnable: %+v", su.Pieces[update])
	}
	want("no-location", bucket, "none", "no copy location set")

	ss := get("schema-serve")
	if ss.Pieces[engine].Line != "47 tables" || !strings.Contains(ss.Pieces[engine].Sub, "run bintrail-console watch to check definitions") {
		t.Errorf("schema-serve: %+v", ss.Pieces[engine])
	}
	want("schema-running", engine, "warn", "refreshing table definitions")
	sf := get("schema-failed")
	want("schema-failed", engine, "bad", "definitions could not be refreshed")
	if sf.Pieces[engine].Sub != "access denied" {
		t.Errorf("schema-failed: sub %q", sf.Pieces[engine].Sub)
	}

	sd := get("servers-down")
	if sd.Pieces[capture].Tone != "warn" || sd.Pieces[update].Tone != "ok" && sd.Pieces[update].Tone != "none" || sd.OkClasses != 0 {
		t.Errorf("servers-down: capture %+v update %+v ok classes %d (nothing may be green off the index alone)", sd.Pieces[capture], sd.Pieces[update], sd.OkClasses)
	}
	bd := get("baselines-down")
	if bd.Pieces[update].Line != "could not be read" || bd.Pieces[update].Tone != "warn" || bd.Pieces[bucket].Line != "could not be read" || strings.Contains(bd.Screen, "no copy yet") {
		t.Errorf("baselines-down: update %+v bucket %+v", bd.Pieces[update], bd.Pieces[bucket])
	}
	cd := get("coverage-down")
	if cd.Pieces[capture].Tone != "warn" || cd.Pieces[update].Tone != "none" || cd.Pieces[update].Big == "" || cd.Cut != "" {
		t.Errorf("coverage-down: capture %+v update %+v cut %q", cd.Pieces[capture], cd.Pieces[update], cd.Cut)
	}
	if s5 := get("schema-500").Pieces[engine]; s5.Tone != "warn" || s5.Sub != "definitions could not be read" {
		t.Errorf("schema-500: %+v", s5)
	}
	if s4 := get("schema-403").Pieces[engine]; s4.Tone != "none" || s4.Sub != "definitions: not checked from here" {
		t.Errorf("schema-403: %+v", s4)
	}
	// The "unknown" capture verdict also keeps the copy uncoloured.
	if get("unknown").Pieces[update].Tone != "none" {
		t.Errorf("unknown: copy arrow tone %q, want none", get("unknown").Pieces[update].Tone)
	}
	nc := get("fold-refused-noperm-create")
	if hasLabel(nc.Buttons, "Read database now") || !hasLabel(nc.Buttons, "Wait for the scheduled read at 15:00") == false && len(nc.Buttons) == 0 {
		t.Errorf("fold-refused-noperm-create: buttons %v (no Read for a session without baseline:create)", nc.Buttons)
	}
	if sd := get("rewind-same-day"); !strings.Contains(sd.Screen, "rewind to 09:00") || strings.Contains(sd.Screen, "rewind to 2026") {
		t.Errorf("rewind-same-day: want the time alone, got %q", sd.Screen)
	}
	if re := get("rewind-earlier"); !strings.Contains(re.Screen, "rewind to 2026-09-20 09:00") {
		t.Errorf("rewind-earlier: want the date with the time, got %q", re.Screen)
	}
	if strings.Contains(get("rewind-cut").Screen, "rewind") || strings.Contains(h.Screen, "rewind") {
		t.Errorf("a rewind line was drawn downstream of a break, or with no window start: cut %q healthy %q", get("rewind-cut").Screen, h.Screen)
	}
	// #1950: the four use cards under the strip ARE the actions, so the strip
	// paints no action row and no filled button of its own. The model still
	// says whether a copy exists to take (cta), which the laptop card reads,
	// and whether views.sql may be offered (viewsSQL: settings:read).
	for name, o := range out {
		if len(o.Actions) != 0 || len(o.CTAButtons) != 0 {
			t.Errorf("%s: the strip grew an action row again: actions=%v cta buttons=%v", name, o.Actions, o.CTAButtons)
		}
	}
	if h.CTA != "button" || !h.ViewsSQL {
		t.Errorf("healthy: cta=%q viewsSQL=%v, want a copy to take and views.sql on offer", h.CTA, h.ViewsSQL)
	}
	if nl := get("no-location"); nl.CTA != "setup" {
		t.Errorf("no-location: cta=%q, want setup", nl.CTA)
	}
	if ns := get("no-schedule"); ns.CTA != "button" {
		t.Errorf("no-schedule (a copy exists): cta=%q, want button", ns.CTA)
	}
	if bd := get("baselines-down"); bd.CTA != "none" {
		t.Errorf("baselines-down: cta=%q, want none: no offer to take what could not be read", bd.CTA)
	}
	if fl := get("failed"); fl.CardOnScreen != 1 {
		t.Errorf("failed: card on screen = %d, want 1", fl.CardOnScreen)
	}
	if nv := get("fold-refused-noperm-create"); nv.ViewsSQL {
		t.Errorf("a session without settings:read is offered views.sql")
	}
	// The verdict word at the head of the strip: never green off a stopped
	// or unknown capture, and "All good" only with a green copy beside it.
	if h.Verdict != "All good" || s.Verdict != "Capture stopped" || u.Verdict != "Check the path" || get("empty").Verdict != "No data yet" {
		t.Errorf("verdicts: healthy %q stalled-index %q unknown %q empty %q", h.Verdict, s.Verdict, u.Verdict, get("empty").Verdict)
	}
	if fr := get("fold-refused"); fr.Verdict != "Update stopped" {
		t.Errorf("fold-refused: verdict %q, want 'Update stopped'", fr.Verdict)
	}
	if strings.Contains(h.Screen, "Query the copy") || strings.Contains(h.Screen, "MCP Server") {
		t.Errorf("healthy: the strip still names the old action row: %q", h.Screen)
	}
	if fr := get("first-read"); fr.Pieces[engine].Line != "first read pending" {
		t.Errorf("first-read: engine line = %q, want the wait in words, never a 0 count", fr.Pieces[engine].Line)
	}
	if re := get("read-empty"); re.Pieces[engine].Line != "0 tables" {
		t.Errorf("read-empty: engine line = %q, want the count a finished read produced", re.Pieces[engine].Line)
	}
	// #1853: the fix is named where there is one, and only there.
	nosrc := get("no-source")
	if nosrc.Pieces[capture].Line != "not capturing from here" || nosrc.Pieces[capture].Action != "Add the source" {
		t.Errorf("no-source: capture = %+v, want the state and the 'Add the source' link", nosrc.Pieces[capture])
	}
	if len(nosrc.Cards) != 1 || nosrc.Cards[0].Kind != "capture-no-source" || !reflect.DeepEqual(nosrc.Buttons, []string{"Add the source"}) || !reflect.DeepEqual(nosrc.FixLinks, []string{"Add the source ›", "Set a schedule ›"}) {
		t.Errorf("no-source: cards=%+v buttons=%v links=%v", nosrc.Cards, nosrc.Buttons, nosrc.FixLinks)
	}
	if nosrc.Pieces[update].Title != "no schedule set" || nosrc.Pieces[update].Action != "Set a schedule" {
		t.Errorf("no-source: update = %+v, want 'no schedule set' with the 'Set a schedule' link", nosrc.Pieces[update])
	}
	boot := get("boot-index")
	if boot.Pieces[capture].Action != "Add a server" || len(boot.Cards) != 1 || boot.Cards[0].Kind != "capture-boot-index" || !reflect.DeepEqual(boot.Buttons, []string{"Add a server"}) {
		t.Errorf("boot-index: capture=%+v cards=%+v buttons=%v", boot.Pieces[capture], boot.Cards, boot.Buttons)
	}
	serve := get("no-source-serve")
	if serve.Pieces[capture].Action != "" || len(serve.Cards) != 0 || len(serve.FixLinks) != 0 || serve.Pieces[update].Action != "" {
		t.Errorf("no-source-serve: a read-only console names no fix: capture=%+v cards=%d links=%v update=%+v", serve.Pieces[capture], len(serve.Cards), serve.FixLinks, serve.Pieces[update])
	}
	if bs := get("boot-index-serve"); bs.Pieces[capture].Action != "" || len(bs.Cards) != 0 || len(bs.FixLinks) != 0 {
		t.Errorf("boot-index-serve: a read-only console names no fix: capture=%+v cards=%d links=%v", bs.Pieces[capture], len(bs.Cards), bs.FixLinks)
	}
	ronly := get("no-source-readonly")
	if ronly.Pieces[capture].Action != "" || ronly.Pieces[update].Action != "" || len(ronly.FixLinks) != 0 || len(ronly.Buttons) != 0 || len(ronly.Cards) != 1 {
		t.Errorf("no-source-readonly: a session without the permission gets the card's words and no link or button: capture=%+v update=%+v links=%v buttons=%v cards=%d", ronly.Pieces[capture], ronly.Pieces[update], ronly.FixLinks, ronly.Buttons, len(ronly.Cards))
	}
	// The healthy strip and the no-schedule case on a server list that did not
	// answer name no fix: nothing to add, and no server to add it to.
	if h.Pieces[capture].Action != "" || h.Pieces[update].Action != "" || get("empty").Pieces[update].Action != "" {
		t.Errorf("healthy/empty: unexpected fix link: %+v %+v %+v", h.Pieces[capture], h.Pieces[update], get("empty").Pieces[update])
	}

}

func hasLabel(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false

}
