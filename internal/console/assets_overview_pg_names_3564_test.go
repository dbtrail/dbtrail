package console

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// overviewNamesHarnessJS paints the Overview's drawing and its use cards for
// one server and reads back what a person sees: the text, the source box's
// image (the MySQL logo or the drawn database) and the two cards that name
// the source's database. The Status strip's source piece is read too, since
// the two drawings share flowGrid.
const overviewNamesHarnessJS = `
const find = (n, pred, out = []) => { if (!n || !n.children) return out; if (pred(n)) out.push(n);
  for (const c of n.children) find(c, pred, out); return out; };
const hasClass = (cls) => (n) => (" " + n.className + " ").includes(" " + cls + " ");
const call = (name) => vm.runInContext(name, ctx);
vm.runInContext("capsCache = { monitor: true, sql: true, permissions: {} };", ctx);
const cases = JSON.parse(process.argv[3]);
const out = {};
for (const [name, c] of Object.entries(cases)) {
  vm.runInContext("installFamily = " + JSON.stringify({ family: c.family || "", mixed: null }) + ";", ctx);
  const inp = Object.assign({ monitorCap: true, may: () => true }, c.input);
  const m = call("ovFlowModel")(inp);
  const sec = call("flowSection")(m, { serverId: "a", registry: true, monitorCap: true });
  const use = call("useCopySection")();
  const before = find(use.section, hasClass("use-card")).map((k) => k.textContent);
  use.update(m, inp);
  const st = call("statusFlowModel")({ servers: inp.server ? [Object.assign({ host: "db1", port: 5432 }, inp.server)] : [] }, null, { source: c.capsSource || "", family: inp.server ? "" : (c.family || "") }, null);
  out[name] = {
    pg: !!m.pg,
    source: m.pieces[0].title, arrow: m.pieces[1].title,
    screen: sec.textContent,
    cards: m.cards.map((k) => k.title + " | " + k.lines.join(" ") + " | " + (k.recipe || []).join(" ")),
    // The source box's image only: the DBTrail box carries the lockup.
    imgs: find(sec, (n) => n.tag === "img" && n.attrs.src !== "/dbtrail-lockup-white.png").map((n) => n.attrs.src + "|" + n.attrs.alt),
    pgIcon: find(sec, hasClass("flow-ico-pg")).length,
    useBefore: before,
    useAfter: find(use.section, hasClass("use-card")).map((k) => k.textContent),
    statusLogo: st.pieces[0].logo || "", statusSource: st.pieces[0].title,
  };
}
process.stdout.write(JSON.stringify(out));
`

type overviewNamesOut struct {
	PG           bool
	Source       string
	Arrow        string
	Screen       string
	Cards        []string
	Imgs         []string
	PGIcon       int
	UseBefore    []string
	UseAfter     []string
	StatusLogo   string
	StatusSource string
}

// TestOverviewNamesPostgreSQL (#3564): with a PostgreSQL server the
// Overview names PostgreSQL, its WAL and the history store, and draws no
// MySQL logo; a MySQL, a MariaDB or a server of unknown flavor reads as
// before. The flavor comes from the same serverDTO GET /api/servers sends.
func TestOverviewNamesPostgreSQL(t *testing.T) {
	node := nodeOrSkip(t)
	appJS, err := filepath.Abs("assets/app.js")
	if err != nil {
		t.Fatal(err)
	}
	type c = map[string]any
	server := func(flavor, state string) c {
		var m c
		if err := json.Unmarshal([]byte(mustJSON(t, serverDTO{ID: "a", Kind: "registry", HasSource: true, MonitorState: state, Flavor: flavor, SourceHost: "db1"})), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	snap := c{"time": "2026-12-06 10:00:00", "age_hours": 0.05, "tables": []string{"shop.orders"}, "kinds": []string{"dir"}}
	sched := c{"every": "5m", "runnable": true, "next_run": "2026-12-06T10:05:00Z"}
	healthy := func(srv c, family, capsSource string) c {
		return c{"family": family, "capsSource": capsSource, "input": c{
			"coverage":  c{"freshness": "current", "continuity": "ok", "lag_seconds": 3, "delta_to": "2026-12-06 10:02:00"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched},
			"server":    srv, "schema": c{"state": "idle"}, "uncaptured": c{"tables_captured": 1}}}
	}
	growing := func(srv c) c {
		return c{"input": c{
			"coverage": c{"freshness": "idle", "continuity": "ok", "lag_seconds": 3900, "delta_to": "2026-12-06 09:00:00",
				"capture": c{"state": "behind"}, "lag_growth": c{"grown_seconds": 300, "over_seconds": 300}},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched},
			"server":    srv, "schema": c{"state": "idle"}, "uncaptured": c{}}}
	}
	lost := func(srv c) c {
		return c{"input": c{
			"coverage":  c{"freshness": "stalled", "continuity": "ok", "delta_to": "2026-12-06 09:00:00"},
			"baselines": c{"configured": true, "snapshots": []any{snap}, "schedule": sched},
			"server":    srv, "monitor": c{"state": "lost_position"}, "schema": c{"state": "idle"}, "uncaptured": c{}}}
	}
	cases := map[string]c{
		"pg":            healthy(server(FlavorPostgres, "running"), "postgres", "postgresql"),
		"pg-growing":    growing(server(FlavorPostgres, "running")),
		"pg-lost":       lost(server(FlavorPostgres, "lost_position")),
		"mysql":         healthy(server(FlavorMySQL, "running"), "mysql", "mysql"),
		"mysql-growing": growing(server(FlavorMySQL, "running")),
		"mysql-lost":    lost(server(FlavorMySQL, "lost_position")),
		"mariadb":       healthy(server(FlavorMariaDB, "running"), "mysql", ""),
		"unknown":       healthy(server("", "running"), "", ""),
		// A MySQL server in an installation that also holds PostgreSQL
		// servers: the server on screen decides, not the installation.
		"mixed-mysql": healthy(server(FlavorMySQL, "running"), "postgres", "mysql"),
		// The server list did not answer: the installation's family is all
		// there is to go by.
		"pg-no-server-list":    {"family": "postgres", "input": c{"coverage": c{}, "baselines": c{}, "server": nil, "serverUnknown": true, "pg": true, "schema": c{"unavailable": true}, "uncaptured": c{}}},
		"mysql-no-server-list": {"family": "mysql", "input": c{"coverage": c{}, "baselines": c{}, "server": nil, "serverUnknown": true, "pg": false, "schema": c{"unavailable": true}, "uncaptured": c{}}},
	}
	arg, err := json.Marshal(cases)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "names.js")
	if err := os.WriteFile(path, []byte(renderHarnessJS+overviewNamesHarnessJS), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS, string(arg)).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var out map[string]overviewNamesOut
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	all := func(o overviewNamesOut) string {
		return strings.Join(append(append(append([]string{o.Screen}, o.Cards...), o.UseAfter...), o.Imgs...), "\n")
	}
	for _, name := range []string{"pg", "pg-growing", "pg-lost", "pg-no-server-list"} {
		o := out[name]
		if !o.PG || o.Source != "Your PostgreSQL" || o.Arrow != "WAL" {
			t.Errorf("%s: pg=%v source %q arrow %q, want Your PostgreSQL over WAL", name, o.PG, o.Source, o.Arrow)
		}
		for _, bad := range []string{"MySQL", "binlog", "mysql-logo"} {
			if strings.Contains(all(o), bad) {
				t.Errorf("%s: a PostgreSQL user reads %q:\n%s", name, bad, all(o))
			}
		}
		if len(o.Imgs) != 0 || o.PGIcon != 1 {
			t.Errorf("%s: images %v, drawn database %d; want no image and the drawn database", name, o.Imgs, o.PGIcon)
		}
		if !strings.Contains(strings.Join(o.UseAfter, "\n"), "From your PostgreSQL client") ||
			!strings.Contains(strings.Join(o.UseAfter, "\n"), "Point psql or any PostgreSQL client at port 5433 and add AS OF.") ||
			!strings.Contains(strings.Join(o.UseAfter, "\n"), "It runs on DBTrail's copy, not on PostgreSQL.") {
			t.Errorf("%s: use cards %q", name, o.UseAfter)
		}
	}
	if got := strings.Join(out["pg-growing"].Cards, "\n"); !strings.Contains(got, "the history store still runs with the 128 MB default") {
		t.Errorf("pg-growing: card %q does not name the history store", got)
	}
	if got := strings.Join(out["pg-lost"].Cards, "\n"); !strings.Contains(got, "Capture lost its position in the WAL") || !strings.Contains(got, "oldest WAL still on the source") ||
		!strings.Contains(got, "FROM pg_replication_slots") || strings.Contains(got, "SHOW BINARY LOGS") {
		t.Errorf("pg-lost: card %q", got)
	}
	// Before the drawing's reads land, the cards follow the installation.
	if got := strings.Join(out["pg"].UseBefore, "\n"); !strings.Contains(got, "From your PostgreSQL client") {
		t.Errorf("pg: cards before the first read %q", got)
	}
	if out["pg"].StatusLogo != "postgres" || out["pg"].StatusSource != "Your PostgreSQL" {
		t.Errorf("pg: status strip source %q logo %q", out["pg"].StatusSource, out["pg"].StatusLogo)
	}
	// With no server to ask, the Status strip follows the installation too
	// (#3870): a new PostgreSQL installation does not draw "Your MySQL".
	if o := out["pg-no-server-list"]; o.StatusLogo != "postgres" || o.StatusSource != "Your PostgreSQL" {
		t.Errorf("pg-no-server-list: status strip source %q logo %q", o.StatusSource, o.StatusLogo)
	}
	if o := out["mysql-no-server-list"]; o.StatusLogo != "mysql" || o.StatusSource != "Your MySQL" {
		t.Errorf("mysql-no-server-list: status strip source %q logo %q", o.StatusSource, o.StatusLogo)
	}
	if o := out["mixed-mysql"]; o.StatusSource != "Your MySQL" {
		t.Errorf("mixed-mysql: status strip source %q: the server on screen decides", o.StatusSource)
	}

	// Everything that is not PostgreSQL reads as before this change.
	for _, name := range []string{"mysql", "mysql-growing", "mysql-lost", "mariadb", "unknown", "mixed-mysql", "mysql-no-server-list"} {
		o := out[name]
		if o.PG || o.Source != "Your MySQL" || o.Arrow != "binlog" {
			t.Errorf("%s: pg=%v source %q arrow %q, want Your MySQL over binlog", name, o.PG, o.Source, o.Arrow)
		}
		if len(o.Imgs) != 1 || o.Imgs[0] != "/mysql-logo.png|MySQL" || o.PGIcon != 0 {
			t.Errorf("%s: images %v, drawn database %d; want the MySQL logo", name, o.Imgs, o.PGIcon)
		}
		use := strings.Join(o.UseAfter, "\n")
		if !strings.Contains(use, "From your MySQL client") || !strings.Contains(use, "Point your client at the time-travel port and add AS OF.") ||
			!strings.Contains(use, "It runs on DBTrail's copy, not on MySQL.") || strings.Contains(use, "PostgreSQL") {
			t.Errorf("%s: use cards %q", name, o.UseAfter)
		}
	}
	if got := strings.Join(out["mysql-growing"].Cards, "\n"); !strings.Contains(got, "the index MySQL still runs with the 128 MB default") {
		t.Errorf("mysql-growing: card %q", got)
	}
	if got := strings.Join(out["mysql-lost"].Cards, "\n"); !strings.Contains(got, "Capture lost its position in the binlog") || !strings.Contains(got, "oldest binlog still on the source") ||
		!strings.Contains(got, "SHOW BINARY LOGS") {
		t.Errorf("mysql-lost: card %q", got)
	}
	// The installation said PostgreSQL, the server on screen is MySQL: the
	// cards painted before the read said PostgreSQL and are said again.
	if got := strings.Join(out["mixed-mysql"].UseBefore, "\n"); !strings.Contains(got, "From your PostgreSQL client") {
		t.Errorf("mixed-mysql: cards before the read %q", got)
	}
	if out["mysql"].StatusLogo != "mysql" {
		t.Errorf("mysql: status strip logo %q", out["mysql"].StatusLogo)
	}
	t.Logf("PostgreSQL screen: %s", out["pg"].Screen)
	t.Logf("PostgreSQL cards: %q", out["pg"].UseAfter)
	t.Logf("PostgreSQL falling behind: %q", out["pg-growing"].Cards)
	t.Logf("PostgreSQL position lost: %q", out["pg-lost"].Cards)
}
