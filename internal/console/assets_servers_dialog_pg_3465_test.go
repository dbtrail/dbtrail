package console

import (
	"encoding/json"
	"strings"
	"testing"
)

// The Servers dialog's opening sentence names the database family the
// installation serves (#3465, #2815): PostgreSQL on one that serves
// PostgreSQL, MySQL otherwise, as before. buildServersModal of app.js is run
// here with node over a stand-in for the DOM, with installFamily as
// loadServers sets it from GET /api/servers.
func TestServersDialog_namesTheInstalledFamily_3465(t *testing.T) {
	js := readAsset(t, "app.js")
	script := functionBody(t, js, "function serversMonitorDB(") + "\n" +
		functionBody(t, js, "function buildServersModal(") + `
function el(tag, attrs, ...kids) {
  const n = { tag, attrs: attrs || {}, kids: [], append(...k) { this.kids.push(...k.filter((x) => x != null)); }, addEventListener() {} };
  n.append(...kids);
  return n;
}
function textOf(n) {
  if (n == null) return "";
  if (typeof n === "string") return n;
  return (n.attrs.text || "") + n.kids.map(textOf).join("");
}
function find(n, pred) {
  if (n == null || typeof n === "string") return null;
  if (pred(n)) return n;
  for (const k of n.kids) { const f = find(k, pred); if (f) return f; }
  return null;
}
const sessionMay = () => true;
const closeServersModal = () => {};
const showServerForm = () => {};
let installFamily = { family: "", mixed: null };
const out = {};
for (const f of ["", "mysql", "postgres", "something-else"]) {
  installFamily = { family: f, mixed: null };
  const scrim = buildServersModal();
  out[f] = textOf(find(scrim, (n) => n.attrs["data-capability"] === "monitor"));
}
console.log(JSON.stringify(out));
`
	var got map[string]string
	if err := json.Unmarshal(runNodeConnect(t, script), &got); err != nil {
		t.Fatal(err)
	}
	const mysql = "This process can also monitor a new MySQL database for you: add one below and DBTrail checks it's ready, sets up its index, and starts capturing changes; no terminal needed."
	for family, want := range map[string]string{
		"":               mysql, // no server yet: as before
		"mysql":          mysql,
		"something-else": mysql,
		"postgres":       strings.Replace(mysql, "MySQL", "PostgreSQL", 1),
	} {
		if got[family] != want {
			t.Errorf("family %q says\n  %q\nwant\n  %q", family, got[family], want)
		}
	}
	if strings.Contains(got["postgres"], "MySQL") || strings.Contains(got["postgres"], "MariaDB") {
		t.Errorf("a PostgreSQL installation's dialog names MySQL: %q", got["postgres"])
	}
}

// The dialog is built before GET /api/servers answers when it opens, so
// refreshServersList sets the word again from what that answer said.
func TestServersDialog_theWordFollowsTheServerList_3465(t *testing.T) {
	body := functionBody(t, readAsset(t, "app.js"), "async function refreshServersList(")
	load := strings.Index(body, "await loadServers()")
	set := strings.Index(body, `getElementById("servers-monitor-db")`)
	if load < 0 || set < 0 || set < load || !strings.Contains(body, "serversMonitorDB(installFamily.family)") {
		t.Fatalf("refreshServersList does not set the dialog's database after loadServers: load %d, set %d", load, set)
	}
}
