package consoleapp

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestEraseDeletedRowsCmd_3935(t *testing.T) {
	const route = "POST /api/servers/id1/deleted-rows/erase"
	run := func(rows int, answer string, yes, tty bool, keys, where []string) (*fakeDaemon, []string, string, error) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		var steps []string
		d.handlers[route] = func(b map[string]any) (int, any) {
			if b["dry_run"] == true {
				steps = append(steps, "count")
			} else {
				steps = append(steps, "erase")
			}
			return 200, map[string]any{"rows": rows}
		}
		ask := &fakeAsker{t: t, tty: tty, lines: map[string]string{
			"Erase 2 kept rows of shop.orders for good, here and in the bucket? [y/N]":                           answer,
			"No kept row of shop.orders has that key now. Make sure none deleted until now is kept later? [y/N]": answer,
		}}
		var out bytes.Buffer
		err := runEraseDeletedRows(context.Background(), c, "shop", "shop.orders", keys, where, yes, ask, &out)
		return d, steps, out.String(), err
	}
	for _, c := range []struct {
		name               string
		rows               int
		answer             string
		yes, tty           bool
		keys, where        []string
		steps, out, failed string
	}{
		{name: "yes to the question", rows: 2, answer: "y", tty: true, where: []string{"customer_id=7"}, steps: "count erase", out: "Erased 2 kept rows"},
		{name: "no is the default", rows: 2, tty: true, where: []string{"customer_id=7"}, steps: "count", out: "Nothing was changed"},
		{name: "nothing matches", tty: true, where: []string{"customer_id=7"}, steps: "count", out: "No kept row"},
		{name: "a key with no row yet", answer: "y", tty: true, keys: []string{"7"}, steps: "count erase", out: "Erased 0 kept rows"},
		{name: "--yes asks nothing", rows: 2, yes: true, keys: []string{"7"}, steps: "erase", out: "Erased 2"},
		{name: "no terminal and no --yes", keys: []string{"7"}, failed: "--yes"},
		{name: "which rows", failed: "--key"},
		{name: "both ways", keys: []string{"7"}, where: []string{"a=1"}, failed: "--key"},
		{name: "not column=value", yes: true, where: []string{"customer_id"}, failed: "column=value"},
		{name: "a column twice", yes: true, where: []string{"a=1", "a=2"}, failed: "twice"},
	} {
		_, steps, out, err := run(c.rows, c.answer, c.yes, c.tty, c.keys, c.where)
		if (err != nil) != (c.failed != "") || err != nil && !strings.Contains(err.Error(), c.failed) {
			t.Errorf("%s: error %v, want %q", c.name, err, c.failed)
		}
		if strings.Join(steps, " ") != c.steps || !strings.Contains(out, c.out) {
			t.Errorf("%s: steps %v, output %q", c.name, steps, out)
		}
	}
	d, _, _, _ := run(2, "", true, false, nil, []string{"note=a=b", "customer_id=7"})
	if m, _ := d.bodies[route]["match"].(map[string]any); m["note"] != "a=b" || m["customer_id"] != "7" {
		t.Errorf("body: %v", d.bodies[route])
	}
}
