package consoleapp

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// #3780: `server edit --schemas` says what the change did to the recording,
// not only that the list was saved.
func TestSchemasEditText(t *testing.T) {
	const again = " (stopping marks a recorded capture loss as read):  bintrail-console server stop shop-mysql.dbs && bintrail-console server start shop-mysql.dbs\n"
	for _, c := range []struct {
		name  string
		e     ctlSchemasEdit
		quiet bool
		want  []string
		not   []string
	}{
		{"restarted", ctlSchemasEdit{Capture: "restarted"}, true,
			[]string{"Recording restarted with this list.\n"}, []string{"Not recorded", "not being recorded"}},
		{"not being recorded", ctlSchemasEdit{}, false,
			[]string{"It is not being recorded; the list applies when it starts:  bintrail-console server start shop-mysql.dbs\n"}, []string{"restarted"}},
		{"quiet when already said", ctlSchemasEdit{}, true, nil, []string{"not being recorded"}},
		{"starting", ctlSchemasEdit{Capture: "starting", CaptureDetail: "it has not reached the source yet"}, true,
			[]string{"Recording is restarting with this list (it has not reached the source yet). bintrail-console server list shows when it runs.\n"}, []string{"Nothing is recorded", "list from before"}},
		{"failed", ctlSchemasEdit{Capture: "failed", CaptureDetail: "Error 1045: Access denied"}, true,
			[]string{"Recording restarted with this list and stopped: Error 1045: Access denied\nNothing is recorded until that is fixed.\n"}, nil},
		{"lock waiting", ctlSchemasEdit{Capture: "lock_waiting", CaptureDetail: "another DBTrail process holds this server's capture and records the list it started with; this one starts with the new list once that one lets go"}, true,
			[]string{"Not restarted: another DBTrail process holds this server's capture", "Until then, the recording keeps the list from before.\n"}, nil},
		{"not visible", ctlSchemasEdit{Capture: "restarted", NotVisible: []string{"delta"}}, true,
			[]string{`Not recorded: "delta". dbtrail_shop sees no database of that name on the source.`,
				"A database made later is recorded from its first table if dbtrail_shop can read it.",
				"If it exists, give dbtrail_shop SELECT on it, then" + again}, nil},
		{"not readable", ctlSchemasEdit{Capture: "restarted", NotReadable: []string{"o'brien shop"}}, true,
			[]string{`Not recorded: "o'brien shop". dbtrail_shop cannot read it. Give dbtrail_shop SELECT on it, then` + again}, nil},
		{"not checked", ctlSchemasEdit{Capture: "restarted", CheckError: "dial tcp: i/o timeout"}, true,
			[]string{"Whether the databases added are recorded could not be checked: dial tcp: i/o timeout\n"}, nil},
		{"retrying", ctlSchemasEdit{Capture: "retrying", CaptureDetail: "dial tcp: connection refused"}, true,
			[]string{"Recording restarted with this list and stopped: dial tcp: connection refused\nDBTrail starts it again by itself."}, []string{"until that is fixed"}},
		{"stopped meanwhile", ctlSchemasEdit{Capture: "stopped"}, true,
			[]string{"It was stopped meanwhile and is not being recorded; the list applies when it starts:  bintrail-console server start shop-mysql.dbs\n"}, nil},
		{"PostgreSQL", ctlSchemasEdit{Capture: "next_start"}, true,
			[]string{"Not applied yet: the recording keeps the list from before until it is started again" + again}, []string{"restarted with"}},
		{"missing, another case", ctlSchemasEdit{Capture: "restarted", Missing: []string{"shop"}, SpelledAs: map[string]string{"shop": "Shop"}}, true,
			[]string{`Not recorded: "shop". The source has no database of that name.`, `The source has "Shop": names are compared with their case`}, []string{"SELECT"}},
		{"not in the snapshot", ctlSchemasEdit{Capture: "restarted", NotInSnapshot: []string{"delta"}}, true,
			[]string{`Not recorded: "delta". DBTrail could not read the definitions of its tables; DBTrail's log says why. To try again` + again}, nil},
		{"not readable, not being recorded", ctlSchemasEdit{NotReadable: []string{"locked"}}, true,
			[]string{"Give dbtrail_shop SELECT on it.\n"}, []string{"server stop"}},
		{"not readable, the command starts it", ctlSchemasEdit{Capture: schemasCaptureStartsBelow, NotReadable: []string{"locked"}}, true,
			[]string{"Give dbtrail_shop SELECT on it, then" + again}, []string{"Recording"}},
	} {
		got := schemasEditText(c.e, "shop-mysql.dbs", "dbtrail_shop", c.quiet)
		t.Logf("%s:\n%s", c.name, got)
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: missing %q in\n%s", c.name, w, got)
			}
		}
		for _, w := range c.not {
			if strings.Contains(got, w) {
				t.Errorf("%s: says %q:\n%s", c.name, w, got)
			}
		}
	}
	// A name the shell would split is quoted in the commands it prints.
	if got := schemasEditText(ctlSchemasEdit{}, "my shop", "u", false); !strings.Contains(got, "server start 'my shop'") {
		t.Errorf("unquoted server name:\n%s", got)
	}
}

// The command as it was run on the live source, with what the daemon
// answers now.
func TestServerEditSchemasSaysWhatItRecords(t *testing.T) {
	saved := func(edit map[string]any) map[string]any {
		return map[string]any{"id": "id1", "name": "shop", "has_source": true, "source_host": "db1", "source_port": "3306",
			"source_user": "dbtrail_shop", "schemas": "alpha,o'brien shop,delta", "schemas_edit": edit}
	}
	run := func(t *testing.T, edit map[string]any) (string, error) {
		d, c := newFakeDaemon(t)
		editServers(d, "running")
		d.on("PATCH /api/servers/id1", 200, saved(edit))
		var out bytes.Buffer
		err := runServerEdit(context.Background(), c, "shop", editFlags{Schemas: "alpha,o'brien shop,delta"}, namedFlags("schemas"), &fakeAsker{t: t}, strings.NewReader(""), &out)
		for _, call := range d.calls {
			if strings.Contains(call, "/monitor/") {
				t.Errorf("made %s: the daemon restarts the capture itself", call)
			}
		}
		t.Logf("output:\n%s", out.String())
		return out.String(), err
	}
	t.Run("restarted", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture": "restarted"})
		if err != nil || !strings.Contains(out, "Changed \"shop\": schemas alpha,o'brien shop,delta.\nRecording restarted with this list.\n") {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("not visible", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture": "restarted", "not_visible": []string{"delta"}})
		if err != nil || !strings.Contains(out, `Not recorded: "delta". dbtrail_shop sees no database of that name on the source.`) {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("still starting: not an error", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture": "starting", "capture_detail": "the capture is still stopping; it starts again by itself, with the login saved now, once it has"})
		if err != nil || !strings.Contains(out, "Recording is restarting with this list") {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("failed", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture": "failed", "capture_detail": "Error 1045: Access denied"})
		if err == nil || !strings.Contains(out, "Nothing is recorded until that is fixed") {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("retrying by itself: not an error", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture": "retrying", "capture_detail": "dial tcp: connection refused"})
		if err != nil || !strings.Contains(out, "starts it again by itself") {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("an older daemon", func(t *testing.T) {
		out, err := run(t, nil)
		if err != nil || strings.Contains(out, "Recording restarted") {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
}
