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
	stop := "bintrail-console server stop shop-mysql.dbs; bintrail-console server start shop-mysql.dbs"
	for _, c := range []struct {
		name  string
		e     ctlSchemasEdit
		quiet bool
		want  []string
		not   []string
	}{
		{"restarted", ctlSchemasEdit{CaptureRestarted: true}, true,
			[]string{"Recording restarted with this list.\n"}, []string{"Not recorded", "not being recorded"}},
		{"not being recorded", ctlSchemasEdit{}, false,
			[]string{"It is not being recorded; the list applies when it starts:  bintrail-console server start shop-mysql.dbs\n"}, []string{"restarted"}},
		{"quiet when already said", ctlSchemasEdit{}, true, nil, []string{"not being recorded"}},
		{"restart failed", ctlSchemasEdit{CaptureRestartError: "the capture is still stopping"}, true,
			[]string{"The recording did not restart with this list: the capture is still stopping\n", "Until it does, it records the list from before:  " + stop}, []string{"Recording restarted"}},
		{"not visible", ctlSchemasEdit{CaptureRestarted: true, NotVisible: []string{"delta"}}, true,
			[]string{`Not recorded: "delta". dbtrail_shop sees no database of that name on the source.`,
				"A database made later is recorded from its first table if dbtrail_shop can read it.",
				"If it exists, give dbtrail_shop SELECT on it, then:  " + stop}, nil},
		{"not readable", ctlSchemasEdit{CaptureRestarted: true, NotReadable: []string{"o'brien shop"}}, true,
			[]string{`Not recorded: "o'brien shop". dbtrail_shop cannot read it. Give dbtrail_shop SELECT on it, then:  ` + stop}, nil},
		{"not checked", ctlSchemasEdit{CaptureRestarted: true, CheckError: "dial tcp: i/o timeout"}, true,
			[]string{"Whether dbtrail_shop can read the databases added could not be checked: dial tcp: i/o timeout\n"}, nil},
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
	if got := schemasEditText(ctlSchemasEdit{NotVisible: []string{"x"}}, "my shop", "u", true); !strings.Contains(got, "server stop 'my shop'; bintrail-console server start 'my shop'") {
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
		out, err := run(t, map[string]any{"capture_restarted": true})
		if err != nil || !strings.Contains(out, "Changed \"shop\": schemas alpha,o'brien shop,delta.\nRecording restarted with this list.\n") {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("not visible", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture_restarted": true, "not_visible": []string{"delta"}})
		if err != nil || !strings.Contains(out, `Not recorded: "delta". dbtrail_shop sees no database of that name on the source.`) {
			t.Errorf("err %v, output:\n%s", err, out)
		}
	})
	t.Run("restart failed", func(t *testing.T) {
		out, err := run(t, map[string]any{"capture_restart_error": "the capture is still stopping"})
		if err == nil || !strings.Contains(out, "The recording did not restart with this list") {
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
