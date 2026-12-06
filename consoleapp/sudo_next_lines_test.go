package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
)

// The commands `server add` and `snapshot run` end on work when pasted: with
// sudo when this one ran through it, and for either database.
func TestNextLinesKeepSudo(t *testing.T) {
	old := processEUID
	t.Cleanup(func() { processEUID = old })
	for name, c := range map[string]struct {
		euid       int
		user, prog string
		prefix     string
	}{
		"through sudo":          {0, "ubuntu", "dbtrail", "sudo dbtrail"},
		"root, no sudo":         {0, "", "dbtrail", "dbtrail"},
		"a plain user":          {1000, "", "dbtrail", "dbtrail"},
		"SUDO_USER left behind": {1000, "ubuntu", "dbtrail", "dbtrail"},
		"a path":                {1000, "", `/tmp/my\ stack/dbtrail`, `/tmp/my\ stack/dbtrail`},
	} {
		t.Run(name, func(t *testing.T) {
			processEUID = func() int { return c.euid }
			t.Setenv("SUDO_USER", c.user)
			asProg(t, c.prog)
			var add bytes.Buffer
			printFirstSnapshotNext(context.Background(), nil, ctlCheckResponse{Name: "shop"}, "", progWriter{&add})
			if want := "Next, the first copy of its tables:  " + c.prefix + " snapshot run shop\n"; add.String() != want {
				t.Errorf("server add\n got %q\nwant %q", add.String(), want)
			}
			for _, flavor := range []string{console.FlavorPostgres, console.FlavorMySQL, console.FlavorMariaDB} {
				port := "The MySQL port:  "
				if flavor == console.FlavorPostgres {
					port = "The PostgreSQL port:  "
				}
				for _, s := range []struct {
					st   ctlScheduleState
					err  error
					line string
				}{
					{ctlScheduleState{Schedule: &ctlSchedule{Every: "5m", Runnable: true, NextMethod: console.BackupMethodRefresh}}, nil, ""},
					{ctlScheduleState{DefaultOnFirst: true}, nil, "See:  " + c.prefix + " snapshot status shop"},
					{ctlScheduleState{}, nil, ":  " + c.prefix + " snapshot schedule shop --every "},
					{ctlScheduleState{}, errors.New("boom"), "See it:  " + c.prefix + " snapshot status shop"},
				} {
					got := useProgName(snapshotDoneText(ctlServer{Name: "shop", Flavor: flavor, HasSource: true, SQLFresh: true}, console.BaselineStatus{Tables: 2}, s.st, s.err))
					t.Log(got)
					if !strings.HasSuffix(got, "\n"+port+c.prefix+" port status") || !strings.Contains(got, s.line) {
						t.Errorf("%s: snapshot run ends %q, want %q and %q", flavor, got, port+c.prefix+" port status", s.line)
					}
					if flavor == console.FlavorPostgres && strings.Contains(got, "MySQL") {
						t.Errorf("says MySQL: %q", got)
					}
				}
			}
		})
	}
}
