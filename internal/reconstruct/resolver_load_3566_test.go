package reconstruct

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// #3566: a refused snapshot update logged "no snapshots found; run `bintrail
// snapshot` first; run `bintrail snapshot` first" every five minutes on a new
// PostgreSQL install, where no command takes a schema snapshot.
func TestResolverLoadError_3566(t *testing.T) {
	other := errors.New("dial tcp 10.0.0.5:3306: connect: connection refused")
	cases := []struct {
		name     string
		err      error
		pg       bool
		advice   int  // how many times the command is named
		noSnaps  bool // errors.Is(..., metadata.ErrNoSnapshots)
		contains string
	}{
		{"PostgreSQL, no schema snapshot yet", metadata.ErrNoSnapshots, true, 0, true, "with the first change it captures of it"},
		{"PostgreSQL, no schema snapshot yet, wrapped", fmt.Errorf("latest: %w", metadata.ErrNoSnapshots), true, 0, true, "no table shape yet"},
		{"PostgreSQL, the index cannot be read", other, true, 0, false, "connection refused"},
		{"MySQL, no schema snapshot yet", metadata.ErrNoSnapshots, false, 1, true, "no snapshots found"},
		{"MySQL, the index cannot be read", other, false, 1, false, "connection refused"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := resolverLoadError(c.err, c.pg)
			msg := got.Error()
			t.Logf("%s", msg)
			if n := strings.Count(msg, "`bintrail snapshot`"); n != c.advice {
				t.Errorf("names `bintrail snapshot` %d times, want %d", n, c.advice)
			}
			if errors.Is(got, metadata.ErrNoSnapshots) != c.noSnaps {
				t.Errorf("errors.Is(ErrNoSnapshots) = %v, want %v", !c.noSnaps, c.noSnaps)
			}
			if !errors.Is(got, c.err) && !c.noSnaps {
				t.Errorf("does not wrap %v", c.err)
			}
			if !strings.HasPrefix(msg, "load schema resolver: ") || !strings.Contains(msg, c.contains) {
				t.Errorf("message %q, want it to begin with the step and say %q", msg, c.contains)
			}
			if c.pg && strings.Contains(msg, "MySQL") {
				t.Errorf("a PostgreSQL message says MySQL: %q", msg)
			}
		})
	}
}
