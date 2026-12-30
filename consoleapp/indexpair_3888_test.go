package consoleapp

import (
	"context"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// Without BINTRAIL_INDEX_PAIR nothing is started and the command's context
// is left as it was; a value that cannot be used is refused before the
// first connection.
func TestStartIndexPair_3888(t *testing.T) {
	const dsn = "root:secret@tcp(history:3306)/bintrail_index"
	newCmd := func() *cobra.Command {
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		return cmd
	}

	t.Setenv(indexPairEnv, "")
	cmd := newCmd()
	before := cmd.Context()
	pair, err := startIndexPair(cmd, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Context() != before {
		t.Fatal("the context was replaced with no pair set")
	}
	pair.arm()
	if err := pair.stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}

	for _, c := range []struct{ pair, after, want string }{
		{"a:3306", "", "exactly two"},
		{"a:3306,b", "", "want host:port"},
		{"a:3306,a:3306", "", "named twice"},
		{"a:3306,b:3306", "soon", "is not a duration"},
		{"a:3306,b:3306", "5s", "too short"},
	} {
		t.Setenv(indexPairEnv, c.pair)
		t.Setenv(indexPairTakeoverEnv, c.after)
		_, err := startIndexPair(newCmd(), dsn)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%q, %q: err = %v, want %q", c.pair, c.after, err, c.want)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Fatalf("the password is in the error: %v", err)
		}
	}

	// Two addresses nothing answers at: the keeper starts, finds neither,
	// changes nothing, and stops when told.
	t.Setenv(indexPairEnv, "127.0.0.1:1,127.0.0.1:2")
	t.Setenv(indexPairTakeoverEnv, "30s")
	cmd = newCmd()
	pair, err = startIndexPair(cmd, dsn)
	if err != nil {
		t.Fatal(err)
	}
	pair.arm()
	pair.arm()
	if err := pair.stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if cmd.Context().Err() == nil {
		t.Fatal("stop left the command's context open")
	}
}
