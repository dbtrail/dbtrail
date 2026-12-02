package consoleapp

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// The port leaves out the copy's note of an answer read without its tables'
// newest changes when every table the statement reads was told of already
// (pgshim.OlderTailsNotReady); the router hands it console.PGOlderKind, whose
// name for that note must be the same, or the note is sent twice.
func TestPGRouterOlderTailsNotReadyIsTheConsolesKind(t *testing.T) {
	if pgshim.OlderTailsNotReady != console.PGOlderTailsNotReady {
		t.Fatalf("pgshim.OlderTailsNotReady %q, console.PGOlderTailsNotReady %q", pgshim.OlderTailsNotReady, console.PGOlderTailsNotReady)
	}
}
