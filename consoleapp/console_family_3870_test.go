package consoleapp

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3870: BINTRAIL_CONSOLE_FAMILY says which family the installation was made
// for. A value that is not a family is said once and ignored: it changes
// words only, so it never stops the start.
func TestResolveConsoleFamily_3870(t *testing.T) {
	for _, tc := range []struct {
		v, want string
		warns   bool
	}{
		{"", "", false},
		{"postgres", console.FamilyPostgres, false},
		{"PostgreSQL", console.FamilyPostgres, false},
		{"mysql", console.FamilyMySQL, false},
		{"mariadb", console.FamilyMySQL, false},
		{"pgsql", "", true},
	} {
		var w bytes.Buffer
		if got := resolveConsoleFamily(tc.v, &w); got != tc.want {
			t.Errorf("%q: family %q, want %q", tc.v, got, tc.want)
		}
		said := w.String()
		if (said != "") != tc.warns {
			t.Errorf("%q: said %q", tc.v, said)
		}
		if tc.warns && (!strings.Contains(said, console.FamilySettingEnv) || !strings.Contains(said, `"pgsql"`) || !strings.Contains(said, "postgres or mysql")) {
			t.Errorf("the warning does not name the setting, the value and what it takes: %q", said)
		}
	}
}
