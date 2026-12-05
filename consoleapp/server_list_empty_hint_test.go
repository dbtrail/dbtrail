package consoleapp

import (
	"bytes"
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
)

// With no servers, `server list` names the command that adds one. Nothing on
// the machine says whether it was installed for MySQL or for PostgreSQL
// servers, so it names both: the first line as it always was, the second the
// PostgreSQL one the installers print. Neither says "MySQL", so the one a
// PostgreSQL user reads carries no other database's name.
func TestServerListEmptyNamesBothCommands(t *testing.T) {
	saved := prog
	t.Cleanup(func() { prog = saved })

	const pgArgs = "--flavor postgres -h <host> -u dbtrail -p -d <dbname> --publication bintrail_pub --name <dbname>"
	for _, tc := range []struct{ prog, word string }{
		{canonicalProg, "bintrail-console"},
		{"./dbtrail", "./dbtrail"},
		{"dbtrail", "dbtrail"},
		{`/opt/my\ stack/dbtrail`, `/opt/my\ stack/dbtrail`},
	} {
		t.Run(tc.word, func(t *testing.T) {
			prog = tc.prog
			d, c := newFakeDaemon(t)
			d.on("GET /api/servers", 200, map[string]any{"servers": []any{}})
			var out bytes.Buffer
			if err := runServerList(context.Background(), c, "text", progWriter{&out}); err != nil {
				t.Fatal(err)
			}
			want := "No servers yet. Add one:  " + tc.word + " server add -h <host> -u dbtrail -p\n" +
				"For PostgreSQL:  " + tc.word + " server add " + pgArgs + "\n"
			if out.String() != want {
				t.Errorf("got:\n%s\nwant:\n%s", out.String(), want)
			}
			if strings.Contains(strings.ToLower(out.String()), "mysql") {
				t.Errorf("the empty list names MySQL:\n%s", out.String())
			}
		})
	}

	// The PostgreSQL line is the one the installers print at their
	// connect step, word for word after "server add".
	for _, f := range []string{"../install.sh", "../install-server.sh"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		m := regexp.MustCompile(`server add (--flavor postgres [^"\n]*)"`).FindAllSubmatch(b, -1)
		if len(m) != 1 {
			t.Fatalf("%s: %d PostgreSQL server add lines, want 1", f, len(m))
		}
		if got := string(m[0][1]); got != pgArgs {
			t.Errorf("%s says server add %s; server list says server add %s", f, got, pgArgs)
		}
	}
	if !strings.Contains(emptyServerListHint, "server add "+pgArgs+"\n") {
		t.Errorf("the hint does not carry the installers' arguments:\n%s", emptyServerListHint)
	}
}
