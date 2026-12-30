package console

import (
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
)

func TestNameCharRefusal_3899(t *testing.T) {
	for _, tc := range []struct {
		name string
		want string // "" = allowed; else what the refusal must hold
	}{
		{"prod", ""},
		{"prod eu-1 (réplica)", ""},
		{"продакшн", ""},
		{"本番", ""},
		{"قاعدة", ""},
		{"a b", ""},      // a plain space
		{"a\u00a0b", ""}, // a no-break space is Zs, not refused
		{"prod\nrm -rf", "a line break (U+000A) is character 5"},
		{"a\tb", "a tab (U+0009) is character 2"},
		{"a\x1b[31m", "a control character (U+001B) is character 2"},
		{"a\x7f", "a control character (U+007F) is character 2"},
		{"a\u0085b", "a control character (U+0085) is character 2"},
		{"a\u2028b", "a line separator (U+2028) is character 2"},
		{"a\u2029b", "a paragraph separator (U+2029) is character 2"},
		{"prod\u202egnp.exe", "an invisible text-direction character (U+202E) is character 5"},
		{"pr\u200bod", "an invisible zero-width character (U+200B) is character 3"},
		{"é\u00adb", "an invisible format character (U+00AD) is character 2"},
	} {
		err := NameCharRefusal(tc.name)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%q refused: %v", tc.name, err)
		case tc.want != "" && err == nil:
			t.Errorf("%q allowed", tc.name)
		case tc.want != "":
			if !errors.Is(err, ErrNameCharacter) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%q: err = %v, want it to hold %q", tc.name, err, tc.want)
			}
			// The refusal never prints the character.
			for _, c := range err.Error() {
				if NameCharRefusal(string(c)) != nil {
					t.Errorf("%q: the refusal itself holds U+%04X", tc.name, c)
				}
			}
		}
	}
}

func TestRegistryRefusesUnshownNameChars_3899(t *testing.T) {
	r, path := tmpRegistry(t)
	if _, err := r.Add(ServerEntry{Name: "pr\u200bod", DSN: "u:p@tcp(h:3306)/db"}); !errors.Is(err, ErrNameCharacter) {
		t.Fatalf("Add: err = %v, want ErrNameCharacter", err)
	}
	if got := registryErrStatus(NameCharRefusal("a\nb")); got != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", got)
	}
	ok, err := r.Add(ServerEntry{Name: "prod", DSN: "u:p@tcp(h:3306)/db"})
	if err != nil {
		t.Fatal(err)
	}
	renamed := ok
	renamed.Name = "prod\u202e"
	if err := r.Update(renamed); !errors.Is(err, ErrNameCharacter) {
		t.Fatalf("rename: err = %v, want ErrNameCharacter", err)
	}

	// A name saved before the rule: put in the file the way it was written
	// then. It loads, takes other edits, and can be renamed.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	old := strings.Replace(string(raw), "name: prod", `name: "pr\u200bod"`, 1)
	if old == string(raw) {
		t.Fatalf("the file does not hold the name as expected:\n%s", raw)
	}
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err = LoadRegistry(path)
	if err != nil {
		t.Fatalf("a name saved before the rule is refused at load: %v", err)
	}
	e, found := r.Get(ok.ID)
	if !found || e.Name != "pr\u200bod" {
		t.Fatalf("loaded entry = %+v, %v", e, found)
	}
	e.BaselineDir = "/b"
	if err := r.Update(e); err != nil {
		t.Errorf("another edit of a server with an old name: %v", err)
	}
	e.Name = "pr\u200bod2"
	if err := r.Update(e); !errors.Is(err, ErrNameCharacter) {
		t.Errorf("a new name that still holds the character: err = %v", err)
	}
	e.Name = "prod"
	if err := r.Update(e); err != nil {
		t.Errorf("renaming an old name to a clean one: %v", err)
	}
}
