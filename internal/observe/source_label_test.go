package observe

import "testing"

func TestSourceLabel(t *testing.T) {
	for in, want := range map[string]string{"": "default", "e102dc38f5b61814": "e102dc38f5b61814", "default": "default"} {
		if got := SourceLabel(in); got != want {
			t.Errorf("SourceLabel(%q) = %q, want %q", in, got, want)
		}
	}
}
