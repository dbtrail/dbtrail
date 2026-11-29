package console

import "testing"

// TestSourceServerIDOf (#3257): the source's server_id for Source_Server_Id,
// from the checkpoint file's identity first, else MariaDB's identity.
func TestSourceServerIDOf(t *testing.T) {
	for _, c := range []struct {
		file, identity string
		want           uint32
	}{
		{"fde:1732900000:12", "3e11fa47-71ca-11e1-9e33-c80aa9429562", 12},
		{"fde:1732900000:4294967295", "", 4294967295},
		{"fde:1732900000:4294967296", "", 0},
		{"", "server_id:7", 7},
		{"fde:1:9", "server_id:7", 9},
		{"fde:1:x", "server_id:7", 7},
		{"", "3e11fa47-71ca-11e1-9e33-c80aa9429562", 0},
		{"", "", 0},
		{"fde:", "server_id:", 0},
		{"FDE:1:9", "", 0},
	} {
		if got := sourceServerIDOf(c.file, c.identity); got != c.want {
			t.Errorf("sourceServerIDOf(%q, %q) = %d, want %d", c.file, c.identity, got, c.want)
		}
	}
}
