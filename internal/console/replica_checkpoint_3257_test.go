package console

import (
	"errors"
	"strings"
	"testing"
)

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

// TestReplicaCheckpointErrorScrubbed: an error that repeats the index's or
// the source's connection, or their passwords, reaches the client without
// them.
func TestReplicaCheckpointErrorScrubbed(t *testing.T) {
	e := ServerEntry{DSN: "root:Idx-secret@tcp(127.0.0.1:1)/idx", SourceDSN: "dbtrail:Src-pass@tcp(db1:3306)/"}
	err := scrubbedFor(e, errors.New("open root:Idx-secret@tcp(127.0.0.1:1)/idx: refused; the source said Src-pass is wrong; Idx-secret again"))
	if msg := err.Error(); strings.Contains(msg, "Idx-secret") || strings.Contains(msg, "Src-pass") || !strings.Contains(msg, "refused") {
		t.Errorf("scrubbed: %q", msg)
	}
}
