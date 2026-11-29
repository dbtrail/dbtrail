package testutil

import (
	"os"
	"os/exec"
	"path"
	"testing"
)

// CopyContainerDataFile copies one file of a test server's data directory
// (/var/lib/mysql: a binlog, by its base name) out of its container to dst on
// the host. It reads the file from inside the container (`docker exec cat`)
// instead of `docker cp`, because CI keeps that data directory in memory
// (--tmpfs) and `docker cp` does not see a tmpfs mount: it fails as if the
// file did not exist. It works the same on a data directory on disk.
func CopyContainerDataFile(t testing.TB, container, name, dst string) {
	t.Helper()
	if container == "" {
		t.Fatalf("CopyContainerDataFile: no container named")
	}
	if name == "" || name == "." || name == ".." || path.Base(name) != name {
		t.Fatalf("CopyContainerDataFile: %q is not a file name in the data directory", name)
	}
	raw, err := exec.Command("docker", "exec", container, "cat", "/var/lib/mysql/"+name).Output()
	if err != nil {
		var stderr []byte
		if ee, ok := err.(*exec.ExitError); ok {
			stderr = ee.Stderr
		}
		t.Fatalf("reading %s from the %s container: %v\n%s", name, container, err, stderr)
	}
	if len(raw) == 0 {
		t.Fatalf("reading %s from the %s container: the file is empty", name, container)
	}
	if err := os.WriteFile(dst, raw, 0o644); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
}
