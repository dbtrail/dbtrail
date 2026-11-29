package testutil

import (
	"os"
	"os/exec"
	"path"
	"testing"
)

// MySQLContainer is the container the integration tests' MySQL runs in, as
// CI and CONTRIBUTING.md start it.
const MySQLContainer = "bintrail-test-mysql"

// CopyMySQLDataFile copies one file of the test MySQL's data directory (a
// binlog, by its base name) to dst on the host. It reads the file from inside
// the container (`docker exec cat`) instead of `docker cp`, because CI keeps
// that data directory in memory (--tmpfs) and `docker cp` does not see a
// tmpfs mount: it would fail as if the file did not exist.
func CopyMySQLDataFile(t testing.TB, name, dst string) {
	t.Helper()
	if name == "" || path.Base(name) != name {
		t.Fatalf("CopyMySQLDataFile: %q is not a file name in the data directory", name)
	}
	cmd := exec.Command("docker", "exec", MySQLContainer, "cat", "/var/lib/mysql/"+name)
	var stderr []byte
	raw, err := cmd.Output()
	if ee, ok := err.(*exec.ExitError); ok {
		stderr = ee.Stderr
	}
	if err != nil {
		t.Fatalf("reading %s from the %s container: %v\n%s", name, MySQLContainer, err, stderr)
	}
	if len(raw) == 0 {
		t.Fatalf("reading %s from the %s container: the file is empty", name, MySQLContainer)
	}
	if err := os.WriteFile(dst, raw, 0o644); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
}
