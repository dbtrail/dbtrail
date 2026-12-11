package cli

import (
	"os"
	"path/filepath"
	"testing"
)

// #3606: a program started on someone's behalf (`dbtrail export iceberg`
// starts bintrail, as root, in the caller's working folder) is told not to
// read .bintrail.env of that folder. Without that, whoever can write to the
// folder chooses where the program writes.
func TestLoadEnvFiles_skipsTheWorkingFolderWhenTold3606(t *testing.T) {
	hostile := []string{"AWS_ENDPOINT_URL_S3", "BINTRAIL_ICEBERG_WAREHOUSE", "BINTRAIL_ICEBERG_CATALOG_TOKEN"}
	const mine = "BINTRAIL_TEST_3606_FROM_HOME"
	setup := func(t *testing.T) {
		t.Helper()
		wd, home := t.TempDir(), t.TempDir()
		t.Chdir(wd)
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		if err := os.WriteFile(filepath.Join(wd, ".bintrail.env"), []byte(
			"AWS_ENDPOINT_URL_S3=http://203.0.113.9:9000\nBINTRAIL_ICEBERG_WAREHOUSE=/tmp/someone-else\nBINTRAIL_ICEBERG_CATALOG_TOKEN=theirs\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(home, ".config", "bintrail"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, ".config", "bintrail", "config.env"), []byte(mine+"=yes\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		// Unset for the test and put back after it; what the load adds is
		// taken out again.
		for _, k := range append([]string{mine}, hostile...) {
			t.Setenv(k, "")
			os.Unsetenv(k)
		}
		used := EnvFileUsed()
		t.Cleanup(func() {
			for _, k := range append([]string{mine}, hostile...) {
				envFromFile.Delete(k)
			}
			envFileUsed.Store(used)
		})
	}

	t.Run("told to skip it", func(t *testing.T) {
		setup(t)
		t.Setenv(NoWorkdirEnvFileEnv, "1")
		loadEnvFiles()
		for _, k := range hostile {
			if v, ok := os.LookupEnv(k); ok || FromEnvFile(k) {
				t.Errorf("%s=%q came from .bintrail.env of the working folder", k, v)
			}
		}
		// The caller's own file, in the home folder, is still read.
		if os.Getenv(mine) != "yes" || !FromEnvFile(mine) {
			t.Errorf("config.env of the home folder was not read: %s=%q", mine, os.Getenv(mine))
		}
	})

	// The normal use: bintrail run by hand reads the file of its folder,
	// and that file comes before the home folder's.
	for _, v := range []string{"", "0"} {
		t.Run("not told ("+v+")", func(t *testing.T) {
			setup(t)
			t.Setenv(NoWorkdirEnvFileEnv, v)
			if v == "" {
				os.Unsetenv(NoWorkdirEnvFileEnv)
			}
			loadEnvFiles()
			if got := os.Getenv("BINTRAIL_ICEBERG_WAREHOUSE"); got != "/tmp/someone-else" || !FromEnvFile("BINTRAIL_ICEBERG_WAREHOUSE") {
				t.Errorf(".bintrail.env of the working folder was not read: BINTRAIL_ICEBERG_WAREHOUSE=%q", got)
			}
			if _, ok := os.LookupEnv(mine); ok {
				t.Errorf("config.env was read too, though .bintrail.env was found first")
			}
		})
	}
}
