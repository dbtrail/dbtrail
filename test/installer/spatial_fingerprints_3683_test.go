//go:build spatial_fingerprints

package installer

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestSpatialFingerprintsMatchDuckDB downloads, from DuckDB's own extension
// repository, every build install-server.sh has a SHA-256 line for, and
// compares the line with the unpacked file, and the file's last 512 bytes
// with internal/duckdbext/testdata when that holds them. It needs the
// network (about 28 MB per line), so it runs only with its tag: on the
// release workflow, before anything is published, and by hand after adding
// a line:
//
//	go test -tags spatial_fingerprints ./test/installer/ -run '^TestSpatialFingerprintsMatchDuckDB$' -count=1 -v
//
// ci.yml runs it too, nightly and on main, and on a pull request that
// changes install-server.sh: DuckDB may publish a new build of the extension
// for a version it already has.
func TestSpatialFingerprintsMatchDuckDB(t *testing.T) {
	client := &http.Client{Timeout: 5 * time.Minute}
	for key, want := range fingerprints(t) {
		var version, plat string
		for i := range key {
			if key[i] == ' ' {
				version, plat = key[:i], key[i+1:]
			}
		}
		url := "https://extensions.duckdb.org/" + version + "/" + plat + "/spatial.duckdb_extension.gz"
		t.Run(version+" "+plat, func(t *testing.T) {
			resp, err := client.Get(url)
			if err != nil {
				t.Fatalf("%s: %v", url, err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s: HTTP %d", url, resp.StatusCode)
			}
			zr, err := gzip.NewReader(io.LimitReader(resp.Body, 256<<20))
			if err != nil {
				t.Fatalf("%s is not gzip: %v", url, err)
			}
			h := sha256.New()
			var tail []byte
			n, err := io.Copy(io.MultiWriter(h, tailWriter{&tail}), io.LimitReader(zr, 256<<20+1))
			if err != nil {
				t.Fatalf("%s: %v", url, err)
			}
			got := hex.EncodeToString(h.Sum(nil))
			t.Logf("%s: %d bytes unpacked, SHA-256 %s", url, n, got)
			if got != want {
				t.Errorf("install-server.sh has %s for DuckDB %s on %s; DuckDB's file unpacks to %s", want, version, plat, got)
			}
			footer, err := os.ReadFile(filepath.Join("..", "..", "internal", "duckdbext", "testdata", "spatial-"+version+"-"+plat+".footer"))
			switch {
			case err != nil:
				t.Errorf("internal/duckdbext/testdata has no footer for this line (%v): add the last 512 bytes of the unpacked file there", err)
			case string(footer) != string(tail):
				t.Errorf("the last 512 bytes of DuckDB's file are not internal/duckdbext/testdata's")
			}
		})
	}
}

// tailWriter keeps the last 512 bytes written to it.
type tailWriter struct{ b *[]byte }

func (w tailWriter) Write(p []byte) (int, error) {
	*w.b = append(*w.b, p...)
	if len(*w.b) > 512 {
		*w.b = append([]byte(nil), (*w.b)[len(*w.b)-512:]...)
	}
	return len(p), nil
}
