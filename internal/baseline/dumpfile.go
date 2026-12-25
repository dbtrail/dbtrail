package baseline

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// A mydumper dump written with --compress keeps every .sql and .dat file
// compressed on disk: <db>.<table>.00000.sql.zst, <db>.<table>-schema.sql.zst
// (zstd), or the same with .gz (gzip). The `metadata` file stays plain. The
// readers here take such a file as it is and decompress it while they read
// (#3821): nothing is written back to disk, so a dump compressed to save room
// in the working folder never needs the room of the plain one.

// dumpCompressionSuffixes are the endings mydumper adds to a compressed file.
var dumpCompressionSuffixes = []string{".zst", ".gz"}

// plainDumpName is name without the ending mydumper adds to a compressed
// file, and whether it had one. Only a .sql or .dat file counts: a bare
// "notes.gz" beside the dump is not a dump file.
func plainDumpName(name string) (string, bool) {
	lower := strings.ToLower(name)
	for _, suf := range dumpCompressionSuffixes {
		if !strings.HasSuffix(lower, suf) {
			continue
		}
		plain := name[:len(name)-len(suf)]
		if p := strings.ToLower(plain); strings.HasSuffix(p, ".sql") || strings.HasSuffix(p, ".dat") {
			return plain, true
		}
	}
	return name, false
}

// dumpFilePath is the path a dump file is found at: plainPath when it
// exists, otherwise its compressed form when that one does. With neither it
// is plainPath, so the caller's open fails with the name it asked for.
func dumpFilePath(plainPath string) string {
	if _, err := os.Stat(plainPath); err == nil || !errors.Is(err, os.ErrNotExist) {
		return plainPath
	}
	for _, suf := range dumpCompressionSuffixes {
		if _, err := os.Stat(plainPath + suf); err == nil {
			return plainPath + suf
		}
	}
	return plainPath
}

// openDumpFile opens a dump file for reading its text, compressed or not.
// The caller closes what it gets.
func openDumpFile(path string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	lower := strings.ToLower(path)
	switch {
	case strings.HasSuffix(lower, ".zst"):
		// One decoder goroutine: a table's files are already read by as
		// many workers as the host has CPUs.
		zr, err := zstd.NewReader(f, zstd.WithDecoderConcurrency(1))
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("read compressed dump file %s: %w", path, err)
		}
		return &compressedDumpFile{Reader: zr, closeDecoder: func() error { zr.Close(); return nil }, file: f}, nil
	case strings.HasSuffix(lower, ".gz"):
		gr, err := gzip.NewReader(f)
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("read compressed dump file %s: %w", path, err)
		}
		return &compressedDumpFile{Reader: gr, closeDecoder: gr.Close, file: f}, nil
	}
	return f, nil
}

// readDumpFile is os.ReadFile for a dump file, compressed or not.
func readDumpFile(path string) ([]byte, error) {
	r, err := openDumpFile(path)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

type compressedDumpFile struct {
	io.Reader
	closeDecoder func() error
	file         *os.File
}

func (c *compressedDumpFile) Close() error {
	derr := c.closeDecoder()
	if err := c.file.Close(); err != nil {
		return err
	}
	return derr
}
