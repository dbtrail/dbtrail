//go:build !unix

package consoleapp

import (
	"errors"
	"io/fs"
	"os"
)

func fileOwner(fs.FileInfo) (uint32, bool) { return 0, false }

func openNoFollow(string) (*os.File, error) {
	return nil, errors.New("port connect runs on Linux and macOS only")
}
