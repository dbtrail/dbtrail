//go:build !unix

package consoleapp

import "errors"

func execProgram(string, []string, []string) error {
	return errors.New("export iceberg runs on Linux and macOS only")
}
