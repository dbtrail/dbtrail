//go:build unix

package consoleapp

import "syscall"

// execProgram replaces this process with the program at path.
func execProgram(path string, argv, env []string) error {
	return syscall.Exec(path, argv, env)
}
