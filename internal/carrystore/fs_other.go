//go:build !linux && !darwin

package carrystore

import "os"

func networkFS(string) (string, bool) { return "", false }

// otherNames cannot be told here, so a stored file is never removed by Sweep
// on this platform: it would need the count to tell a carry in progress.
func otherNames(os.FileInfo) bool { return true }
