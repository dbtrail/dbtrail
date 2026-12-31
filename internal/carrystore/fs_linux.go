//go:build linux

package carrystore

import (
	"os"
	"syscall"
)

// networkFS reports whether dir, or its nearest existing parent, is on NFS,
// whose clients drop a file's cached pages when its change time moves.
func networkFS(dir string) (string, bool) {
	var st syscall.Statfs_t
	for {
		err := syscall.Statfs(dir, &st)
		if err == nil {
			break
		}
		parent := parentDir(dir)
		if !os.IsNotExist(err) || parent == dir {
			return "", false
		}
		dir = parent
	}
	// NFS only: it is where the cost was measured, and where symbolic
	// links are sure to work. Another network file system can be opted in
	// with the environment variable.
	if int64(st.Type) == 0x6969 {
		return "nfs", true
	}
	return "", false
}

func otherNames(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && st.Nlink > 1
}
