//go:build darwin

package carrystore

import (
	"os"
	"syscall"
)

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
	b := make([]byte, 0, len(st.Fstypename))
	for _, c := range st.Fstypename {
		if c == 0 {
			break
		}
		b = append(b, byte(c))
	}
	if string(b) == "nfs" {
		return "nfs", true
	}
	return "", false
}

func otherNames(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && st.Nlink > 1
}
