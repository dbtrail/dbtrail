package carrystore

import "path/filepath"

func parentDir(dir string) string { return filepath.Dir(filepath.Clean(dir)) }
