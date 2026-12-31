//go:build !unix

package mongobaseline

func lockDir(string) (func(), error) { return func() {}, nil }
