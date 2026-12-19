package main

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/cli"
)

// TestStatusHasNoExtensionsSection (#3683): the DuckDB spatial extension is
// for the MySQL port only, so this binary does not hand the shared status
// command a probe and its status says nothing about it.
func TestStatusHasNoExtensionsSection(t *testing.T) {
	if cli.StatusExtensions != nil {
		t.Fatal("bintrail-pg sets cli.StatusExtensions; its status would print the DuckDB extensions section")
	}
}
