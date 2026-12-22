package cliapp

import (
	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// probeSpatial is what doctor and status say about DuckDB's spatial
// extension file on this machine (#3683): cli.ProbeSpatial, which the
// console's SQL worker goes by too.
func probeSpatial() duckdbext.Result { return cli.ProbeSpatial() }

func init() {
	// The shared status command prints the section only when a binary asks:
	// this one does, bintrail-pg does not.
	cli.StatusExtensions = func() []duckdbext.Result { return []duckdbext.Result{probeSpatial()} }
}
