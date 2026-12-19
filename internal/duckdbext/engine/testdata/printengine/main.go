// Command printengine prints the version of the DuckDB engine it links.
// TestTheProgramNamesItsEngine builds it with go build, as the released
// programs are built, and reads the module versions the binary carries.
package main

import (
	"fmt"
	"os"

	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
)

func main() {
	e := engine.Identify()
	if e.Err != nil {
		fmt.Fprintln(os.Stderr, e.Err)
		os.Exit(1)
	}
	fmt.Print(e.Version)
}
