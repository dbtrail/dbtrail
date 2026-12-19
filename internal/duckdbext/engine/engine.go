// Package engine asks the linked DuckDB for its version and platform, the
// two names DuckDB puts between the extension folder and the file. It is the
// only part of duckdbext that links the engine, so a package that only
// prints a probe's result does not.
package engine

import (
	"database/sql"
	"fmt"
	"log/slog"
	"sync"

	_ "github.com/duckdb/duckdb-go/v2" // the engine whose version and platform the folder is named after

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

var (
	once   sync.Once
	cached duckdbext.Engine
)

// query is the engine call; a test replaces it.
var query = queryEngine

// Identify is the linked engine's version and platform, asked once per
// process on a throwaway in-memory connection (no extension is loaded or
// installed by it). A failure is kept in Engine.Err and logged at WARN once,
// so a probe can say why it could not check.
func Identify() duckdbext.Engine {
	once.Do(func() { cached = identify() })
	return cached
}

func identify() duckdbext.Engine {
	v, p, err := query()
	if err == nil && (v == "" || p == "") {
		err = fmt.Errorf("DuckDB answered an empty version (%q) or platform (%q)", v, p)
	}
	if err != nil {
		slog.Warn("duckdb: could not read the engine's version and platform; extension files cannot be checked", "error", err)
		return duckdbext.Engine{Err: err}
	}
	return duckdbext.Engine{Version: v, Platform: p}
}

func queryEngine() (version, platform string, err error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return "", "", fmt.Errorf("open an in-memory DuckDB: %w", err)
	}
	defer db.Close()
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		return "", "", fmt.Errorf("read the DuckDB version: %w", err)
	}
	if err := db.QueryRow("PRAGMA platform").Scan(&platform); err != nil {
		return "", "", fmt.Errorf("read the DuckDB platform: %w", err)
	}
	return version, platform, nil
}
