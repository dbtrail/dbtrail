package sqlsandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"
)

// SpatialExtension is DuckDB's spatial extension for one statement (#3710).
// The zero value leaves the statement with the engine's own functions, as
// before.
//
// The worker loads the extension only for a statement that calls one of its
// ST_ functions (callsSpatial), never for the others: a worker opens a new DuckDB
// for every statement, and loading the extension into one took 25 to 38 ms
// on DuckDB 1.5.6 (a c7g, arm64), twice what a short statement spends between
// its job and its first row.
//
// The caller decides who gets it. The extension's functions are DuckDB's, and
// some give another answer than the source's function of the same name
// (ST_Distance_Sphere reads latitude first where MySQL reads longitude
// first), so a caller whose client writes the source's dialect leaves this
// zero, but for a statement whose calls the routing port wrote as macros
// checked against MySQL (Session.MySQLSpatial, spatialmacros.go).
type SpatialExtension struct {
	// File is the extension file, an absolute path, as the parent found it
	// (duckdbext.Probe): the worker's environment does not say where it is.
	File string
	// Unavailable is why there is no File, in the words `doctor` prints
	// (duckdbext.Result.Summary). Set when File is empty and the caller
	// would have given one; the worker hands it back for a statement that
	// calls an ST_ function, so the parent can say why that statement ran
	// without the extension.
	Unavailable string
}

// spatialPrefix starts the name of every scalar and aggregate function of
// the spatial extension but two that report the PROJ library's version
// (measured on 1.5.6: 159 names, all ST_;
// TestSpatialTextParametersAreKnown fails when a version adds another).
const spatialPrefix = "st_"

// engineSpatial are the ST_ functions the engine has without the extension
// (1.5.6; TestEngineSpatialFunctions fails when an engine has others). A
// statement that calls only these runs without the extension, as it always
// did: the extension gives st_astext and others more forms, and a call that
// was clear stops being so (with it loaded, st_astext('POINT(1 2)') fails
// with "Could not choose a best candidate function").
var engineSpatial = map[string]bool{
	"st_asbinary": true, "st_astext": true, "st_aswkb": true, "st_aswkt": true,
	"st_crs": true, "st_geomfromwkb": true, "st_intersects_extent": true, "st_setcrs": true,
}

// callsSpatial reports whether the statement tree names one of the
// extension's ST_ functions, at any depth and in any role (a scalar call, an
// aggregate, a window function): every node that has a function_name counts.
// A column, an alias or a text that starts with ST_ is not a function name.
func callsSpatial(node any) bool {
	switch x := node.(type) {
	case map[string]any:
		name, _ := x["function_name"].(string)
		if name = strings.ToLower(name); strings.HasPrefix(name, spatialPrefix) && !engineSpatial[name] {
			return true
		}
		for _, v := range x {
			if callsSpatial(v) {
				return true
			}
		}
	case []any:
		for _, e := range x {
			if callsSpatial(e) {
				return true
			}
		}
	}
	return false
}

// crsFunctions are the functions that take a coordinate system as text
// (measured on 1.5.6: the only two with a parameter named for one;
// TestSpatialTextParametersAreKnown fails when a version adds another).
// ST_Transform hands the text to the PROJ library, which opens files on its
// own, past allowed_directories and enable_external_access: with every
// restriction on, ST_Transform(g, 'EPSG:4326', '+init=/a/file:key') read
// /a/file, and its answer said whether the file was there and held that key.
// ST_SetCRS is the engine's and only labels a geometry, with any text; the
// form of ST_Transform that takes one coordinate system reads the label.
var crsFunctions = map[string]bool{"st_transform": true, "st_setcrs": true}

// crsCode is the only form of a coordinate system a statement may give: an
// authority and a code (EPSG:4326, OGC:CRS84, ESRI:102100), which PROJ looks
// up in the database inside the extension. A PROJ string, a pipeline, WKT,
// PROJJSON, a URN or a file name is not one.
//
// The authorities are the ones of that database. Any other word before the
// colon is refused: PROJ has an old reading of name:key as a key in the file
// called name.
var crsCode = regexp.MustCompile(`(?i)^(EPSG|ESRI|OGC|IGNF|NKG|NRCAN|IAU_2015):[A-Za-z0-9]+$`)

// refusedCRS returns why the statement may not run with the spatial
// extension, or "". It is asked only for a statement the extension is loaded
// for, so a statement that calls nothing but the engine's functions is not
// held to it.
//
// Every argument after the first of a crsFunctions call must be written in
// the statement as a code (crsCode), TRUE, FALSE or NULL. A column, an
// expression or a parameter is refused too: what it holds is not known here.
// ST_Transform must be given both coordinate systems, so it never reads one
// from a geometry's type, where ST_SetCRS, a GEOMETRY('...') type or a file
// in the copy may have put any text.
//
// The first argument is the geometry only when the call is written
// ST_Transform(g, ...). In g.ST_Transform(...) the parser keeps g as a schema
// (and t.g as a catalog and a schema) and the engine makes it the first
// argument later, *COLUMNS(...) becomes several arguments later, and a named
// argument may go to another place; each would move a coordinate system to
// the place this function skips, so each is refused. Anything before the
// name is, main too: which of main.f and t.main.f names a schema is the
// engine's to say, after this.
//
// Past what ST_Transform needs, a text on a type written in the statement
// must be a code as well, and so must ST_SetCRS's: nothing measured reads
// them once ST_Transform has both codes, and a version of the extension that
// does would find only codes.
func refusedCRS(node any) string {
	const how = " must be written in the statement as an authority and a code, such as 'EPSG:4326': a PROJ string, WKT, a file name, a column or an expression is not allowed here"
	switch x := node.(type) {
	case map[string]any:
		if name, _ := x["function_name"].(string); crsFunctions[strings.ToLower(name)] {
			for _, key := range []string{"catalog", "schema"} {
				if q, there := x[key]; there && q != "" {
					return name + " must be written with nothing before its name and the geometry as its first argument, " + name + "(g, ...), not as g." + name + "(...)"
				}
			}
			args, _ := x["children"].([]any)
			if len(args) > 0 && hasStar(args[0]) {
				return "the first argument of " + name + " may not be * or COLUMNS(...)"
			}
			codes := 0
			for i, a := range args {
				// name := value: the engine may put it in another place.
				if am, _ := a.(map[string]any); am == nil || am["alias"] != "" {
					return "the arguments of " + name + " must be given in order, without names"
				}
				if i == 0 {
					continue
				}
				if !crsArgumentAllowed(a) {
					return "the coordinate system given to " + name + how
				}
				if isCRSCode(a) {
					codes++
				}
			}
			if strings.EqualFold(name, "st_transform") && codes < 2 {
				return "ST_Transform must be given both coordinate systems, the one it reads and the one it writes: each" + how
			}
		}
		if name, _ := x["name"].(string); strings.EqualFold(name, "geometry") {
			mods, _ := x["user_type_modifiers"].([]any)
			for _, m := range mods {
				if !typeModifierAllowed(m) {
					return "the coordinate system of a GEOMETRY type" + how
				}
			}
		}
		for _, v := range x {
			if r := refusedCRS(v); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := refusedCRS(e); r != "" {
				return r
			}
		}
	}
	return ""
}

// hasStar: the tree holds a * or a COLUMNS(...).
func hasStar(node any) bool {
	switch x := node.(type) {
	case map[string]any:
		if x["class"] == "STAR" {
			return true
		}
		for _, v := range x {
			if hasStar(v) {
				return true
			}
		}
	case []any:
		for _, e := range x {
			if hasStar(e) {
				return true
			}
		}
	}
	return false
}

// typeModifierAllowed: what a GEOMETRY type is written with is a number, a
// NULL, or a text that is a code. A shape this does not know is refused.
func typeModifierAllowed(mod any) bool {
	m, ok := mod.(map[string]any)
	if !ok {
		return false
	}
	switch v := m["value"].(type) {
	case nil:
		return m["is_null"] == true
	case float64:
		return true
	case string:
		return crsCode.MatchString(v)
	}
	return false
}

// isCRSCode: arg is a text constant that is a code.
func isCRSCode(arg any) bool {
	a, _ := arg.(map[string]any)
	v, _ := a["value"].(map[string]any)
	ty, _ := v["type"].(map[string]any)
	text, _ := v["value"].(string)
	null, _ := v["is_null"].(bool)
	return a["class"] == "CONSTANT" && !null && ty["id"] == "VARCHAR" && crsCode.MatchString(text)
}

// crsArgumentAllowed: a text constant that is a code, a NULL, or TRUE or
// FALSE (always_xy), which the parser writes as a cast of 't' or 'f'.
func crsArgumentAllowed(arg any) bool {
	a, _ := arg.(map[string]any)
	if a["class"] == "CAST" {
		to, _ := a["cast_type"].(map[string]any)
		child, _ := a["child"].(map[string]any)
		return to["id"] == "BOOLEAN" && child["class"] == "CONSTANT"
	}
	if a["class"] != "CONSTANT" {
		return false
	}
	v, _ := a["value"].(map[string]any)
	if null, _ := v["is_null"].(bool); null {
		return true
	}
	ty, _ := v["type"].(map[string]any)
	text, _ := v["value"].(string)
	return ty["id"] == "VARCHAR" && crsCode.MatchString(text)
}

// spatialPredicate finds a call of one of spatialPredicateMacros.
var spatialPredicate = regexp.MustCompile(`\b_bintrail_st_(?:contains|within|intersects)\(`)

// wantsSpatial: the statement is one the extension is loaded for. On the
// MySQL port that is one whose macros need it (Session.MySQLSpatial), never
// one that names a function of the extension itself.
func wantsSpatial(job wireJob, stmt any) bool {
	if job.MySQLClock {
		return job.MySQLSpatial && spatialPredicate.MatchString(job.SQL)
	}
	return callsSpatial(stmt)
}

// loadSpatial loads the job's spatial extension when stmt calls one of its
// ST_ functions, and returns why the statement runs without it, "" when it was
// loaded or the statement does not need it; or, second, why the statement is
// refused and nothing was loaded (refusedCRS). A failure is never the
// statement's: it runs with the engine's own functions, as it did before
// there was an extension to load, and fails on its own if it calls one of
// the extension's.
//
// The file is loaded by its full path. Setting extension_directory to its
// folder and loading it by name works too, and would leave the session
// looking for httpfs in a folder only root may write.
//
// It runs before the restrictions (lockdownStatements). Measured on 1.5.6:
// with the extension loaded, enable_external_access = false still holds its
// readers to allowed_directories (ST_Read and a FROM 'x.gpkg' of a file
// outside them are refused, and so is every /vsi path), and its table
// functions are refused before that by name (allowedTableFunctions).
func loadSpatial(ctx context.Context, conn *sql.Conn, job wireJob, stmt any) (note, refusal string) {
	if (job.SpatialFile == "" && job.SpatialUnavailable == "") || !wantsSpatial(job, stmt) {
		return "", ""
	}
	if job.SpatialFile == "" {
		return job.SpatialUnavailable, ""
	}
	if reason := refusedCRS(stmt); reason != "" {
		return "", reason
	}
	if _, err := conn.ExecContext(ctx, "LOAD '"+strings.ReplaceAll(job.SpatialFile, "'", "''")+"'"); err != nil {
		first, _, _ := strings.Cut(err.Error(), "\n")
		return job.SpatialFile + " cannot be loaded: " + first, ""
	}
	return "", ""
}

// spatialHint ends the engine's error for a statement that called an ST_
// function and ran without the spatial extension. It names no folder: the
// reader may be a user of the console, and the folder is the host's (#3096).
const spatialHint = "This statement calls an ST_ function, and DuckDB's spatial extension could not be loaded on this server, so only the engine's own functions were there. The console's log says why, and `bintrail doctor` on the server says where the extension is looked for."

// spatialSaid holds when each reason was last logged, so a missing extension
// is one line an hour in the log, not one per statement. An hour and not
// once: the line is the only place that says why a file that is there did
// not load, and a log is rotated.
var spatialSaid sync.Map

const spatialSayEvery = time.Hour

// logSpatialNote says, once an hour for each reason, why statements that
// call the spatial extension's functions run without it.
func logSpatialNote(out wireResult) {
	if out.SpatialNote == "" {
		return
	}
	now := time.Now()
	if last, said := spatialSaid.Load(out.SpatialNote); said && now.Sub(last.(time.Time)) < spatialSayEvery {
		return
	}
	spatialSaid.Store(out.SpatialNote, now)
	slog.Warn("sql on the copy: a statement that calls a function of DuckDB's spatial extension ran without it; this is said once an hour for each reason", "why", out.SpatialNote)
}
