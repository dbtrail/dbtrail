package sqlsandbox

// The wire: what the parent and a worker process say to each other. This
// file is all of it.
//
// It is JSON values on the worker's stdin and stdout, one after another, with
// no other framing:
//
//	parent -> worker   wireJob                 the statement and its limits
//	worker -> parent   wireResult{Ask}         only when the job has AskViews:
//	                                           the relations the statement names
//	parent -> worker   wireViews               the views script for those, or Refused
//	worker -> parent   wireResult              the rows, or a wireError
//
// A worker that was told More waits for the next wireJob on the same pipe;
// any other worker exits after its result.
//
// Nothing outside this package sees these types. What the rest of the
// program holds is a Runner and its Slot (Run(ctx, Job) (Result, error)),
// and the console and the MySQL port reach those through interfaces of their
// own (internal/console sqlRunner and sqlSlot, internal/shim FreeSQL). So
// another way of reaching a DuckDB (a DuckDB server spoken to over its own
// protocol, for one) replaces what is behind Run, and this file with it,
// without the callers changing.

// wireJob is what the parent writes to the child's stdin.
type wireJob struct {
	CopyDirs []string `json:"copy_dirs"`
	ViewsSQL string   `json:"views_sql"`
	// AskViews: ViewsSQL is empty, and the worker asks for the script once
	// it has parsed the statement (Job.ViewsFor).
	AskViews bool   `json:"ask_views,omitempty"`
	SQL      string `json:"sql"`
	// NoFileReaders: see Job.NoFileReaders.
	NoFileReaders bool   `json:"no_file_readers,omitempty"`
	Schema        string `json:"schema,omitempty"`
	TimeZone      string `json:"time_zone,omitempty"`
	MySQLClock    bool   `json:"mysql_clock,omitempty"`
	MySQLSpatial  bool   `json:"mysql_spatial,omitempty"`
	// BinaryBase64: Session.MySQLText. A binary column's cells are always
	// base64 (BinaryType).
	BinaryBase64 bool `json:"binary_base64,omitempty"`
	SelectLimit  int  `json:"select_limit,omitempty"`
	// SpatialFile, SpatialUnavailable: see SpatialExtension.
	SpatialFile        string `json:"spatial_file,omitempty"`
	SpatialUnavailable string `json:"spatial_unavailable,omitempty"`
	// KeepJoinOrder: see Session.KeepJoinOrder.
	KeepJoinOrder bool `json:"keep_join_order,omitempty"`
	// PostgresRules: see Session.PostgresRules.
	PostgresRules bool `json:"postgres_rules,omitempty"`
	// PostgresNames: see Session.PostgresNames.
	PostgresNames bool `json:"postgres_names,omitempty"`
	// MaxCells, CellsFloorRows: see Session.MaxCells.
	MaxCells       int `json:"max_cells,omitempty"`
	CellsFloorRows int `json:"cells_floor_rows,omitempty"`
	// SkipCommonSubplan: see Session.SkipCommonSubplan.
	SkipCommonSubplan bool `json:"skip_common_subplan,omitempty"`
	// JoinNDV: see Session.JoinNDV. Nil: no join check.
	JoinNDV map[string]float64 `json:"join_ndv,omitempty"`
	// TryConnectedJoinOrder: see Session.TryConnectedJoinOrder.
	TryConnectedJoinOrder bool `json:"try_connected_join_order,omitempty"`
	// JoinOrderByShape: see Session.JoinOrderByShape.
	JoinOrderByShape bool `json:"join_order_by_shape,omitempty"`
	// ImpliedInFilters: see Session.ImpliedInFilters.
	ImpliedInFilters bool `json:"implied_in_filters,omitempty"`
	// The worker's caps.
	Threads     int    `json:"threads"`
	MemoryLimit string `json:"memory_limit"`
	MaxRows     int    `json:"max_rows"`
	// MaxResultBytes is counted by the worker as it collects rows, so it
	// stops before building a result the parent would refuse anyway.
	MaxResultBytes int64 `json:"max_result_bytes"`
	// SpillDir is the private directory the parent made for this statement,
	// and SpillMaxBytes what it may hold (#2210). Empty: no spill.
	SpillDir      string `json:"spill_dir,omitempty"`
	SpillMaxBytes int64  `json:"spill_max_bytes,omitempty"`
	// SpoolDir is where a result past MaxResultBytes is written, as
	// spoolFile, up to SpoolMaxBytes (Limits.SpoolMaxBytes). Empty: refused
	// past MaxResultBytes.
	SpoolDir      string `json:"spool_dir,omitempty"`
	SpoolMaxBytes int64  `json:"spool_max_bytes,omitempty"`
	// TimeoutNS is the parent's wall clock, so the child can stop on its own
	// shortly after it if the parent is no longer there to kill it.
	TimeoutNS int64 `json:"timeout_ns"`
	// More: another job may follow this one on the same pipe (#2084), so the
	// worker does not exit after its result. Unset, the worker serves this
	// job and exits.
	More bool `json:"more,omitempty"`
}

// wireViews is the parent's answer to an Ask: the views script to install.
type wireViews struct {
	ViewsSQL string `json:"views_sql"`
	// Refused: there is no script, the parent refused the statement while
	// building it. Sent only to a worker that stays for another job, so it
	// ends this one instead of waiting; a worker that serves one job is
	// stopped.
	Refused bool `json:"refused,omitempty"`
}

// wireResult is what the child writes to stdout: a result, or a structured
// error. The child exits 0 in both cases; a non-zero exit is a protocol
// failure (it could not even read the job or encode its answer).
type wireResult struct {
	// Ask is the worker's question, not a result: the relations the
	// statement names, sent ahead of the result when the job has AskViews.
	Ask            *Refs    `json:"ask,omitempty"`
	Columns        []Column `json:"columns,omitempty"`
	Rows           [][]any  `json:"rows,omitempty"`
	Truncated      bool     `json:"truncated"`
	TruncatedCells int      `json:"truncated_cells"`
	// TruncatedBinary: see Result.TruncatedBinary.
	TruncatedBinary int `json:"truncated_binary,omitempty"`
	// CutByCells: see Result.CutByCells.
	CutByCells bool `json:"cut_by_cells,omitempty"`
	// Spooled: the rows are in the job's SpoolDir, SpoolRows of them, not in
	// Rows.
	Spooled   bool  `json:"spooled,omitempty"`
	SpoolRows int64 `json:"spool_rows,omitempty"`
	ElapsedNS int64 `json:"elapsed_ns"`
	// Child-side phase durations, ns (see Phases).
	OpenNS     int64      `json:"open_ns,omitempty"`
	LockdownNS int64      `json:"lockdown_ns,omitempty"`
	ViewsNS    int64      `json:"views_ns,omitempty"`
	Error      *wireError `json:"error,omitempty"`
	// SpatialNote: the statement calls an ST_ function and ran without the
	// spatial extension, and this is why (loadSpatial). With a result or
	// with an error.
	SpatialNote string `json:"spatial_note,omitempty"`
	// NoDatabase: Error is the copy's catalog error for a table written
	// with no database, on a job with none (noDatabaseTable, #3514).
	NoDatabase bool `json:"no_database,omitempty"`
	// CheckFailed: Error is from the checks that end the views script
	// (DeclineSQL), not from the statement (#3643).
	CheckFailed bool `json:"check_failed,omitempty"`
	// JoinOrder is joinOrderWritten when the join check ran the statement
	// in the order written, joinOrderConnected when it ran it in the order
	// written of a connected order of its tables (JoinOrderTables, the
	// names that qualify them, joinconnected.go), "" otherwise;
	// JoinCheckSkipped why the check could not be made, when it could not
	// (joinguard.go).
	JoinOrder        string `json:"join_order,omitempty"`
	JoinOrderTables  string `json:"join_order_tables,omitempty"`
	JoinCheckSkipped string `json:"join_check_skipped,omitempty"`
	// ConnectedOrderNote is why the join check tried a connected order
	// (TryConnectedJoinOrder) for a statement it refused and did not use
	// it; ConnectedOrderFailed when that is a step that did not work, not
	// a statement of another shape.
	ConnectedOrderNote   string `json:"connected_order_note,omitempty"`
	ConnectedOrderFailed bool   `json:"connected_order_failed,omitempty"`
	// JoinOrderByShape is the order the join order by shape
	// (Session.JoinOrderByShape, shapeorder.go) ran an answered statement
	// in: JoinOrderByShapeWritten, or JoinOrderByShapeConnected with its
	// tables in JoinOrderTables; JoinOrderByShapeFailed when picking it
	// failed on an error, and "" when the shape does not apply, both run in
	// the copy's own order with JoinOrderByShapeNote saying why. The note
	// never holds the engine's text of a step that read the statement or
	// its tables.
	JoinOrderByShape     string `json:"join_order_by_shape,omitempty"`
	JoinOrderByShapeNote string `json:"join_order_by_shape_note,omitempty"`
	// ImpliedInFilters is how many filters Session.ImpliedInFilters added
	// to the text that ran (orimplied.go); ImpliedInFiltersNote why it ran
	// as it was when a step of adding them did not work, a fixed text that
	// holds nothing of the statement.
	ImpliedInFilters     int    `json:"implied_in_filters,omitempty"`
	ImpliedInFiltersNote string `json:"implied_in_filters_note,omitempty"`
	// SemijoinFilters is how many filters a join with a filtered small
	// table implies were added to the text that ran (semijoin.go), under
	// the join check with Session.ImpliedInFilters; SemijoinFiltersNote why
	// it ran as it was when a step of adding them did not work, a fixed
	// text that holds nothing of the statement.
	SemijoinFilters     int    `json:"semijoin_filters,omitempty"`
	SemijoinFiltersNote string `json:"semijoin_filters_note,omitempty"`
	// SemijoinFiltersLeftOut: the filters were made and left out, because
	// the join check found the plan with them dangerous (logged at debug).
	SemijoinFiltersLeftOut string `json:"semijoin_filters_left_out,omitempty"`
	// ResidentBytes is the memory the worker holds after the statement, its
	// DuckDB closed; 0 where the platform does not say. Sent by a worker that
	// stays for another job (wireJob.More).
	ResidentBytes int64 `json:"resident_bytes,omitempty"`
}

type wireError struct {
	// Kind is one of errRefused, errQuery, errSession.
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

const (
	errRefused  = "refused"   // the statement's shape; nothing ran
	errQuery    = "query"     // DuckDB failed the statement
	errSession  = "session"   // the worker could not prepare its locked session
	errTooLarge = "too_large" // the result passed MaxResultBytes while collecting
	errSpool    = "spool"     // the result file could not be written
	// errJoinTooBig: the join check refused the statement before it ran
	// (joinguard.go); nothing ran.
	errJoinTooBig = "join_too_big"
)
