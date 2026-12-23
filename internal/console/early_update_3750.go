package console

// EarlyUpdateNewTablesReason is NewTablesActionReason for an update the
// schedule started between slots for a change of a table's columns (#3750,
// #3533): it takes no full read for new tables, which would read the source
// between slots, and the next slot's update decides. The page keys on the
// words "the next scheduled run decides" to say there is nothing to fix.
const EarlyUpdateNewTablesReason = "this update was started between scheduled runs for a change of a table's columns; the next scheduled run decides the full read for these tables"
