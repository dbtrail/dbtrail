package query

import "time"

// MayHoldAfterID is MayHoldAfter for a window read by id (#3497): how many of
// the archives of an hour below the floor of a fetch at since may hold an
// event with an id above after, by the rule a fetch by id moves its start by
// (archivesMayHoldByID): a recorded archive whose highest id is above after,
// or one with no record written after since less the clock margin. No binlog
// coordinate is compared: after capture moved between servers that number
// their files apart, an archived change can sort before the anchor and still
// come after it.
func (a ArchiveHeads) MayHoldAfterID(since time.Time, after uint64) int {
	_, n := archivesMayHoldByID(a.rows, since, after, 0)
	return n
}
