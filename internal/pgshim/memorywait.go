package pgshim

import (
	"fmt"
	"time"
)

// A report that waits for memory (#3446). The host holds a statement it has
// no memory for (RunOptions.MemoryWait) and, when none came free in its wait,
// refuses it with a NoMemoryError: the source answers it, as any statement
// the copy does not answer at the moment, counted as copy_no_memory.
//
// Not the rule of a busy copy (#3109), which refuses: there every worker had
// a statement and more workers is the operator's to give. This one is the
// machine's, at that moment, and the owner's decision is to answer.

// NoMemoryError: the statement was not run, for want of memory on the
// machine beside the reports running on the copy.
type NoMemoryError struct{ Waited time.Duration }

func (e *NoMemoryError) Error() string {
	return fmt.Sprintf("the machine had no memory available to run this on the copy beside the reports running there, and none came free in %s; try again in a moment", e.Waited)
}

// memoryWaitFor is RunOptions.MemoryWait and MemoryToSource for text.
//
// To the source only when the statement was sent to the copy for its cost: a
// connection that reaches its source, and a statement its plan there
// decided. Not one whose plan could not be asked because the source cannot
// be reached, nor one of the capture account's gate: the source must not, or
// cannot, run those.
func (s *session) memoryWaitFor(text string) (wait, toSource bool) {
	if s.copyReason == ReasonCopyCommand || !isSelectLike(text) {
		return false, false
	}
	if reads, why := readsOf(text, copyFuncs); why == "" && len(reads.refs) == 0 {
		// It reads no table (SELECT 1): nothing to wait with.
		return false, false
	}
	return true, s.canFallBack() && (s.copyReason == ReasonAnswersTheSame || s.copyReason == ReasonHeavyOnCopy)
}
