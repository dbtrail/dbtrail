package sqlcompare

import (
	"bytes"
	"strings"
	"testing"
)

// A warning of the copy that is not a cut (#3215) is listed under the result,
// whatever its verdict, as the text report prints it.
func TestWriteTextListsCopyNotes_3215(t *testing.T) {
	const note = "Answered from its snapshot of 2026-04-30 03:20:00 UTC without the newest captured changes: " +
		"the newest captured changes of the tables it reads (shop.t1) cannot all be laid over the snapshot now."
	rep := &Report{Results: []Result{{Statement: "SELECT id FROM t1", Verdict: Equal, Route: "copy", RouteReason: "expensive_plan",
		SourceRows: 1, CopyRows: 1, CopyNotes: []string{note}}}, Counts: map[Verdict]int{Equal: 1}, Compared: 1}
	var b bytes.Buffer
	WriteText(&b, rep)
	t.Logf("the report:\n%s", b.String())
	if !strings.Contains(b.String(), "             copy warning: "+note+"\n") {
		t.Errorf("the report has no copy warning line:\n%s", b.String())
	}
}
