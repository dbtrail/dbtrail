package mongocapture

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/status"
)

// status explains these reasons and does not import this package.
func TestSkipReasonsAreTheOnesStatusExplains(t *testing.T) {
	for ours, theirs := range map[string]string{
		SkipNoImages:    status.CaptureSkipReasonDocumentImages,
		SkipNotStorable: status.CaptureSkipReasonDocumentNotStorable,
		SkipLongName:    status.CaptureSkipReasonCollectionName,
	} {
		if ours != theirs {
			t.Errorf("capture records %q, status explains %q", ours, theirs)
		}
	}
}
