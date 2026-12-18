package reconstruct

import (
	"os"
	"testing"
)

// shippedRewriteMinBase is RewriteMinBase as the package sets it.
var shippedRewriteMinBase int64

// The fixtures of this package are table files of a few KB, far under the
// base floor a rewrite is staged for (RewriteMinBase). Every test runs with
// no floor; the floor's own tests (rewritedue_3681_test.go) set it back.
func TestMain(m *testing.M) {
	shippedRewriteMinBase = RewriteMinBase
	RewriteMinBase = 0
	os.Exit(m.Run())
}
