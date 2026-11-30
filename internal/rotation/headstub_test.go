package rotation

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// No test reaches a real bucket: a test that uploads to a fake one and does
// not answer the HEAD itself sees an error, which rotation treats as "not
// comparable" and answers by uploading again.
func init() {
	headObjectSizeFunc = func(context.Context, *s3.Client, string, string) (int64, bool, bool, error) {
		return 0, false, false, errors.New("test: no S3 HEAD answer installed")
	}
}
