package consoleapp

import (
	"context"
	"log/slog"
	"strings"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/portfeed"
)

// portFeedKicker is the part of *portfeed.Feed the refresh uses; a test
// records the kicks through it.
type portFeedKicker interface {
	Kick(serverID, serverName, localRoot string)
}

// newPortFeed is the feed for --port-feed-s3, nil when it is not set or does
// not parse. A bad value is said and turns the feed off: under `watch` this
// process is also the capture, and a typo in a publishing option must not
// stop it.
func newPortFeed(ctx context.Context, rawURL string, reg *console.Registry, bootS3 string) *portfeed.Feed {
	if strings.TrimSpace(rawURL) == "" {
		return nil
	}
	f, err := portfeed.New(ctx, rawURL, portFeedBackupRoots(reg, bootS3))
	if err != nil {
		slog.Error("port feed: --port-feed-s3 is not a usable s3:// prefix, so no snapshot is published for the port's replicas",
			"value", rawURL, "error", err)
		return nil
	}
	slog.Info("port feed: after every snapshot update, each server's newest snapshot is published for the port's replicas",
		"prefix", f.URL(), "keeps", portfeed.Keep)
	return f
}

// portFeedBackupRoots names every backup destination the feed must stay out
// of: the command-line server's and each registered server's, read again at
// every round because servers are added and changed while the daemon runs.
func portFeedBackupRoots(reg *console.Registry, bootS3 string) func() []string {
	return func() []string {
		out := []string{}
		if bootS3 != "" {
			out = append(out, bootS3)
		}
		if reg == nil {
			return out
		}
		for _, e := range reg.List() {
			if e.BaselineS3 != "" {
				out = append(out, e.BaselineS3)
			}
		}
		return out
	}
}
