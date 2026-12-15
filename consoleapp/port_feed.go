package consoleapp

import (
	"context"
	"log/slog"
	"strings"
	"time"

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
func newPortFeed(ctx context.Context, rawURL, keepFor string, reg *console.Registry, bootS3 string) *portfeed.Feed {
	if strings.TrimSpace(rawURL) == "" {
		return nil
	}
	minAge := portfeed.DefaultMinAge
	if v := strings.TrimSpace(keepFor); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			slog.Warn("port feed: --port-feed-keep-for is not a duration like 2h or 30m; keeping the default",
				"value", keepFor, "default", portfeed.DefaultMinAge)
		} else if d == 0 {
			minAge = -1 // only the newest two
		} else {
			minAge = d
		}
	}
	f, err := portfeed.New(ctx, rawURL, portFeedBackupRoots(reg, bootS3))
	if err != nil {
		slog.Error("port feed: --port-feed-s3 is not a usable s3:// prefix, so no snapshot is published for the port's replicas",
			"value", rawURL, "error", err)
		return nil
	}
	f.SetMinAge(minAge)
	slog.Info("port feed: after each snapshot update and each full read, the server's newest snapshot is published for the port's replicas",
		"prefix", f.URL(), "keeps_newest", portfeed.Keep, "and_every_snapshot_younger_than", keepForWords(minAge))
	return f
}

func keepForWords(d time.Duration) string {
	if d < 0 {
		return "none"
	}
	return d.String()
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

// portFeedBootWarning is the line said at start when the feed is set and
// this daemon may publish nothing, or not on a schedule: the feed publishes
// after a snapshot update or a full read, and only this daemon's own.
func portFeedBootWarning(feed string, jobs bool, refreshEvery string) string {
	switch {
	case strings.TrimSpace(feed) == "":
		return ""
	case !jobs && refreshEvery == "":
		return "port feed: --port-feed-s3 is set, but DBTrail makes no snapshots here (the snapshot jobs of the web interface are off " +
			"and no refresh interval is set), so nothing will be published"
	case refreshEvery == "":
		return "port feed: no refresh interval is set, so a server's snapshot is published only after a full read and after the updates " +
			"its schedule in the web interface runs; a server with neither is not published again"
	}
	return ""
}
