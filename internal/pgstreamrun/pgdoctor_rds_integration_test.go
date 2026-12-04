//go:build integration

package pgstreamrun

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Amazon RDS and Aurora are told by the setting only they have.
func TestSourceOnRDS(t *testing.T) {
	dsn := testutil.SkipIfNoPostgres(t)
	ctx := context.Background()
	for _, want := range []bool{false, true} {
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		if want {
			cfg.RuntimeParams["options"] = "-c rds.logical_replication=off"
		}
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if got := sourceOnRDS(ctx, conn); got != want {
			t.Errorf("sourceOnRDS = %t, want %t", got, want)
		}
		_ = conn.Close(ctx)
		if sourceOnRDS(ctx, conn) {
			t.Error("a failed query is not a yes")
		}
	}
}
