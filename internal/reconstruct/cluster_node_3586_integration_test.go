//go:build integration

package reconstruct_test

import (
	"errors"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3586: a capture restart behind a proxy in front of a Percona XtraDB Cluster
// lands on another node, and capture records a change of server with the
// cluster both nodes belong to. An update read by id compares no binary log
// positions, so that move is no reason to refuse it: before, it was refused
// as renumbered and the schedule read the table again from the source. A
// change to any other server, and an update read by position, still refuse.

const clusterChangeSQL = `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, detected_at, cluster_uuid)
	VALUES ('b1', 'server_uuid', '3e11fa47-71ca-11e1-9e33-c80aa9429562', '4f22ab58-71ca-11e1-9e33-c80aa9429563', FROM_UNIXTIME(?), NULLIF(?, ''))`

const clusterOfBoth = "a1b2c3d4-0000-11ee-8000-000000000001"

func TestRefresh_aMoveToAnotherNodeOfTheClusterIsNotARenumbering_3586(t *testing.T) {
	for _, tc := range idWindowVariants {
		t.Run(tc.name, func(t *testing.T) {
			r, T := renumberRig(t, tc.deltas, tc.carry)
			testutil.MustExec(t, r.db, clusterChangeSQL, T.Add(5*time.Minute).Unix(), clusterOfBoth)
			// The new node numbers its files lower: by position the change
			// sorts before the cut; by id it comes after it.
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000002", 20, 100, T.Add(10*time.Minute), "2", `{"id":2,"status":"node2"}`)
			base, _, err := r.refreshErr(T.Add(time.Hour), tc.deltas, tc.carry)
			if err != nil {
				t.Fatalf("an update across a move within the cluster: %v", err)
			}
			if got, want := lagState(t, base, tc.deltas), []string{"1=A", "2=node2", "3=shipped"}; !equalStrings(got, want) {
				t.Fatalf("published %v, want %v", got, want)
			}
		})
	}
}

func TestRefresh_aChangeOfServerOutsideTheClusterStillRefuses_3586(t *testing.T) {
	for name, cluster := range map[string]string{
		"no cluster on record":                    "",
		"another cluster row, then one with none": "both",
	} {
		t.Run(name, func(t *testing.T) {
			r, T := renumberRig(t, false, false)
			if cluster == "both" {
				testutil.MustExec(t, r.db, clusterChangeSQL, T.Add(5*time.Minute).Unix(), clusterOfBoth)
			}
			testutil.MustExec(t, r.db, clusterChangeSQL, T.Add(6*time.Minute).Unix(), "")
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 20, 100, T.Add(10*time.Minute), "2", `{"id":2,"status":"other"}`)
			_, _, err := r.refreshErr(T.Add(time.Hour), false, false)
			if !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
				t.Fatalf("err = %v, want ErrBinlogRenumbered", err)
			}
		})
	}
}

func TestRefresh_byPositionAMoveWithinTheClusterStillRefuses_3586(t *testing.T) {
	// A snapshot written as before #3497, with no cut by id: its update reads
	// by position, where two nodes' files cannot be compared.
	t.Cleanup(reconstruct.WithoutCutByIDForTest())
	r, T := renumberRig(t, false, false)
	testutil.MustExec(t, r.db, clusterChangeSQL, T.Add(5*time.Minute).Unix(), clusterOfBoth)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 20, 100, T.Add(10*time.Minute), "2", `{"id":2,"status":"node2"}`)
	_, _, err := r.refreshErr(T.Add(time.Hour), false, false)
	if !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("err = %v, want ErrBinlogRenumbered", err)
	}
}

func TestRefresh_anIndexWhoseTablePredatesTheColumnRefusesAsBefore_3586(t *testing.T) {
	r, T := renumberRig(t, false, false)
	testutil.MustExec(t, r.db, `ALTER TABLE bintrail_server_changes DROP COLUMN cluster_uuid`)
	testutil.MustExec(t, r.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, detected_at)
		VALUES ('b1', 'server_uuid', 'a', 'b', FROM_UNIXTIME(?))`, T.Add(5*time.Minute).Unix())
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 20, 100, T.Add(10*time.Minute), "2", `{"id":2,"status":"x"}`)
	_, _, err := r.refreshErr(T.Add(time.Hour), false, false)
	if !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("err = %v, want ErrBinlogRenumbered", err)
	}
}
