package mongocapture

import (
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/event"
)

func TestQuietPosition(t *testing.T) {
	for data, want := range map[string]uint64{
		"826592F0A0000000012B0429296E1404": clusterPosition(0x6592F0A0, 1) - 1,
		"826592F0A0000000002B":             clusterPosition(0x6592F09F, 0xffffffff),
		"826592F0A00000":                   0,
		"846592F0A0000000012B":             0,
		"82zz92F0A0000000012B":             0,
	} {
		token, err := bson.Marshal(bson.D{{Key: "_data", Value: data}})
		if err != nil {
			t.Fatal(err)
		}
		if got := quietPosition(token); got != want {
			t.Errorf("%s: %d, want %d", data, got, want)
		}
	}
}

func TestParseScope(t *testing.T) {
	for _, f := range []event.Filters{{}, {Schemas: map[string]bool{"a": true, "b": true}}, {Tables: map[string]bool{"a.b c": true}}} {
		if got, err := ParseScope(ScopeText(&f)); err != nil || !reflect.DeepEqual(got, f) {
			t.Errorf("%+v came back as %+v, %v", f, got, err)
		}
	}
	if _, err := ParseScope("everything"); err == nil {
		t.Error("a text that is not a scope was taken")
	}
}
