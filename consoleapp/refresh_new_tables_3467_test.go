package consoleapp

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
)

// #3467: a table capture leaves out for a column of an extension type is
// absent from the copy on purpose, so the new-tables check does not count it
// (it would ask for a full read at every update). Read from the index's
// newest snapshot, so once the column is dropped it counts again.
func TestWithoutExtensionTyped_3467(t *testing.T) {
	prev := extensionTypedTables
	t.Cleanup(func() { extensionTypedTables = prev })
	extensionTypedTables = func(context.Context, string) (map[string]string, error) {
		return map[string]string{"shop.Items": "extension type: column u is vsql_uuid.uuid"}, nil
	}
	ctx := context.Background()
	newTables := []string{"shop.items", "shop.orders"}
	if got := withoutExtensionTyped(ctx, "dsn", newTables, true); !slices.Equal(got, []string{"shop.orders"}) {
		t.Errorf("lower_case_table_names on: %v, want only shop.orders", got)
	}
	if got := withoutExtensionTyped(ctx, "dsn", newTables, false); !slices.Equal(got, newTables) {
		t.Errorf("case-sensitive names: shop.items is another table than shop.Items; got %v", got)
	}
	// The column dropped: the index no longer leaves it out.
	extensionTypedTables = func(context.Context, string) (map[string]string, error) { return nil, nil }
	if got := withoutExtensionTyped(ctx, "dsn", newTables, true); !slices.Equal(got, newTables) {
		t.Errorf("after the drop: %v, want both", got)
	}
	// The index not answering keeps the list.
	extensionTypedTables = func(context.Context, string) (map[string]string, error) { return nil, errors.New("down") }
	if got := withoutExtensionTyped(ctx, "dsn", newTables, true); !slices.Equal(got, newTables) {
		t.Errorf("index down: %v, want the list as it was", got)
	}
}

// A full read's extension-typed left-outs are not LeftOutKeys: otherwise the
// table stays out of the copy after its column is dropped, since the
// new-tables check skips every key until the next full read.
func TestLeftOutKeysSkipExtensionTyped_3467(t *testing.T) {
	keys := console.LeftOutKeys([]console.LeftOut{
		{Table: "shop.items", Schema: "shop", Name: "items", ExtensionType: true},
		{Table: "shop.a/b", Schema: "shop", Name: "a/b"},
	})
	if !slices.Equal(keys, []string{"shop.a/b"}) {
		t.Errorf("LeftOutKeys = %v, want only the name-problem table", keys)
	}
}

// The call in checkNewTables: a table the index leaves out for a column of an
// extension type is not named as new by an update (#3467).
func TestCheckNewTables_extensionTypedIsNotNew_3467(t *testing.T) {
	prevList, prevExt := listSourceTables, extensionTypedTables
	t.Cleanup(func() { listSourceTables, extensionTypedTables = prevList, prevExt })
	listSourceTables = func(context.Context, string, config.SSL, []string) ([]string, bool, error) {
		return []string{"demo.plain", "demo.later", "demo.fresh"}, false, nil
	}
	extensionTypedTables = func(context.Context, string) (map[string]string, error) {
		return map[string]string{"demo.later": "extension type: column x is vsql_uuid.uuid"}, nil
	}
	sup := refusedFixture(t)
	c := sup.checkNewTables(refreshRequest{ServerID: "a", SourceDSN: "src:pw@tcp(h:3306)/", IndexDSN: "idx:pw@tcp(h:3306)/i"}, []string{"demo.plain"})
	if !slices.Equal(c.all, []string{"demo.fresh"}) {
		t.Fatalf("new tables = %q, want only demo.fresh", c.all)
	}
}
