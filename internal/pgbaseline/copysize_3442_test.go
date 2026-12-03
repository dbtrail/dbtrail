package pgbaseline

import "testing"

// Each table's size is kept under its own key (#3442), so a running snapshot
// adds the size of the tables it has copied. Names that differ only by where
// the dot is, or by case, are different tables; a table with no size counts 0.
func TestCopyEstimateSizesPerTable(t *testing.T) {
	var sum copyTableSum
	sum.add(copyTableRow{schema: "a.b", table: "c", bytes: 10})
	sum.add(copyTableRow{schema: "a", table: "b.c", bytes: 20})
	sum.add(copyTableRow{schema: "Shop", table: "Orders", bytes: 30})
	sum.add(copyTableRow{schema: "shop", table: "orders", bytes: 40})
	sum.add(copyTableRow{schema: "shop", table: "gone", bytes: 0, unsized: 1})
	sum.add(copyTableRow{schema: "shop", table: "neg", bytes: -5})
	got := sum.estimate()
	want := map[string]int64{
		CopySizeKey("a.b", "c"):       10,
		CopySizeKey("a", "b.c"):       20,
		CopySizeKey("Shop", "Orders"): 30,
		CopySizeKey("shop", "orders"): 40,
		CopySizeKey("shop", "gone"):   0,
		CopySizeKey("shop", "neg"):    0,
	}
	if len(got.Sizes) != len(want) {
		t.Fatalf("sizes = %v, want %v", got.Sizes, want)
	}
	for k, v := range want {
		if s, ok := got.Sizes[k]; !ok || s != v {
			t.Errorf("size of %q = %d (present %v), want %d", k, s, ok, v)
		}
	}
	if got.Bytes != 100 || got.Tables != 6 {
		t.Errorf("sum = %d bytes over %d tables, want 100 over 6", got.Bytes, got.Tables)
	}
}
