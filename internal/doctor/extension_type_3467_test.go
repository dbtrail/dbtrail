package doctor

import (
	"slices"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// colRowsTyped feeds information_schema.COLUMNS with a DATA_TYPE per row:
// schema, table, column, column_key, data_type.
func colRowsTyped(rows ...[5]string) *sqlmock.Rows {
	r := sqlmock.NewRows([]string{
		"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION", "COLUMN_KEY",
		"DATA_TYPE", "COLUMN_TYPE", "IS_NULLABLE", "COLUMN_DEFAULT", "GENERATION_EXPRESSION", "CHARACTER_SET_NAME",
	})
	for i, c := range rows {
		r.AddRow(c[0], c[1], c[2], i+1, c[3], c[4], c[4], "YES", nil, nil, nil)
	}
	return r
}

// The columns VillageSQL reports for the #3467 measurement's tables, a view
// over one of them (same DATA_TYPE, never captured, so never a finding), and
// a MariaDB uuid column (no dot, not an extension type).
func vsqlColumns() *sqlmock.Rows {
	return colRowsTyped(
		[5]string{"shop", "items", "id", "PRI", "int"},
		[5]string{"shop", "items", "u", "", "vsql_uuid.uuid"},
		[5]string{"shop", "items", "c", "", "vsql_complex.COMPLEX"},
		[5]string{"shop", "orders", "id", "PRI", "int"},
		[5]string{"shop", "orders", "u", "", "uuid"},
		[5]string{"shop", "ukeys", "k", "PRI", "vsql_uuid.uuid"},
		[5]string{"shop", "v_items", "u", "", "vsql_uuid.uuid"},
	)
}

func vsqlTables(withOrders bool) *sqlmock.Rows {
	t := [][3]string{{"shop", "items", "BASE TABLE"}, {"shop", "ukeys", "BASE TABLE"}}
	if withOrders {
		t = append(t, [3]string{"shop", "orders", "BASE TABLE"})
	}
	return tabRows(t...)
}

func TestCheckExtensionTypes_namesEachColumnAndType_3467(t *testing.T) {
	db, mock, done := pkDB(t)
	defer done()
	mock.ExpectQuery("information_schema.COLUMNS").WillReturnRows(vsqlColumns())
	mock.ExpectQuery("information_schema.TABLES").WillReturnRows(vsqlTables(true))
	got := checkExtensionTypes(db, nil, snapshotPending)
	if got.Status != StatusWarn {
		t.Fatalf("status = %v (%s), want WARN: shop.orders is left to capture", got.Status, got.Detail)
	}
	if !slices.Equal(got.Subjects, []string{"shop.items", "shop.ukeys"}) {
		t.Errorf("subjects = %v, want the two base tables only (no view, no MariaDB uuid)", got.Subjects)
	}
	want := "2 table(s) with a column of a type a server extension defines: " +
		"shop.items (u vsql_uuid.uuid, c vsql_complex.COMPLEX); shop.ukeys (k vsql_uuid.uuid)"
	if got.Detail != want {
		t.Errorf("detail =\n%s\nwant\n%s", got.Detail, want)
	}
	if !strings.Contains(got.Remediation, "NOT captured") || strings.Contains(got.Remediation, "ALTER TABLE <schema>") {
		t.Errorf("remediation must say they are not captured and offer no statement:\n%s", got.Remediation)
	}
	if LightFor(got.Name, got.Kind) != LightKeys {
		t.Errorf("light = %q, want %q", LightFor(got.Name, got.Kind), LightKeys)
	}
	t.Logf("%s: %s\n%s", got.Name, got.Detail, got.Remediation)
}

// Nothing else to capture before the first snapshot: the first snapshot
// refuses, so the check says so as a FAIL, like a scope of key-less tables.
func TestCheckExtensionTypes_failsWhenNothingIsLeft_3467(t *testing.T) {
	db, mock, done := pkDB(t)
	defer done()
	mock.ExpectQuery("information_schema.COLUMNS").WillReturnRows(vsqlColumns())
	mock.ExpectQuery("information_schema.TABLES").WillReturnRows(vsqlTables(false))
	if got := checkExtensionTypes(db, nil, snapshotPending); got.Status != StatusFail {
		t.Errorf("status = %v (%s), want FAIL", got.Status, got.Detail)
	}
}

// A plain MySQL scope passes, and the key check is not moved by the new one.
func TestCheckExtensionTypes_plainMySQLPasses_3467(t *testing.T) {
	db, mock, done := pkDB(t)
	defer done()
	mock.ExpectQuery("information_schema.COLUMNS").WillReturnRows(colRowsTyped(
		[5]string{"shop", "orders", "id", "PRI", "int"},
		[5]string{"shop", "orders", "e", "", "enum"},
	))
	mock.ExpectQuery("information_schema.TABLES").WillReturnRows(tabRows([3]string{"shop", "orders", "BASE TABLE"}))
	if got := checkExtensionTypes(db, nil, snapshotPending); got.Status != StatusPass {
		t.Errorf("status = %v (%s), want PASS", got.Status, got.Detail)
	}
}
