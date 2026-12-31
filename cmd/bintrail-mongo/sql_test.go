package main

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

func TestWriteResult(t *testing.T) {
	res := sqlsandbox.Result{
		Columns: []sqlsandbox.Column{{Name: "id"}, {Name: "who"}, {Name: "note"}},
		Rows:    [][]any{{int64(1) << 60, map[string]any{"city": "Bogotá"}, "two\nlines"}, {2, []any{"a", 1}, nil}},
	}
	for format, want := range map[string]string{
		"table": "id                   who                note\n1152921504606846976  {\"city\":\"Bogotá\"}  two\\nlines\n2                    [\"a\",1]            NULL\n",
		"CSV":   "id,who,note\n1152921504606846976,\"{\"\"city\"\":\"\"Bogotá\"\"}\",\"two\nlines\"\n2,\"[\"\"a\"\",1]\",\n",
	} {
		var b strings.Builder
		if err := writeResult(&b, format, res); err != nil || b.String() != want {
			t.Errorf("%s: %v\n got %q\nwant %q", format, err, b.String(), want)
		}
	}
	var b strings.Builder
	if err := writeResult(&b, "json", sqlsandbox.Result{Columns: res.Columns}); err != nil || !strings.Contains(b.String(), `"rows": []`) {
		t.Errorf("json without rows: %v %s", err, b.String())
	}
}
