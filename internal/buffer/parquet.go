package buffer

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

const tsFormat = "2006-01-02 15:04:05"

// WriteParquet writes result rows to a Parquet file at outputPath using the
// same 15-column schema as archive.ArchivePartition. The output files are
// compatible with parquetquery.Fetch for querying.
func WriteParquet(rows []query.ResultRow, outputPath, compression string) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}

	cfg := baseline.WriterConfig{
		Compression:  compression,
		RowGroupSize: baseline.DefaultRowGroupSize,
		Metadata: map[string]string{
			"bintrail.buffer.timestamp": time.Now().UTC().Format(time.RFC3339),
			"bintrail.buffer.version":   "1.0.0",
		},
	}

	w, err := baseline.NewWriter(outputPath, archive.BinlogEventColumns, cfg)
	if err != nil {
		return 0, fmt.Errorf("create parquet writer: %w", err)
	}

	var closed bool
	defer func() {
		if !closed {
			w.Close()             //nolint
			os.Remove(outputPath) //nolint
		}
	}()

	var count int64
	for i := range rows {
		r := &rows[i]
		values, nulls, err := rowToParquet(r)
		if err != nil {
			return count, fmt.Errorf("marshal row %d: %w", r.EventID, err)
		}
		if err := w.WriteRow(values, nulls); err != nil {
			return count, fmt.Errorf("write row: %w", err)
		}
		count++
	}

	closed = true
	if err := w.Close(); err != nil {
		os.Remove(outputPath) //nolint
		return count, fmt.Errorf("close writer: %w", err)
	}
	return count, nil
}

// rowToParquet converts a ResultRow to the string values and null flags
// expected by baseline.Writer.WriteRow. Column order matches
// archive.BinlogEventColumns (17 columns).
func rowToParquet(r *query.ResultRow) ([]string, []bool, error) {
	gtidStr := ""
	gtidNull := true
	if r.GTID != nil {
		gtidStr = *r.GTID
		gtidNull = false
	}

	connIDStr := ""
	connIDNull := true
	if r.ConnectionID != nil {
		connIDStr = strconv.FormatUint(uint64(*r.ConnectionID), 10)
		connIDNull = false
	}

	queryTextStr := ""
	queryTextNull := true
	if r.QueryText != nil {
		queryTextStr = *r.QueryText
		queryTextNull = false
	}

	queryHashStr := ""
	queryHashNull := true
	if r.QueryHash != nil {
		queryHashStr = *r.QueryHash
		queryHashNull = false
	}

	changedCols, changedNull, err := marshalJSONField(r.ChangedColumns)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal changed_columns: %w", err)
	}
	rowBefore, beforeNull, err := marshalJSONField(r.RowBefore)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal row_before: %w", err)
	}
	rowAfter, afterNull, err := marshalJSONField(r.RowAfter)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal row_after: %w", err)
	}

	values := []string{
		strconv.FormatUint(r.EventID, 10),
		r.BinlogFile,
		strconv.FormatUint(r.StartPos, 10),
		strconv.FormatUint(r.EndPos, 10),
		r.EventTimestamp.UTC().Format(tsFormat),
		gtidStr,
		connIDStr,
		r.SchemaName,
		r.TableName,
		strconv.FormatUint(uint64(r.EventType), 10),
		r.PKValues,
		changedCols,
		rowBefore,
		rowAfter,
		strconv.FormatUint(uint64(r.SchemaVersion), 10),
		queryTextStr,
		queryHashStr,
	}

	nulls := []bool{
		false, false, false, false, false,
		gtidNull,
		connIDNull,
		false, false, false, false,
		changedNull,
		beforeNull,
		afterNull,
		false,
		queryTextNull,
		queryHashNull,
	}

	return values, nulls, nil
}

// marshalJSONField marshals v to JSON. Returns ("", true, nil) when v is nil.
func marshalJSONField(v any) (string, bool, error) {
	if v == nil {
		return "", true, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", true, err
	}
	return string(b), false, nil
}
