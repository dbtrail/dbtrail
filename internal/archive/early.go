package archive

import (
	"fmt"
	"path/filepath"
	"regexp"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

// EarlyDir is the folder, beside the bintrail_id=... folders of an archive
// destination, that holds the early copies (#3748): one Parquet file per
// hour that is still in the index, written soon after the hour closes.
//
// An early copy is not an archive. The hour it copies is still served by the
// index, so no reader may open it: a query that did would read every recent
// hour twice, once from MySQL and once from S3. Its path is therefore one
// that ParseArchivePath refuses and that no archive glob reaches (those
// start at a bintrail_id=... folder). Only rotation writes it, and only
// restore-index reads it.
const EarlyDir = "early"

// earlyPathRe matches the path of an early copy:
// early/source=<id>/date=YYYY-MM-DD/hour=HH/events.parquet
var earlyPathRe = regexp.MustCompile(
	`(?:^|/)` + EarlyDir + `/source=([^/]+)/date=(\d{4}-\d{2}-\d{2})/hour=(0[0-9]|1[0-9]|2[0-3])/[^/]+\.parquet$`,
)

// EarlyPath is where the early copy of a partition is staged under an
// archive directory. The same relative path is its key under the S3 prefix.
func EarlyPath(archiveDir, bintrailID, partitionName string) (string, error) {
	d, ok := indexer.PartitionDate(partitionName)
	if !ok {
		return "", fmt.Errorf("cannot parse partition date from %q", partitionName)
	}
	return filepath.Join(
		archiveDir,
		EarlyDir,
		"source="+bintrailID,
		"date="+d.UTC().Format("2006-01-02"),
		fmt.Sprintf("hour=%02d", d.UTC().Hour()),
		"events.parquet",
	), nil
}

// ParseEarlyPath is the inverse of EarlyPath: the source id and the
// partition name of an early copy, or empty strings for any other path.
func ParseEarlyPath(path string) (bintrailID, partName string) {
	m := earlyPathRe.FindStringSubmatch(filepath.ToSlash(path))
	if m == nil {
		return "", ""
	}
	t, err := time.Parse("2006-01-02", m[2])
	if err != nil {
		return "", ""
	}
	h := 0
	fmt.Sscanf(m[3], "%d", &h)
	return m[1], indexer.PartitionName(t.Add(time.Duration(h) * time.Hour))
}
