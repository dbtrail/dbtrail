package baseline

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// generalDatetimeMicros is parseDatetimeToMicros as it was before the short
// path: what every text must still give.
func generalDatetimeMicros(s string) (int64, error) {
	layout := "2006-01-02 15:04:05"
	t, err := time.ParseInLocation(layout, s, time.UTC)
	if err != nil {
		return 0, err
	}
	return t.UnixMicro(), nil
}

func TestPlainDatetimeMicros_sameAsTheGeneralParser(t *testing.T) {
	texts := []string{
		"2026-12-26 18:25:50", "1970-01-01 00:00:00", "1969-12-31 23:59:59", "0001-01-01 00:00:00",
		"9999-12-31 23:59:59", "2024-02-29 12:00:00", "2023-02-29 12:00:00", "2026-04-31 00:00:00",
		"2026-13-01 00:00:00", "2026-00-10 00:00:00", "2026-01-00 00:00:00", "2026-01-32 00:00:00",
		"2026-01-01 24:00:00", "2026-01-01 23:60:00", "2026-01-01 23:59:60", "0000-01-01 00:00:00",
		"2026-01-01T00:00:00", "2026/01/01 00:00:00", "2026-01-01 00.00.00", "2026-1-01 00:00:000",
		"+026-01-01 00:00:00", "2026-01-01 -1:00:00", "2026-01-01 0a:00:00", "2026-01-01 00:00:0 ",
		"2026-01-01 00:00:00.5", "2026-01-01 00:00", "2026-01-01", "", "                   ",
		"２０２６-01-01 00:00:00", "1000-01-01 00:00:00", "1582-10-10 00:00:00", "1900-02-29 00:00:00",
	}
	rng := rand.New(rand.NewSource(3852))
	for range 20000 {
		// Around valid, with out-of-range fields mixed in.
		texts = append(texts, fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d",
			rng.Intn(10000), rng.Intn(14), rng.Intn(33), rng.Intn(26), rng.Intn(62), rng.Intn(62)))
	}
	short := 0
	for _, s := range texts {
		want, wantErr := generalDatetimeMicros(s)
		got, ok := plainDatetimeMicros(s)
		if ok {
			short++
			if wantErr != nil || got != want {
				t.Fatalf("%q: the short path gives %d, the general parser %d, %v", s, got, want, wantErr)
			}
		}
		// What the conversion sees is the same either way.
		all, allErr := parseDatetimeToMicros(s)
		if (allErr != nil) != (wantErr != nil) || (allErr == nil && all != want) {
			t.Fatalf("%q: parseDatetimeToMicros gives %d, %v; before it gave %d, %v", s, all, allErr, want, wantErr)
		}
		// Every text the general parser takes in this form goes the short way.
		if wantErr == nil && len(s) == 19 && !ok {
			t.Fatalf("%q is valid and was not read by the short path", s)
		}
	}
	if short < 1000 {
		t.Fatalf("only %d texts took the short path", short)
	}
}

func TestParseDatetimeToMicros_fractionStillParsed(t *testing.T) {
	got, err := parseDatetimeToMicros("2026-12-26 18:25:50.123456")
	want := time.Date(2026, 12, 26, 18, 25, 50, 123456000, time.UTC).UnixMicro()
	if err != nil || got != want {
		t.Fatalf("got %d, %v; want %d", got, err, want)
	}
}
