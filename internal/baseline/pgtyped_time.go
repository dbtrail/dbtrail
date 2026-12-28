package baseline

import (
	"math"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// The times of a PostgreSQL source's snapshot file that it stores as their
// type (#3315): timestamp, timestamptz and time, each as microseconds in an
// INT64, as the engine that reads the file holds them.

// The microseconds a TIMESTAMP and a TIMESTAMPTZ hold for infinity and
// -infinity, as the engine that reads the file holds them. Every other
// value lies strictly between the two.
const (
	pgTimestampInfinity    = math.MaxInt64
	pgTimestampNegInfinity = -math.MaxInt64
)

const pgMicrosPerDay = 24 * 60 * 60 * 1_000_000

// pgTimestampMaxDays is the last day whose midnight the engine's TIMESTAMP
// holds (294247-01-10): the day after it would not fit in its microseconds.
const pgTimestampMaxDays = (math.MaxInt64 - 1) / pgMicrosPerDay

// pgLocalTimestamp is a TIMESTAMP of microseconds that is not adjusted to
// UTC, which the engine reads as a TIMESTAMP (parquet.Timestamp is always
// adjusted to UTC, a TIMESTAMPTZ to the engine).
type pgLocalTimestamp struct{ parquet.Type }

func (pgLocalTimestamp) LogicalType() *format.LogicalType {
	return &format.LogicalType{Value: &format.TimestampType{IsAdjustedToUTC: false, Unit: format.TimeUnit{Value: &format.MicroSeconds{}}}}
}

// isStringLogicalType reports whether a leaf's logical type is STRING (UTF8).
func isStringLogicalType(lt *format.LogicalType) bool {
	_, ok := lt.Value.(*format.StringType)
	return ok
}

func (pgLocalTimestamp) String() string { return "TIMESTAMP(isAdjustedToUTC=false,unit=MICROS)" }

// pgLocalTime is a TIME of microseconds that is not adjusted to UTC, which
// the engine reads as a TIME (adjusted, it reads a TIMETZ).
type pgLocalTime struct{ parquet.Type }

func (pgLocalTime) LogicalType() *format.LogicalType {
	return &format.LogicalType{Value: &format.TimeType{IsAdjustedToUTC: false, Unit: format.TimeUnit{Value: &format.MicroSeconds{}}}}
}

func (pgLocalTime) String() string { return "TIME(isAdjustedToUTC=false,unit=MICROS)" }

// pgClockMicros reads a time of day as PostgreSQL writes it: HH:MM:SS, two
// digits each, and a fraction of one to six digits that does not end in 0
// (PostgreSQL drops those), or none. 24:00:00, which PostgreSQL holds, is
// not taken: the copy does not read it (the views refuse it).
func pgClockMicros(raw string) (int64, bool) {
	if len(raw) < 8 || raw[2] != ':' || raw[5] != ':' {
		return 0, false
	}
	hh, mm, ss := raw[0:2], raw[3:5], raw[6:8]
	if !allDigits(hh) || !allDigits(mm) || !allDigits(ss) {
		return 0, false
	}
	h, _ := strconv.Atoi(hh)
	m, _ := strconv.Atoi(mm)
	sec, _ := strconv.Atoi(ss)
	if h > 23 || m > 59 || sec > 59 {
		return 0, false
	}
	var frac int64
	if rest := raw[8:]; rest != "" {
		digits, ok := strings.CutPrefix(rest, ".")
		if !ok || len(digits) == 0 || len(digits) > 6 || !allDigits(digits) || digits[len(digits)-1] == '0' {
			return 0, false
		}
		n, _ := strconv.Atoi(digits + strings.Repeat("0", 6-len(digits)))
		frac = int64(n)
	}
	return (int64(h)*3600+int64(m)*60+int64(sec))*1_000_000 + frac, true
}

// pgClockText is microseconds since midnight as PostgreSQL writes the time.
func pgClockText(us int64) string { return string(appendPGClock(nil, us)) }

// appendPGClock is pgClockText appended to b.
func appendPGClock(b []byte, us int64) []byte {
	sec, frac := us/1_000_000, us%1_000_000
	b = appendZeroPadded(b, sec/3600, 2)
	b = append(b, ':')
	b = appendZeroPadded(b, sec/60%60, 2)
	b = append(b, ':')
	b = appendZeroPadded(b, sec%60, 2)
	if frac != 0 {
		var f [6]byte
		for i := 5; i >= 0; i-- {
			f[i] = byte('0' + frac%10)
			frac /= 10
		}
		n := 6
		for f[n-1] == '0' {
			n--
		}
		b = append(b, '.')
		b = append(b, f[:n]...)
	}
	return b
}

// pgTimestampMicros reads a timestamp as PostgreSQL writes it under DateStyle
// ISO: a date as pgDateDays reads it, one blank, and a time of day as
// pgClockMicros reads it; or infinity and -infinity. A timestamp before the
// common era (" BC" after the time) is not taken, nor one past what the
// engine's TIMESTAMP holds (PostgreSQL goes on to the year 294276).
func pgTimestampMicros(raw string) (int64, bool) {
	switch raw {
	case "infinity":
		return pgTimestampInfinity, true
	case "-infinity":
		return pgTimestampNegInfinity, true
	}
	date, clock, ok := strings.Cut(raw, " ")
	if !ok || date == "infinity" || date == "-infinity" {
		return 0, false
	}
	days, ok := pgDateDays(date)
	if !ok || int64(days) > pgTimestampMaxDays {
		return 0, false
	}
	tod, ok := pgClockMicros(clock)
	if !ok {
		return 0, false
	}
	at := int64(days) * pgMicrosPerDay
	// The engine's last microsecond is one below infinity's.
	if at > 0 && tod > pgTimestampInfinity-1-at {
		return 0, false
	}
	us := at + tod
	var buf [40]byte
	if string(appendPGTimestamp(buf[:0], us)) != raw {
		return 0, false
	}
	return us, true
}

// pgTimestampText is microseconds since 1970-01-01 00:00:00 as PostgreSQL
// writes the timestamp under DateStyle ISO.
func pgTimestampText(us int64) string { return string(appendPGTimestamp(nil, us)) }

// appendPGTimestamp is pgTimestampText appended to b.
func appendPGTimestamp(b []byte, us int64) []byte {
	switch us {
	case pgTimestampInfinity:
		return append(b, "infinity"...)
	case pgTimestampNegInfinity:
		return append(b, "-infinity"...)
	}
	days := us / pgMicrosPerDay
	if us%pgMicrosPerDay < 0 {
		days--
	}
	b = appendPGDate(b, int32(days))
	b = append(b, ' ')
	return appendPGClock(b, us-days*pgMicrosPerDay)
}

// pgTimestamptzMicros reads a timestamptz as PostgreSQL writes it under
// TimeZone UTC (the setting a snapshot is written under): a timestamp as
// pgTimestampMicros reads it, then +00; or infinity and -infinity. An
// offset of any other zone or spelling is not taken.
func pgTimestamptzMicros(raw string) (int64, bool) {
	switch raw {
	case "infinity":
		return pgTimestampInfinity, true
	case "-infinity":
		return pgTimestampNegInfinity, true
	}
	local, ok := strings.CutSuffix(raw, "+00")
	if !ok || local == "infinity" || local == "-infinity" {
		return 0, false
	}
	return pgTimestampMicros(local)
}

// pgTimestamptzText is pgTimestampText with the offset of UTC.
func pgTimestamptzText(us int64) string {
	if us == pgTimestampInfinity || us == pgTimestampNegInfinity {
		return pgTimestampText(us)
	}
	return pgTimestampText(us) + "+00"
}
