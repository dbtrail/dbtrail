package consoleapp

import (
	"strconv"
	"strings"
	"time"
)

// Durations a person reads are said in words ("every 5 minutes"), not in Go's
// or the flags' notation ("every 5m", "6h0m0s"). What a person types back, a
// flag's value in a suggested command, keeps the notation.

// everyWords is an interval as the daemon keeps it (the shape --every takes,
// read by cliutil.ParseInterval: a whole number and m, h or d) in words for
// "every ...": "5 minutes", "hour", "2 days". It keeps the unit it was given,
// so 90m stays 90 minutes. One of another shape (a newer daemon's) is shown
// as it is.
func everyWords(every string) string {
	every = strings.TrimSpace(every)
	if len(every) < 2 {
		return every
	}
	n, err := strconv.Atoi(every[:len(every)-1])
	if err != nil || n <= 0 || strings.ContainsAny(every[:len(every)-1], "+-") {
		return every
	}
	unit := map[byte]string{'m': "minute", 'h': "hour", 'd': "day"}[every[len(every)-1]]
	switch {
	case unit == "":
		return every
	case n == 1:
		return unit
	}
	return plural(n, unit)
}

// spanWords is a duration in words, to the second, the largest unit first:
// "45 seconds", "6 hours and 10 minutes", "1 hour, 2 minutes and 3 seconds".
// Hours are not turned into days. A negative one is said as its size.
func spanWords(d time.Duration) string {
	if d < 0 {
		d = -d
	}
	s := int(d.Round(time.Second) / time.Second)
	var parts []string
	for _, u := range []struct {
		size int
		name string
	}{{3600, "hour"}, {60, "minute"}, {1, "second"}} {
		if n := s / u.size; n > 0 {
			parts = append(parts, plural(n, u.name))
			s -= n * u.size
		}
	}
	switch len(parts) {
	case 0:
		return "0 seconds"
	case 1:
		return parts[0]
	}
	return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
}
