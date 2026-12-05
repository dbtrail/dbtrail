package consoleapp

import (
	"testing"
	"time"
)

// An interval the way the daemon keeps it (what --every takes: a whole number
// and m, h or d) in words, after "every". One it cannot read is shown as it is.
func TestEveryWords(t *testing.T) {
	for in, want := range map[string]string{
		"5m":   "5 minutes",
		"1m":   "minute",
		"90m":  "90 minutes",
		"1h":   "hour",
		"6h":   "6 hours",
		"24h":  "24 hours",
		"1d":   "day",
		"2d":   "2 days",
		" 5m ": "5 minutes",
		// Not that shape (a newer daemon's, or Go's): as it is.
		"":                      "",
		"m":                     "m",
		"0m":                    "0m",
		"-5m":                   "-5m",
		"1.5h":                  "1.5h",
		"5M":                    "5M",
		"5s":                    "5s",
		"1h30m":                 "1h30m",
		"5 m":                   "5 m",
		"weekly":                "weekly",
		"99999999999999999999m": "99999999999999999999m",
	} {
		if got := everyWords(in); got != want {
			t.Errorf("everyWords(%q) = %q, want %q", in, got, want)
		}
	}
}

// A duration in words, to the second, the largest unit first.
func TestSpanWords(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0:                              "0 seconds",
		400 * time.Millisecond:         "0 seconds",
		600 * time.Millisecond:         "1 second",
		45 * time.Second:               "45 seconds",
		time.Minute:                    "1 minute",
		5*time.Minute + time.Second:    "5 minutes and 1 second",
		2*time.Minute + 30*time.Second: "2 minutes and 30 seconds",
		time.Hour:                      "1 hour",
		6 * time.Hour:                  "6 hours",
		6*time.Hour + 10*time.Minute:   "6 hours and 10 minutes",
		time.Hour + 2*time.Minute + 3*time.Second: "1 hour, 2 minutes and 3 seconds",
		30 * time.Hour:    "30 hours",
		-90 * time.Second: "1 minute and 30 seconds",
	} {
		if got := spanWords(d); got != want {
			t.Errorf("spanWords(%s) = %q, want %q", d, got, want)
		}
	}
}
