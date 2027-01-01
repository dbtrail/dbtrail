package mydumperlock

import (
	"bytes"
	"errors"
	"testing"
)

// mydumper 1.0.3-1's own output with --verbose 3, stopped by SIGTERM. It
// exited with 0.
const cutShortLog = "** Message: 18:03:44.332: MyDumper backup version: 1.0.3-1\n" +
	"\n** (mydumper:15483): WARNING **: 18:03:44.333: Using --trx-tables options\n" +
	"** Message: 18:03:44.921: Thread 4: `rep`.`t` [ 48% ] | Tables: 2/2\n" +
	"** Message: 18:03:44.945: Shutting down gracefully\n" +
	"** Message: 18:03:44.963: Thread 1: Job has been cacelled\n" +
	"** Message: 18:03:45.149: Finished dump at: 2027-01-01 18:03:45\n"

func TestLog_3971(t *testing.T) {
	const passed = "\n** (mydumper:15483): WARNING **: 18:03:44.333: Using --trx-tables options\n"
	for name, tc := range map[string]struct {
		in, out     string
		cut, silent bool
	}{
		"stopped by a signal": {in: cutShortLog, out: passed, cut: true},
		"only the worker's line": {
			in: "** Message: 18:03:44.963: Thread 1: Job has been cacelled\n", cut: true},
		"with the program's name": {
			in: "** (mydumper:12): Message: 18:03:44.963: Shutting down gracefully\n", cut: true},
		"no newline at the end": {
			in: "** Message: 18:03:44.963: Shutting down gracefully", cut: true},
		"whole": {
			in: "** Message: 18:03:44.921: Thread 4: Shutting down\n** Message: 18:03:45.149: Finished dump at: x\n"},
		// A name of the user's data in a warning is not mydumper's word.
		"the text in a warning": {
			in:  "** (mydumper:1): WARNING **: 18:03:44.333: table Shutting down gracefully\n",
			out: "** (mydumper:1): WARNING **: 18:03:44.333: table Shutting down gracefully\n", silent: true},
		"nothing": {silent: true},
	} {
		t.Run(name, func(t *testing.T) {
			// Whole, and a byte at a time: a pipe cuts lines anywhere.
			for _, step := range []int{len(tc.in) + 1, 1} {
				var out bytes.Buffer
				l := NewLog(&out)
				for in := []byte(tc.in); len(in) > 0; {
					n := min(step, len(in))
					if w, err := l.Write(in[:n]); w != n || err != nil {
						t.Fatalf("Write = %d, %v", w, err)
					}
					in = in[n:]
				}
				if err := l.Err(); errors.Is(err, ErrCutShort) != tc.cut {
					t.Errorf("step %d: Err = %v, want cut short %v", step, err, tc.cut)
				}
				if out.String() != tc.out {
					t.Errorf("step %d: passed on %q, want %q", step, out.String(), tc.out)
				}
				if l.Silent() != tc.silent {
					t.Errorf("step %d: Silent = %v, want %v", step, l.Silent(), tc.silent)
				}
			}
		})
	}
}
