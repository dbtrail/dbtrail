#!/usr/bin/env python3
# appstats.py: seconds per round of the application, per phase (one log per phase), and inside/outside the export runs of the loop.
# Run in /root/l2 on the client; the export windows are passed as HH:MM:SS-HH:MM:SS arguments (UTC, start-end of each run).
import sys, glob, os

def rounds(f):
    return [(l.split()[0], float(l.split()[2])) for l in open(f) if " round " in l]

def stat(v):
    s = sorted(v)
    return "rounds %4d  min %.2f  median %.2f  p95 %.2f  max %.2f" % (len(s), s[0], s[len(s) // 2], s[int(len(s) * 0.95)], s[-1]) if s else "no rounds"

for f in sorted(glob.glob("logs/app_*.log"), key=os.path.getmtime):
    r = rounds(f)
    print("%-24s %s   (%s to %s UTC)" % (os.path.basename(f), stat([x for _, x in r]), r[0][0] if r else "", r[-1][0] if r else ""))
wins = [a.split("-") for a in sys.argv[1:]]
if wins:
    r = rounds("logs/app_regime.log")
    # a round is "during an export" when it ended inside a run or up to one round (3 s) after its start
    inside = [x for t, x in r if any(a <= t <= b for a, b in wins)]
    outside = [x for t, x in r if not any(a <= t <= b for a, b in wins)]
    print("app_regime, rounds that ended during an export run: %s  -> %s" % (stat(inside), " ".join("%.2f" % x for x in inside)))
    print("app_regime, all other rounds:                        %s" % stat(outside))
