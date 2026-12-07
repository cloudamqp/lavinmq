#!/usr/bin/env python3
"""Longest gap between consecutive confirms in a pub.py OUT file (downtime)."""
import sys
ts = sorted(float(l.split()[1]) for f in sys.argv[1:] for l in open(f) if l.strip())
g = max(((b - a), a) for a, b in zip(ts, ts[1:])) if len(ts) > 1 else (0, 0)
print(f"confirms={len(ts)} max_gap={g[0]:.2f}s at={g[1]:.3f}")
