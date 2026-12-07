# Mimics Raft::Storage#save (write tmp, fsync, rename, fsync dir) every 100ms for N seconds;
# prints latency percentiles. Usage: fsync_probe.py <dir> <seconds>
import os, sys, time
d, secs = sys.argv[1], float(sys.argv[2])
os.makedirs(d, exist_ok=True)
lat = []
end = time.time() + secs
while time.time() < end:
    t = time.monotonic()
    tmp = os.path.join(d, ".probe.tmp")
    with open(tmp, "wb") as f:
        f.write(os.urandom(200)); f.flush(); os.fsync(f.fileno())
    os.rename(tmp, os.path.join(d, ".probe"))
    fd = os.open(d, os.O_RDONLY); os.fsync(fd); os.close(fd)
    lat.append(time.monotonic() - t)
    time.sleep(0.1)
lat.sort()
p = lambda q: lat[min(len(lat) - 1, int(q * len(lat)))] * 1000
print(f"n={len(lat)} p50={p(.5):.1f}ms p90={p(.9):.1f}ms p99={p(.99):.1f}ms max={lat[-1]*1000:.1f}ms")
