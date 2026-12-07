#!/usr/bin/env python3
"""Consume everything from QUEUE and diff against confirmed ids files.
Usage: drain.py host queue confirmed_file... ; prints JSON summary"""
import pika, sys, json, collections
host, queue, files = sys.argv[1], sys.argv[2], sys.argv[3:]
conn = pika.BlockingConnection(pika.ConnectionParameters(host=host, socket_timeout=10))
ch = conn.channel()
cnt = collections.Counter()
while True:
    m, props, body = ch.basic_get(queue, auto_ack=True)
    if m is None: break
    cnt[int(body.split(b" ", 1)[0])] += 1
conn.close()
confirmed = set()
for f in files:
    for line in open(f):
        if line.strip(): confirmed.add(int(line.split()[0]))
lost = sorted(confirmed - set(cnt))
dups = {k: v for k, v in cnt.items() if v > 1}
print(json.dumps({"confirmed": len(confirmed), "consumed_unique": len(cnt), "consumed_total": sum(cnt.values()),
                  "lost": len(lost), "lost_sample": lost[:20], "duplicates": len(dups),
                  "unconfirmed_extra": len(set(cnt) - confirmed)}))
