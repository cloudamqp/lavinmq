# TCP proxy adding a fixed one-way delay to each direction, preserving order.
# delayproxy.py listen_host listen_port target_host target_port delay_ms
import asyncio, sys, time
LH, LP, TH, TP, MS = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
DELAY = MS / 1000.0

async def pipe(reader, writer):
    q = asyncio.Queue()
    async def rd():
        try:
            while True:
                data = await reader.read(65536)
                await q.put((time.monotonic() + DELAY, data))
                if not data:
                    return
        except Exception:
            await q.put((time.monotonic() + DELAY, b""))
    async def wr():
        try:
            while True:
                t, data = await q.get()
                d = t - time.monotonic()
                if d > 0:
                    await asyncio.sleep(d)
                if not data:
                    writer.close()
                    return
                writer.write(data)
                await writer.drain()
        except Exception:
            writer.close()
    await asyncio.gather(rd(), wr())

async def handle(cr, cw):
    try:
        tr, tw = await asyncio.open_connection(TH, TP)
    except Exception:
        cw.close(); return
    await asyncio.gather(pipe(cr, tw), pipe(tr, cw))

async def main():
    srv = await asyncio.start_server(handle, LH, LP)
    async with srv:
        await srv.serve_forever()

asyncio.run(main())
