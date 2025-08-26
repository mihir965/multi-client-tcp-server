#!/usr/bin/env python3
import argparse
import asyncio
import statistics
import time
import os
import signal

# Framing: ^<timestamp_ns>$


def framed_now():
    return b"^" + str(time.time_ns()).encode() + b"$"


async def open_conn(host, port):
    r, w = await asyncio.open_connection(host, port)
    try:
        await asyncio.wait_for(r.readexactly(1), timeout=1.0)  # initial '*'
    except Exception:
        pass
    return r, w


class Publisher:
    def __init__(self, host, port, rps, duration, name):
        self.host, self.port = host, port
        self.rps = rps
        self.period = 1.0 / rps if rps > 0 else 0.0
        self.duration = duration
        self.name = name
        self.sent = 0
        self.errors = 0

    async def run(self):
        r, w = await open_conn(self.host, self.port)
        start = asyncio.get_event_loop().time()
        next_t = start
        try:
            while True:
                now = asyncio.get_event_loop().time()
                if now - start >= self.duration:
                    break
                if self.rps > 0 and now < next_t:
                    await asyncio.sleep(next_t - now)
                # send one message
                msg = framed_now()
                try:
                    w.write(msg)
                    await w.drain()
                    self.sent += 1
                except Exception:
                    self.errors += 1
                    break
                # publishers do not receive their own broadcast
                if self.rps > 0:
                    next_t += self.period
        finally:
            try:
                w.close()
                await w.wait_closed()
            except Exception:
                pass


class Subscriber:
    def __init__(self, host, port, duration, name, warmup_s=2.0, max_samples=200000):
        self.host, self.port = host, port
        self.duration = duration
        self.name = name
        self.warmup_s = warmup_s
        self.max_samples = max_samples
        self.samples_ms = []
        self.received = 0
        self.errors = 0

    async def run(self):
        r, w = await open_conn(self.host, self.port)
        start = asyncio.get_event_loop().time()
        buf = b""
        try:
            while True:
                if asyncio.get_event_loop().time() - start >= self.duration:
                    break
                try:
                    chunk = await asyncio.wait_for(r.read(8192), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                if not chunk:
                    break
                buf += chunk
                while True:
                    nl = buf.find(b"\n")
                    if nl == -1:
                        break
                    line, buf = buf[:nl], buf[nl+1:]
                    self.received += 1
                    # line is supposed to be the timestamp string (ns)
                    try:
                        sent_ns = int(line.decode())
                        if asyncio.get_event_loop().time() - start >= self.warmup_s:
                            lat_ms = (time.time_ns() - sent_ns) / 1e6
                            if len(self.samples_ms) < self.max_samples:
                                self.samples_ms.append(lat_ms)
                    except Exception:
                        # ignore non-timestamp lines
                        pass
        except Exception:
            self.errors += 1
        finally:
            try:
                w.close()
                await w.wait_closed()
            except Exception:
                pass


def quantiles_ms(a):
    if not a:
        return {}
    s = sorted(a)

    def q(p):
        idx = max(0, min(len(s)-1, int(p*(len(s)-1))))
        return s[idx]
    return {
        "p50": q(0.50),
        "p90": q(0.90),
        "p95": q(0.95),
        "p99": q(0.99),
        "p999": q(0.999),
        "avg": (sum(s)/len(s))
    }


async def main_async(args):
    # Spawn publishers and subscribers
    pubs = [Publisher(args.host, args.port, args.rate, args.duration, f"pub{
                      i}") for i in range(args.publishers)]
    subs = [Subscriber(args.host, args.port, args.duration, f"sub{
                       i}", warmup_s=args.warmup) for i in range(args.subscribers)]

    tasks = [asyncio.create_task(p.run()) for p in pubs] + \
        [asyncio.create_task(s.run()) for s in subs]

    # Graceful shutdown on SIGINT
    stop = asyncio.Event()

    def _sig(*_):
        stop.set()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            asyncio.get_event_loop().add_signal_handler(sig, _sig)
        except NotImplementedError:
            pass

    waiter = asyncio.create_task(stop.wait())
    done, pending = await asyncio.wait(tasks + [waiter], return_when=asyncio.FIRST_COMPLETED)

    if waiter in done:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    # Aggregate
    total_sent = sum(p.sent for p in pubs)
    total_pub_err = sum(p.errors for p in pubs)
    total_recv = sum(s.received for s in subs)
    total_sub_err = sum(s.errors for s in subs)
    all_samples = []
    for s in subs:
        all_samples.extend(s.samples_ms)
    qs = quantiles_ms(all_samples)

    elapsed = args.duration
    print("=== loadgen summary ===")
    print(f"publishers={args.publishers} subscribers={
          args.subscribers} rate_per_pub={args.rate} rps duration={args.duration}s")
    print(f"sent_total={total_sent}  (~{total_sent /
          elapsed:.1f} msg/s)  pub_errors={total_pub_err}")
    print(f"recv_total={total_recv}  sub_errors={total_sub_err}")
    if all_samples:
        print(f"latency_ms n={len(all_samples)} p50={qs['p50']:.3f} p95={
              qs['p95']:.3f} p99={qs['p99']:.3f} avg={qs['avg']:.3f}")
    else:
        print("latency_ms n=0 (no timestamp lines received)")


def parse_args():
    ap = argparse.ArgumentParser(
        description="Async TCP load generator for framed ^<ts_ns>$ protocol.")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--publishers", type=int, default=10,
                    help="number of publisher clients")
    ap.add_argument("--subscribers", type=int, default=10,
                    help="number of subscriber clients")
    ap.add_argument("--rate", type=int, default=10,
                    help="messages per second per publisher")
    ap.add_argument("--duration", type=int, default=30,
                    help="test duration seconds")
    ap.add_argument("--warmup", type=float, default=2.0,
                    help="seconds to ignore at start when computing latency")
    return ap.parse_args()


def main():
    args = parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
