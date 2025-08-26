# tests/slow_consumer.py
import argparse
import socket
import time
import sys
import threading


def stall_reader(sock, read_every_ms, read_chunk):
    sock.settimeout(1.0)
    buf = b""
    while True:
        try:
            if read_every_ms <= 0:
                # No reads at all: pure stall to trigger backpressure
                time.sleep(10)
            else:
                # Slow read: only occasionally read a small chunk
                time.sleep(read_every_ms / 1000.0)
                data = sock.recv(read_chunk)
                if not data:
                    print("[slow] EOF from server (likely dropped)")
                    return
                buf += data
                # Keep buffer from growing unbounded for printing
                if len(buf) > 4096:
                    buf = buf[-4096:]
                print(f"[slow] read {len(data)} bytes; buf_tail={buf[-32:]!r}")
        except socket.timeout:
            continue
        except Exception as e:
            print(f"[slow] recv error: {e}")
            return


def main():
    ap = argparse.ArgumentParser(
        description="Slow consumer to exercise server backpressure.")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--read-every-ms", type=int, default=1000,
                    help="interval between reads; 0 = do not read at all (hard stall)")
    ap.add_argument("--read-chunk", type=int, default=32,
                    help="bytes to read each time")
    ap.add_argument("--send-first", action="store_true",
                    help="send a small '^msg$' first before stalling")
    ap.add_argument("--duration", type=int, default=20,
                    help="seconds to run before exit")
    ap.add_argument("--read-ack", action="store_true",
                    help="attempt to read initial '*' ack")
    args = ap.parse_args()

    s = socket.create_connection((args.host, args.port), timeout=3)

    if args.read_ack:
        s.settimeout(1.0)
        try:
            s.recv(1)
            print("[slow] consumed initial ack '*'")
        except Exception:
            print("[slow] no ack read (ok)")

    if args.send_first:
        msg = b"^slow$"
        print(f"[slow] sending initial {msg!r}")
        s.sendall(msg)

    print(f"[slow] starting; read_every_ms={args.read_every_ms}, read_chunk={
          args.read_chunk}, duration={args.duration}s")
    t = threading.Thread(target=stall_reader, args=(
        s, args.read_every_ms, args.read_chunk), daemon=True)
    t.start()

    time.sleep(args.duration)
    try:
        s.shutdown(socket.SHUT_RDWR)
    except Exception:
        pass
    s.close()
    print("[slow] done/closed")


if __name__ == "__main__":
    main()
