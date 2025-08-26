import argparse
import socket
import sys
import time


def main():
    ap = argparse.ArgumentParser(
        description="Send an oversized framed message to trigger server drop")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--size", type=int, default=5000,
                    help="payload size in bytes (inside ^...$)")
    ap.add_argument("--read_ack", action="store_true",
                    help="attempt to read initial '*' ack")
    args = ap.parse_args()

    payload = b"x"*args.size
    msg = b"^"+payload+b"$"

    s = socket.create_connection((args.host, args.port), timeout=3)
    s.settimeout(1.0)

    if args.read_ack:
        try:
            s.recv(1)
            print("[client] consumed initial ack '*'")
        except Exception:
            print("[client] no ack read (ok)")

    print(f"[client] sending {len(msg)} bytes framed (^...$)")
    total = 0
    while total < len(msg):
        n = s.send(msg[total:total+4096])
        if n == 0:
            print("[client] send returned 0 (peer closed?)")
            break
        total += n

    print("[client] send done; trying to read (server may drop)")
    try:
        data = s.recv(1024)
        if data:
            print(f"[client] got {
                  len(data)} bytes (unexpected): {data[:60]!r}")
        else:
            print("[client] recv returned 0 (server closed)")
    except Exception as e:
        print(f"[client] recv error (likely drop): {e}")

    s.close()
    print("[client] closed")


if __name__ == "__main__":
    main()
