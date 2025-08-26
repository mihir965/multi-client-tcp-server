#!/usr/bin/env bash
set -euo pipefail

SERVER_NAME="epoll"   # change to your binary name if different
HOST="127.0.0.1"
PORT=8080

# Helper: resolve PID
PID=$(pgrep -n "$SERVER_NAME" || true)
if [[ -z "$PID" ]]; then
  echo "[!] Could not find process named '$SERVER_NAME'. Start the server first."
  exit 1
fi
echo "[+] Found $SERVER_NAME running as PID $PID"

# Helper: count FDs
fd_count() {
  ls "/proc/$PID/fd" | wc -l
}

# ---- Test 1: Baseline FD count ----
echo "[TEST 1] Baseline FD count"
BASE=$(fd_count)
echo " baseline FD count = $BASE"

# ---- Test 2: Fragmentation ----
echo "[TEST 2] Fragmentation"
python3 - <<'PY'
import socket, time
s = socket.create_connection(("127.0.0.1", 8080))
try: s.recv(1)
except: pass
msg = "^hello fragmented world$"
for ch in msg:
    s.send(ch.encode())
    time.sleep(0.01)
s.shutdown(socket.SHUT_WR)
s.close()
PY
sleep 1
echo " fragmentation test done."

# ---- Test 3: Reconnect storm ----
echo "[TEST 3] Reconnect storm"
for i in $(seq 1 200); do
  if nc -h 2>&1 | grep -q -- '-q '; then
    ( printf '^hi$' | nc -q 0 $HOST $PORT >/dev/null 2>&1 ) &
  else
    ( printf '^hi$' | nc -N   $HOST $PORT >/dev/null 2>&1 ) &
  fi
done; wait
sleep 1
AFTER=$(fd_count)
echo " fd count after storm = $AFTER (delta $((AFTER-BASE)))"

# ---- Test 4: Slow consumer ----
echo "[TEST 4] Slow consumer"
python3 - <<'PY'
import socket, time
s = socket.create_connection(("127.0.0.1", 8080))
try: s.recv(1)
except: pass
# Send one message and then stall
s.send(b"^slow$") 
time.sleep(5)
s.close()
PY
echo " slow consumer test done."

# ---- Test 5: Oversized message ----
echo "[TEST 5] Oversized message"
python3 - <<'PY'
import socket
s = socket.create_connection(("127.0.0.1", 8080))
try: s.recv(1)
except: pass
msg = "^" + ("x"*5000) + "$"   # too long
s.send(msg.encode())
s.close()
PY
echo " oversized message test done."

# ---- Wrap up ----
echo
echo "[*] Tests finished."
echo "    Use Ctrl+C in the server terminal to dump metrics."
echo "    connections_current should return ~baseline ($BASE)."
