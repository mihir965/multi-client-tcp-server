#!/usr/bin/env bash
set -euo pipefail

# ----- Paths (relative to benchmarks/) -----
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT_DIR/build/epoll"          # adjust if your binary name differs
LOADGEN="$ROOT_DIR/benchmarks/loadgen.py"

RUN_DIR="$ROOT_DIR/benchmarks/run_$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN_DIR"

# ----- Preflight checks -----
if [[ ! -x "$BIN" ]]; then
  echo "ERROR: server binary not found at $BIN"
  echo "Build it first with: cmake -B build && cmake --build build"
  exit 1
fi
if [[ ! -f "$LOADGEN" ]]; then
  echo "ERROR: loadgen not found at $LOADGEN"
  exit 1
fi

ulimit -n 65535 || true

SERVER_PID=""
cleanup() {
  if [[ -n "${SERVER_PID}" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "[*] Shutting down server..."
    kill -INT "$SERVER_PID" || true
    wait "$SERVER_PID" || true
  fi
}
trap cleanup EXIT

# ----- Start server -----
echo "[*] Starting server..."
"$BIN" 2>"$RUN_DIR/server.log" &
SERVER_PID=$!
echo "[*] Server PID=$SERVER_PID"

# ----- Wait for /metrics to be ready -----
echo "[*] Waiting for /metrics ..."
for i in {1..50}; do
  if curl -fsS http://127.0.0.1:9102/metrics >/dev/null; then
    echo "[*] /metrics is up"
    break
  fi
  sleep 0.2
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "ERROR: server exited early; check $RUN_DIR/server.log"
    exit 1
  fi
done

scrape() {
  {
    echo; echo "# $(date)"
    ok=0
    for t in {1..10}; do
      if curl -fsS http://127.0.0.1:9102/metrics; then ok=1; break; fi
      sleep 0.1
    done
    [[ $ok -eq 1 ]] || echo "METRICS_FETCH_FAILED"
  } | tee -a "$RUN_DIR/metrics.txt" >/dev/null
}

# ----- Tests -----
echo "[*] Baseline scrape"
scrape

echo "[*] Test A: Throughput (10 pubs x 50 rps, 10 subs, 30s)"
python3 "$LOADGEN" --publishers 10 --rate 50 --subscribers 10 --duration 30 | tee "$RUN_DIR/testA.txt"
scrape

echo "[*] Test B: Scale up publishers (50 pubs x 20 rps, 10 subs, 30s)"
python3 "$LOADGEN" --publishers 50 --rate 20 --subscribers 10 --duration 30 | tee "$RUN_DIR/testB.txt"
scrape

echo "[*] Test C: Many idle subscribers (0 pubs, 1000 subs, 30s)"
python3 "$LOADGEN" --publishers 0 --rate 0 --subscribers 1000 --duration 30 | tee "$RUN_DIR/testC.txt"
scrape

echo "[*] Test D: Latency at moderate load (20 pubs x 10 rps, 50 subs, 60s)"
python3 "$LOADGEN" --publishers 20 --rate 10 --subscribers 50 --duration 60 | tee "$RUN_DIR/testD.txt"
scrape

echo "[*] Finished. Artifacts saved in $RUN_DIR"
