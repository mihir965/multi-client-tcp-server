# Concurrent TCP Chat Server

A high-performance, event-driven TCP chat server implemented in C using **epoll**.  
The server demonstrates non-blocking I/O, backpressure handling, observability with Prometheus-style metrics, and containerization with Docker.

---

## Features
- **Epoll-based concurrency** for handling thousands of simultaneous clients efficiently.
- **Non-blocking I/O** with partial send/recv handling.
- **Backpressure policy**: drops slow/oversized consumers to keep the system stable.
- **Structured logging** (`log_kv`) with configurable log levels (error, warn, info, debug).
- **Metrics endpoint** on port `9102` exposing Prometheus-compatible metrics:
  - `connections_current`, `connections_total`
  - `bytes_in_total`, `bytes_out_total`
  - `messages_total`, `dropped_clients_total`
- **Benchmarking support** with Python load generator (`benchmarks/loadgen.py`) and runner script (`benchmarks/run_all.sh`).
- **Dockerized runtime** for easy deployment.

---

## Build & Run

### Local
```bash
# build
cc -O2 -pipe -pthread -Wall -Wextra -o epoll server_epoll.c

# run
./epoll
