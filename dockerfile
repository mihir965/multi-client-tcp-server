# --- build stage ---
FROM debian:stable-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app
# Copy only the sources you need to build
COPY ./server_epoll.c ./epoll.c

# Compile with sane flags (no debug, warnings on, pthread)
RUN cc -O2 -DNDEBUG -pipe -pthread -Wall -Wextra -o epoll epoll.c && \
    strip /app/epoll

# --- runtime stage ---
FROM debian:stable-slim
WORKDIR /app

# Copy the compiled binary from the build stage
COPY --from=build /app/epoll /usr/local/bin/epoll

# Non-root user
RUN useradd -r -u 10001 -g nogroup -s /usr/sbin/nologin appuser
USER appuser

# Expose chat port and /metrics port
EXPOSE 8080/tcp 9102/tcp

# Optional: future-proof; your code doesn't read this yet
ENV LOG_LEVEL=1

ENTRYPOINT ["/usr/local/bin/epoll"]
