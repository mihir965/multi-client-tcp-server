// server.c
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define PORT "8080"
#define INBUF_CAP 4096
#define OUTBUF_CAP 65536
#define IDLE_TIMEOUT_MS 120000 // 2 minutes

typedef struct {
  int fd;
  char inbuf[INBUF_CAP];
  size_t in_len;
  char outbuf[OUTBUF_CAP];
  size_t out_len;
  uint64_t last_active_ms;
  int in_use;
} client_t;

/* --------------------- utils ---------------------- */

static uint64_t now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)(ts.tv_nsec / 1000000ull);
}

static int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1)
    return -1;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/*
 * Convert socket to IP address string.
 * addr: struct sockaddr_in or struct sockaddr_in6
 */
static const char *inet_ntop2(void *addr, char *buf, size_t size) {
  struct sockaddr_storage *sas = addr;
  if (sas->ss_family == AF_INET) {
    struct sockaddr_in *sa4 = (struct sockaddr_in *)addr;
    return inet_ntop(AF_INET, &sa4->sin_addr, buf, (socklen_t)size);
  } else if (sas->ss_family == AF_INET6) {
    struct sockaddr_in6 *sa6 = (struct sockaddr_in6 *)addr;
    return inet_ntop(AF_INET6, &sa6->sin6_addr, buf, (socklen_t)size);
  }
  return NULL;
}

/* --------------------- listener ---------------------- */

static int get_listener_socket(void) {
  int listener = -1;
  int yes = 1;
  int rv;

  struct addrinfo hints, *ai, *p;
  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET; // change to AF_UNSPEC for v4+v6
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if ((rv = getaddrinfo(NULL, PORT, &hints, &ai)) != 0) {
    fprintf(stderr, "pollserver: %s\n", gai_strerror(rv));
    return -1;
  }

  for (p = ai; p != NULL; p = p->ai_next) {
    listener = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (listener < 0)
      continue;

    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    if (bind(listener, p->ai_addr, p->ai_addrlen) < 0) {
      close(listener);
      listener = -1;
      continue;
    }
    break;
  }

  if (p == NULL) {
    freeaddrinfo(ai);
    return -1;
  }

  freeaddrinfo(ai);

  if (listen(listener, 128) == -1) {
    close(listener);
    return -1;
  }

  return listener;
}

/* --------------------- core state mgmt ---------------------- */

static void ensure_capacity(struct pollfd **pfds, client_t **clients,
                            int *fd_size, int fd_count) {
  if (fd_count < *fd_size)
    return;
  int new_size = (*fd_size) * 2;
  struct pollfd *np = realloc(*pfds, sizeof(**pfds) * new_size);
  if (!np) {
    perror("realloc pfds");
    exit(1);
  }
  *pfds = np;

  client_t *nc = realloc(*clients, sizeof(**clients) * new_size);
  if (!nc) {
    perror("realloc clients");
    exit(1);
  }
  *clients = nc;

  *fd_size = new_size;
}

static void add_fd(struct pollfd **pfds, client_t **clients, int *fd_count,
                   int *fd_size, int fd) {
  ensure_capacity(pfds, clients, fd_size, *fd_count);
  (*pfds)[*fd_count].fd = fd;
  (*pfds)[*fd_count].events = POLLIN; // default: read interest
  (*pfds)[*fd_count].revents = 0;

  (*clients)[*fd_count].fd = fd;
  (*clients)[*fd_count].in_len = 0;
  (*clients)[*fd_count].out_len = 0;
  (*clients)[*fd_count].last_active_ms = now_ms();
  (*clients)[*fd_count].in_use = 1;

  (*fd_count)++;
}

static void swap_pop_remove(struct pollfd *pfds, client_t *clients,
                            int *fd_count, int idx) {
  int last = *fd_count - 1;
  if (idx != last) {
    pfds[idx] = pfds[last];
    clients[idx] = clients[last];
  }
  (*fd_count)--;
}

static void disconnect_idx(struct pollfd *pfds, client_t *clients,
                           int *fd_count, int *idx_ptr) {
  int idx = *idx_ptr;
  int fd = pfds[idx].fd;
  if (fd >= 0)
    close(fd);
  clients[idx].in_use = 0;
  swap_pop_remove(pfds, clients, fd_count, idx);
  // Adjust current iterator if we removed current slot
  (*idx_ptr)--;
}

/* --------------------- I/O helpers ---------------------- */

static int enqueue_out(client_t *c, const char *data, size_t len) {
  if (len > OUTBUF_CAP - c->out_len)
    return -1; // would exceed cap
  memcpy(c->outbuf + c->out_len, data, len);
  c->out_len += len;
  return 0;
}

/* --------------------- event handlers ---------------------- */

static void handle_new_connection(int listener, int *fd_count, int *fd_size,
                                  struct pollfd **pfds, client_t **clients) {
  struct sockaddr_storage remoteaddr;
  socklen_t addrlen = sizeof remoteaddr;
  int newfd = accept(listener, (struct sockaddr *)&remoteaddr, &addrlen);
  if (newfd == -1) {
    perror("accept");
    return;
  }

  if (set_nonblocking(newfd) == -1) {
    perror("fcntl O_NONBLOCK");
    close(newfd);
    return;
  }

  add_fd(pfds, clients, fd_count, fd_size, newfd);

  char remoteIP[INET6_ADDRSTRLEN];
  const char *ip = inet_ntop2(&remoteaddr, remoteIP, sizeof remoteIP);
  printf("pollserver: new connection from %s on socket %d\n", ip ? ip : "?",
         newfd);
}

static void handle_readable(int listener, int *fd_count, struct pollfd *pfds,
                            client_t *clients, int *i_ptr) {
  int i = *i_ptr;
  int fd = pfds[i].fd;

  char buf[2048];
  ssize_t nbytes = recv(fd, buf, sizeof buf, 0);

  if (nbytes <= 0) {
    if (nbytes == 0) {
      printf("pollserver: socket %d hung up\n", fd);
    } else {
      perror("recv");
    }
    disconnect_idx(pfds, clients, fd_count, i_ptr);
    return;
  }

  clients[i].last_active_ms = now_ms();

  // For Phase 2 we just treat whatever we read as a message to broadcast.
  // Phase 3 will add newline-framing + commands.
  printf("pollserver: recv from fd %d: %.*s\n", fd, (int)nbytes, buf);

  for (int j = 0; j < *fd_count; j++) {
    if (pfds[j].fd == listener || j == i)
      continue;

    if (enqueue_out(&clients[j], buf, (size_t)nbytes) == -1) {
      // Backpressure: drop slow consumer
      int k = j;
      printf("pollserver: disconnecting slow client fd %d (queue overflow)\n",
             pfds[j].fd);
      disconnect_idx(pfds, clients, fd_count, &k);
      if (k < j)
        j--; // array compacted into our current slot
      continue;
    }

    // Arm POLLOUT for that client
    pfds[j].events |= POLLOUT;
  }
}

static void handle_writable(int *fd_count, struct pollfd *pfds,
                            client_t *clients, int *i_ptr) {
  int i = *i_ptr;
  client_t *c = &clients[i];
  int fd = pfds[i].fd;

  if (c->out_len == 0) {
    // Nothing to write, disarm POLLOUT defensively
    pfds[i].events &= ~POLLOUT;
    return;
  }

  ssize_t n = send(fd, c->outbuf, c->out_len, 0);
  if (n > 0) {
    // Slide remaining data to front
    size_t left = c->out_len - (size_t)n;
    if (left)
      memmove(c->outbuf, c->outbuf + n, left);
    c->out_len = left;
    c->last_active_ms = now_ms();
  } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
    // Try later
    return;
  } else {
    // Error -> disconnect
    perror("send");
    disconnect_idx(pfds, clients, fd_count, i_ptr);
    return;
  }

  if (c->out_len == 0) {
    // Done writing; stop getting POLLOUT until we have more to send
    pfds[i].events &= ~POLLOUT;
  }
}

/* --------------------- main loop ---------------------- */

int main(void) {
  signal(SIGPIPE, SIG_IGN); // writes to dead peers won't kill the process

  int listener = get_listener_socket();
  if (listener == -1) {
    fprintf(stderr, "error getting listening socket\n");
    return 1;
  }
  if (set_nonblocking(listener) == -1) {
    perror("fcntl O_NONBLOCK (listener)");
    close(listener);
    return 1;
  }

  int fd_size = 8;
  int fd_count = 0;

  struct pollfd *pfds = malloc(sizeof *pfds * fd_size);
  client_t *clients = malloc(sizeof *clients * fd_size);
  if (!pfds || !clients) {
    perror("malloc");
    return 1;
  }

  // slot 0: listener
  add_fd(&pfds, &clients, &fd_count, &fd_size, listener);

  puts("pollserver: waiting for connections...");

  for (;;) {
    int rc = poll(pfds, fd_count, 1000); // 1s tick to do idle cleanup
    if (rc == -1) {
      perror("poll");
      break;
    }

    // Process ready fds
    for (int i = 0; i < fd_count; i++) {
      short re = pfds[i].revents;
      if (!re)
        continue;

      if (re & (POLLERR | POLLNVAL)) {
        // error on fd, drop it
        int idx = i;
        fprintf(stderr, "pollserver: fd %d error, dropping\n", pfds[i].fd);
        disconnect_idx(pfds, clients, &fd_count, &idx);
        continue;
      }

      // New connection
      if (pfds[i].fd == listener && (re & POLLIN)) {
        handle_new_connection(listener, &fd_count, &fd_size, &pfds, &clients);
        continue;
      }

      // Writable
      if (re & POLLOUT) {
        handle_writable(&fd_count, pfds, clients, &i);
        if (i < 0)
          i = 0; // safety after disconnect_idx adjustment
        if (i >= fd_count)
          break; // array shrunk into our slot
      }

      // Readable or hangup (we will read to see 0 bytes)
      if (i < fd_count && (re & (POLLIN | POLLHUP))) {
        handle_readable(listener, &fd_count, pfds, clients, &i);
        if (i < 0)
          i = 0;
      }
    }

    // Idle cleanup pass (skip listener at 0)
    uint64_t t = now_ms();
    for (int i = 1; i < fd_count; i++) {
      if (!clients[i].in_use)
        continue;
      if (t - clients[i].last_active_ms > IDLE_TIMEOUT_MS) {
        int idx = i;
        printf("pollserver: closing idle client fd %d\n", pfds[i].fd);
        disconnect_idx(pfds, clients, &fd_count, &idx);
        if (idx < i)
          i--; // compacted
      }
    }
  }

  // cleanup
  for (int i = 0; i < fd_count; i++) {
    if (pfds[i].fd >= 0)
      close(pfds[i].fd);
  }
  free(pfds);
  free(clients);
  return 0;
}
