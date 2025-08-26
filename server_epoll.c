#include <asm-generic/errno-base.h>
#include <asm-generic/errno.h>
#include <asm-generic/socket.h>
#include <assert.h>
#include <bits/pthreadtypes.h>
#include <bits/time.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/signal.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

/*
 * This is for metrics and logs
 */
static uint64_t connections_current, connections_total;
static uint64_t bytes_in_total, bytes_out_total;
static uint64_t dropped_clients_total, messages_total;

static int LOG_LEVEL = 1; // 0=error, 1=warn,2=info,3=debug

static void dump_metrics(int _sig) {
  fprintf(stderr,
          "metrics connections_current=%llu connections_total=%llu "
          "bytes_in=%llu bytes_out=%llu dropped_clients=%llu messages=%llu\n",
          (unsigned long long)connections_current,
          (unsigned long long)connections_total,
          (unsigned long long)bytes_in_total,
          (unsigned long long)bytes_out_total,
          (unsigned long long)dropped_clients_total,
          (unsigned long long)messages_total);
  exit(0);
}

static inline void log_kv(const char *level, int lvl, const char *event,
                          const char *fmt, ...) {
  if (lvl > LOG_LEVEL)
    return;
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  char buf[64];
  struct tm tm;
  localtime_r(&ts.tv_sec, &tm);
  strftime(buf, sizeof buf, "%Y-%m-%dT%H:%M:%S", &tm);
  fprintf(stderr, "ts=%s.%03ld level=%s event=%s", buf, ts.tv_nsec / 1000000,
          level, event);
  va_list ap;
  va_start(ap, fmt);
  vfprintf(stderr, fmt, ap);
  va_end(ap);
  fputc('\n', stderr);
}

#define LOG_ERR(ev, fmt, ...) log_kv("error", 0, ev, fmt, ##__VA_ARGS__)
#define LOG_WARN(ev, fmt, ...) log_kv("warn", 1, ev, fmt, ##__VA_ARGS__)
#define LOG_INFO(ev, fmt, ...) log_kv("info", 2, ev, fmt, ##__VA_ARGS__)
#define LOG_DBG(ev, fmt, ...) log_kv("debug", 3, ev, fmt, ##__VA_ARGS__)

static void *metrics_thread(void *_) {
  int s = socket(AF_INET, SOCK_STREAM, 0);
  int yes = 1;
  setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

  struct sockaddr_in a = {0};
  a.sin_family = AF_INET;
  a.sin_port = htons(9102);
  a.sin_addr.s_addr = htonl(INADDR_ANY); // <— was INADDR_LOOPBACK

  if (bind(s, (struct sockaddr *)&a, sizeof(a)) < 0) {
    perror("metrics bind");
    return NULL;
  }
  if (listen(s, 16) < 0) {
    perror("metrics listen");
    return NULL;
  }

  for (;;) {
    int c = accept(s, NULL, NULL);
    if (c < 0)
      continue;

    // Optional: tiny log so you know it’s being hit
    // fprintf(stderr, "metrics: scrape accepted\n");

    const char hdr[] = "HTTP/1.1 200 OK\r\nContent-Type: text/plain; "
                       "version=0.0.4\r\nConnection: close\r\n\r\n";
    char out[32 * 1024];
    size_t n = 0;
#define W(...) n += (size_t)snprintf(out + n, sizeof(out) - n, __VA_ARGS__)
    W("# TYPE connections_current gauge\nconnections_current %llu\n",
      (unsigned long long)connections_current);
    W("# TYPE connections_total counter\nconnections_total %llu\n",
      (unsigned long long)connections_total);
    W("# TYPE bytes_in_total counter\nbytes_in_total %llu\n",
      (unsigned long long)bytes_in_total);
    W("# TYPE bytes_out_total counter\nbytes_out_total %llu\n",
      (unsigned long long)bytes_out_total);
    W("# TYPE dropped_clients_total counter\ndropped_clients_total %llu\n",
      (unsigned long long)dropped_clients_total);
    W("# TYPE messages_total counter\nmessages_total %llu\n",
      (unsigned long long)messages_total);

    send(c, hdr, strlen(hdr), 0);
    send(c, out, n, 0);
    close(c);
  }
}

#define PORT "8080"
#define MAXFDS (16 * 1024)
#define SENDBUF_SIZE                                                           \
  1024 // This is the buffer size that we will use for sending messages and
       // broadcasts

typedef enum { INITIAL_ACK, WAIT_FOR_MSG, IN_MSG } ProcessingState;

/*
 * Let's create a peer_state_t for core state management, this helps us with
 * handling partial reads and writes
 */
typedef struct {
  ProcessingState state;
  uint8_t sendbuf[SENDBUF_SIZE];
  int sendbuf_end;
  int sendptr;

  char msgbuf[2048];
  size_t msglen;
} peer_state_t;

typedef struct {
  bool want_read;
  bool want_write;
} fd_status_t;

// Constants to make creating fd_status_t less verbose
const fd_status_t fd_status_R = {.want_read = true, .want_write = false};
const fd_status_t fd_status_W = {.want_read = false, .want_write = true};
const fd_status_t fd_status_RW = {.want_read = true, .want_write = true};
const fd_status_t fd_status_NORW = {.want_read = false, .want_write = false};

/*
 * Each peer is globally identified by the fd it is connected on. As long as a
 * peer is connected, the fd is unique to it. When a peer disconnects, a new
 * peer may connect and get the same fd. The function on_peer_connected should
 * initialize the state properly to remove any trace of the old peer on the same
 * fd.
 */
peer_state_t global_state[MAXFDS];

/*
 * Create a set of active file descriptors for faster broadcast
 */
static bool active[MAXFDS];

/*
 * We initialize the newly connected peer here. Basically initialize all the
 * peerstates
 */
fd_status_t on_peer_connected(int sock_fd, const struct sockaddr_in *peer_addr,
                              socklen_t peer_addr_len) {
  assert(sock_fd < MAXFDS);

  peer_state_t *peerstate = &global_state[sock_fd];
  memset(peerstate, 0, sizeof(*peerstate));
  peerstate->state = INITIAL_ACK;
  peerstate->sendbuf[0] = '*';
  peerstate->sendptr = 0;
  peerstate->sendbuf_end = 1;

  printf("Peer got connected on %d\n", sock_fd);

  LOG_INFO("listener_ready", "addr=0.0.0.0 port=%s backlog=%d", "8080", 128);

  /*
   * Set the bit set of the fd
   */
  active[sock_fd] = true;
  connections_current++;
  connections_total++;

  LOG_INFO("conn_open", "fd=%d state=INITIAL_ACK connections_current=%llu",
           sock_fd, (unsigned long long)connections_current);

  // Signal that this socket is ready for writing now.
  return fd_status_W;
}

static void disconnect_peer(int epoll_fd, int fd, const char *reason) {
  if (fd < 0 || fd >= MAXFDS)
    return;
  if (!active[fd])
    return;
  fprintf(stderr, "disc fd=%d reason=%s\n", fd, reason ? reason : "unknown");

  // Stop watching it
  epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
  close(fd);
  connections_current--;

  // Clear the app state and mark inactive
  memset(&global_state[fd], 0, sizeof(global_state[fd]));
  active[fd] = false;
}

/*
 * This is a helper function to modify the interest of a filedescriptor so that
 * messages are broadcasted
 */
static inline void mod_interest(int epoll_fd, int fd, bool want_read,
                                bool want_write) {
  if (!want_read && !want_write) {
    disconnect_peer(epoll_fd, fd, "no-interest");
    return;
  }
  struct epoll_event ev = {0};
  ev.data.fd = fd;
  if (want_read)
    ev.events |= EPOLLIN;
  if (want_write)
    ev.events |= EPOLLOUT;
  epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &ev);
}

fd_status_t on_peer_ready_recv(int sock_fd, int epoll_fd) {
  assert(sock_fd < MAXFDS);
  peer_state_t *peerstate = &global_state[sock_fd];

  if (peerstate->state == INITIAL_ACK ||
      peerstate->sendptr < peerstate->sendbuf_end) {
    /*
     * Until the initial ACK has been sent to the peer, there's nothing we want
     * to receive. ALso, wait until all data staged for sending is sent to
     * receive more data
     */
    LOG_DBG("recv_blocked", "fd=%d reason=pending_send", sock_fd);
    return fd_status_W;
  }

  uint8_t buf[1024];
  int nbytes = recv(sock_fd, buf, sizeof buf, 0);

  if (nbytes == 0) {
    /*
     * The peer disconnected
     */
    printf("Peer %d disconnected from the server", sock_fd);
    LOG_INFO("conn_close", "fd=%d reason=eof", sock_fd);
    disconnect_peer(epoll_fd, sock_fd, "eof");
    return fd_status_NORW;
  } else if (nbytes < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      /*
       * The socket is not really ready for recv; wait until it is.
       */
      return fd_status_R;
    } else {
      /*
       * Let's not close the server, but rather just disconnect the client
       */
      perror("recv\n");
      LOG_WARN("recv_error", "fd=%d msg=%s", sock_fd, errno, strerror(errno));
      disconnect_peer(epoll_fd, sock_fd, "Recv Error");
      return fd_status_NORW;
    }
  }
  /*
   * Add the nbytes to the metrics
   */
  bytes_in_total += (uint64_t)nbytes;
  bool ready_to_send = false;
  for (int i = 0; i < nbytes; i++) {
    switch (peerstate->state) {
    case INITIAL_ACK:
      assert(0 && "can't reach here");
      break;
    case WAIT_FOR_MSG:
      if (buf[i] == '^') {
        peerstate->state = IN_MSG;
        peerstate->msglen = 0;
        LOG_DBG("msg_start", "fd=%d", sock_fd);
      }
      break;
    case IN_MSG:
      if (buf[i] == '$') {
        peerstate->state = WAIT_FOR_MSG;
        /*
         * This is the code that allows us to broadcast to all other
         * peers
         */
        for (int fd = 0; fd < MAXFDS; fd++) {
          // Allows us to only broadcast to active clients
          if (!active[fd])
            continue;
          if (fd == sock_fd)
            continue;
          peer_state_t *other = &global_state[fd];
          bool was_empty = (other->sendptr >= other->sendbuf_end);
          if (other->state == INITIAL_ACK)
            continue;
          size_t need =
              peerstate->msglen + 1; // This is for the final newline character
          if (other->sendbuf_end + need <= SENDBUF_SIZE) {
            memcpy(&other->sendbuf[other->sendbuf_end], peerstate->msgbuf,
                   peerstate->msglen);
            other->sendbuf_end += peerstate->msglen;
            other->sendbuf[other->sendbuf_end++] = '\n';
          } else {
            /*
             * This is the backpressure policy
             */
            fprintf(
                stderr,
                "disc: %d is attempting to send too long messages...dropping\n",
                sock_fd);
            LOG_WARN("drop_backpressure", "to_fd=%d from=%d", fd, sock_fd);
            disconnect_peer(epoll_fd, fd, "backpressure");
            dropped_clients_total++;
            return fd_status_NORW;
          }
          if (was_empty) {
            mod_interest(epoll_fd, fd, true, true);
          }
        }
        /*
         * We should also change back the message length to 0
         * And also adding the number of messages sent total
         */
        peerstate->msglen = 0;
        messages_total++;
      } else {
        if (peerstate->msglen < sizeof(peerstate->msgbuf)) {
          peerstate->msgbuf[peerstate->msglen++] = (char)buf[i];
        }
        ready_to_send = true;
      }
      break;
    }
  }
  return (fd_status_t){.want_read = !ready_to_send,
                       .want_write = ready_to_send};
}

fd_status_t on_peer_ready_send(int sock_fd, int epoll_fd) {
  assert(sock_fd < MAXFDS);
  peer_state_t *peerstate = &global_state[sock_fd];

  if (peerstate->sendptr >= peerstate->sendbuf_end) {
    /*
     * Nothing to send
     */
    return fd_status_RW;
  }

  int sendlen = peerstate->sendbuf_end - peerstate->sendptr;
  int nsent =
      send(sock_fd, &peerstate->sendbuf[peerstate->sendptr], sendlen, 0);
  if (nsent == -1) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return fd_status_W;
    } else {
      disconnect_peer(epoll_fd, sock_fd, "Send Error");
      return fd_status_NORW;
    }
  }
  if (nsent < sendlen) {
    peerstate->sendptr += nsent;
    LOG_DBG("send_partial", "fd=%d nsent=%d remaining=%d", sock_fd, nsent,
            (peerstate->sendbuf_end - (peerstate->sendptr + nsent)));
    return fd_status_W;
  } else {
    /*
     * Everything was sent successfully
     */
    peerstate->sendptr = 0;
    peerstate->sendbuf_end = 0;
    bytes_out_total += nsent;

    if (peerstate->state == INITIAL_ACK) {
      peerstate->state = WAIT_FOR_MSG;
    }
    return fd_status_R;
  }
}

static int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) {
    return -1;
  }
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int get_listener_socket(void) {
  int listener = -1;
  int yes = 1;
  int rv;

  struct addrinfo hints, *ai, *p;
  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if ((rv = getaddrinfo(NULL, PORT, &hints, &ai)) != 0) {
    fprintf(stderr, "pollserver: %s\n", gai_strerror(rv));
    return -1;
  }

  for (p = ai; p != NULL; p = p->ai_next) {
    listener = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (listener < 0) {
      continue;
    }

    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);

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

  LOG_INFO("listener_read", "addr=0.0.0.0 port=%s backlog=%d", "8080", 128);

  return listener;
}

int main(void) {
  signal(SIGPIPE, SIG_IGN);
  signal(SIGINT, dump_metrics);

  pthread_t th;
  pthread_create(&th, NULL, metrics_thread, NULL);
  pthread_detach(th);

  int listener = get_listener_socket();
  if (listener == -1) {
    fprintf(stderr, "error getting listening socket\n");
    return -1;
  }

  if (set_nonblocking(listener) == -1) {
    perror("fcntl o_NONBLOCK (listener)");
    close(listener);
    return 1;
  }

  /*
   * Here we create the Epoll instance using the epoll_create1 function, this
   * file descriptor is then used to add the listener fd to the list that is
   * being monitored for events EPOLLIN
   */
  int epoll_fd = epoll_create1(0);
  if (epoll_fd < 0) {
    perror("epoll_create1");
    exit(1);
  }

  LOG_INFO("epoll_ready", "epoll_fd=%d", epoll_fd);

  struct epoll_event accept_event;
  accept_event.data.fd = listener;
  accept_event.events = EPOLLIN;
  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listener, &accept_event) <
      0) { // Here we are adding the listener socket to the epoll monitoring
           // using the EPOLL_CTL_ADD enum
    perror("epoll_ctl EPOLL_CTL_ADD");
  }

  struct epoll_event *events = calloc(MAXFDS, sizeof(struct epoll_event));
  if (events == NULL) {
    perror("Unable to allocate memory for epoll_events");
    exit(1);
  }

  puts("epollserver: waiting for connections ...\n");

  while (1) {
    int nready = epoll_wait(epoll_fd, events, MAXFDS, -1);
    for (int i = 0; i < nready; i++) {

      if (events[i].events & EPOLLERR) {
        if (events[i].data.fd == listener) {
          perror("Fatal error, the listener is returning EPOLLERR");
          close(listener);
          close(epoll_fd);
          exit(1);
        } else {
          uint32_t ev = events[i].events;
          int fd = events[i].data.fd;

          if (ev & (EPOLLHUP | EPOLLRDHUP)) {
            disconnect_peer(epoll_fd, fd, "peer-closed");
            continue;
          }

          if (ev & EPOLLERR) {
            int soerr = 0;
            socklen_t slen = sizeof soerr;
            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) == 0) {
              /*
               * Classify but don't bump dropped clients total for peer errors
               */
              disconnect_peer(epoll_fd, fd,
                              (soerr == ECONNRESET) ? "peer-reset"
                                                    : "io-error");
            } else {
              disconnect_peer(epoll_fd, fd, "epollerr");
            }
            continue;
          }
        }
      }

      if (events[i].data.fd == listener) {
        // This means that a new peer is connecting
        printf("New peer is connecting...\n");
        struct sockaddr_in peer_addr;
        socklen_t peer_addr_len = sizeof peer_addr;
        int newsockfd =
            accept(listener, (struct sockaddr *)&peer_addr, &peer_addr_len);

        if (newsockfd < 0) {
          if (errno == EAGAIN || errno == EWOULDBLOCK) {
            // Can happen due to a non blocking socket
            printf("accept returned EAGAIN or EWOULDBLOCK");
          } else {
            LOG_ERR("accept_error", "errno=%d msg=%s", errno, strerror(errno));
            perror("accept");
            exit(1);
          }
        } else {
          set_nonblocking(newsockfd);
          if (newsockfd >= MAXFDS) {
            fprintf(stderr, "socket fd (%d) >= MAXFDS (%d)\n", newsockfd,
                    MAXFDS);
            exit(1);
          }

          fd_status_t status =
              on_peer_connected(newsockfd, &peer_addr, peer_addr_len);
          struct epoll_event event = {0};
          event.data.fd = newsockfd;
          if (status.want_read) {
            event.events |= EPOLLIN;
          }
          if (status.want_write) {
            event.events |= EPOLLOUT;
          }
          if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, newsockfd, &event) < 0) {
            perror("epoll_ctl EPOLL_CTL_ADD");
            exit(1);
          }
        }
      } else {

        /*
         * Handling Hangups
         */
        uint32_t ev = events[i].events;
        int fd = events[i].data.fd;
        if (ev & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
          disconnect_peer(epoll_fd, fd, "peer hangup");
          continue;
        }

        // A peer socket is ready to send or recv
        if (events[i].events & EPOLLIN) {
          // Reading
          int fd = events[i].data.fd;
          fd_status_t status = on_peer_ready_recv(fd, epoll_fd);
          struct epoll_event event = {0};
          event.data.fd = fd;
          if (status.want_read) {
            event.events |= EPOLLIN;
          }
          if (status.want_write) {
            event.events |= EPOLLOUT;
          }
          if (event.events == 0) {
            printf("socket %d closing\n", fd);
            disconnect_peer(epoll_fd, fd, "no-interest");
            continue;
          } else if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &event) < 0) {
            perror("epoll_ct EPOLL_CTL_MOD");
            exit(1);
          }
        } else if (events[i].events & EPOLLOUT) {
          /*
           * Ready for writing
           */
          // printf("Now we will send to fd\n");
          int fd = events[i].data.fd;
          fd_status_t status = on_peer_ready_send(fd, epoll_fd);
          struct epoll_event event = {0};
          event.data.fd = fd;
          if (status.want_read) {
            event.events |= EPOLLIN;
          }
          if (status.want_write) {
            event.events |= EPOLLOUT;
          }
          if (event.events == 0) {
            printf("socket %d closing\n", fd);
            disconnect_peer(epoll_fd, fd, "no-interest");
            continue;
          } else if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &event) < 0) {
            perror("epoll_ctl EPOLL_CTL_MOD");
            exit(1);
          }
        }
      }
    }
  }
  return 0;
}
