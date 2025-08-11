#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/_types/_socklen_t.h>
#include <sys/errno.h>
#include <sys/fcntl.h>
#include <sys/poll.h>
#include <sys/signal.h>
#include <sys/socket.h>
#include <unistd.h>
#define PORT "8080"

/*
 * Convert socket to IP address string.
 * addr: struct sockaddr_in or struct sockaddr_in6
 */
const char *inet_ntop2(void *addr, char *buf, size_t size) {
  struct sockaddr_storage *sas = addr;
  struct sockaddr_in *sa4;
  struct sockaddr_in6 *sa6;
  void *src;

  switch (sas->ss_family) {
  case AF_INET:
    sa4 = addr;
    src = &(sa4->sin_addr);
    break;
  case AF_INET6:
    sa6 = addr;
    src = &(sa6->sin6_addr);
    break;
  default:
    return NULL;
  }
  return inet_ntop(sas->ss_family, src, buf, size);
}

static int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1)
    return -1;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/*
 * Return a Listening socket
 */
int get_listener_socket(void) {
  int listener; // Listening socket descriptor
  int yes = 1;  // For setsockopt() SO_RESUSEADDR, below
  int rv;

  struct addrinfo hints, *ai, *p;

  // Get us a socket and bind ti
  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if ((rv = getaddrinfo(NULL, PORT, &hints, &ai)) != 0) {
    fprintf(stderr, "pollserver: %s\n", gai_strerror(rv));
    exit(1);
  }

  for (p = ai; p != NULL; p = p->ai_next) {
    listener = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (listener < 0)
      continue;

    // We don't want the address already in use error message
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(int));

    // What basically has happened to this point is that we created the socket
    // file descriptor for communication with the other end of the connection.
    // We got the available IP addresses at that IP address using the
    // getaddrinfo and are now going to associate the socket we created
    // "listener" with the address we got for the IP address.
    if (bind(listener, p->ai_addr, p->ai_addrlen) < 0) {
      close(listener);
      continue;
    }

    break;
  }

  if (p == NULL)
    return -1;

  freeaddrinfo(ai);

  if (listen(listener, 10) == -1)
    return -1;

  return listener;
}

/*
 * Add a new File descriptor to the set
 */

void add_to_pfds(struct pollfd **pfds, int newfd, int *fd_count, int *fd_size) {

  // If we do not have room we should add more space in the pfds array
  if (*fd_count == *fd_size) {
    *fd_size *= 2;
    *pfds = realloc(*pfds, sizeof(**pfds) * (*fd_size));
  }

  (*pfds)[*fd_count].fd = newfd;
  (*pfds)[*fd_count].events = POLLIN;
  (*pfds)[*fd_count].revents = 0;

  (*fd_count)++;
}

/*
 * Remove a file descriptor at a given index from the set
 */
void del_from_pfds(struct pollfd pfds[], int i, int *fd_count) {
  pfds[i] = pfds[*fd_count - 1];
  (*fd_count)--;
}

/*
 * Handle incoming connections
 */
void handle_new_connection(int listener, int *fd_count, int *fd_size,
                           struct pollfd **pfds) {
  struct sockaddr_storage remoteaddr; // Client address
  socklen_t addrlen;
  int newfd; // Newly accepted socket descriptor
  char remoteIP[INET6_ADDRSTRLEN];

  addrlen = sizeof remoteaddr;
  newfd = accept(listener, (struct sockaddr *)&remoteaddr, &addrlen);

  if (newfd == -1)
    perror("accept");

  if (set_nonblocking(newfd) == -1) {
    perror("fcntl O_NONBLOCK");
    close(newfd);
    return;
  }
  add_to_pfds(pfds, newfd, fd_count, fd_size);
  printf("pollserver: new connection from %s on socket %d",
         inet_ntop2(&remoteaddr, remoteIP, sizeof remoteIP), newfd);
}

/*
 * Handling sending partial data
 */

int sendall_nb(int dest_fd, const char *buf, int len, int *sent_out) {
  int total = 0;
  while (total < len) {
    int n = send(dest_fd, buf + total, len - total, 0);
    if (n > 0) {
      total += n;
      continue;
    }
    if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      *sent_out = total;
      return 1; // would block
    }
    return -1;
  }
  *sent_out = total;
  return 0;
}

/*
 * Handle regular client data or client hangups
 */
void handle_client_data(int listener, int *fd_count, struct pollfd *pfds,
                        int *pfd_i) {
  char buf[256];
  int nbytes = recv(pfds[*pfd_i].fd, buf, sizeof buf, 0);
  int sender_fd = pfds[*pfd_i].fd;

  if (nbytes <= 0) {
    if (nbytes == 0)
      printf("pollserver: socket %d hung up\n", sender_fd);
    else
      perror("recv");
    close(pfds[*pfd_i].fd);
    del_from_pfds(pfds, *pfd_i, fd_count);
    (*pfd_i)--;
    return;
  }

  printf("pollserver: recv from fd %d: %.*s", sender_fd, nbytes, buf);

  for (int j = 0; j < *fd_count; j++) {
    int dest_fd = pfds[j].fd;
    if (dest_fd == listener || dest_fd == sender_fd)
      continue;
    int to_send = nbytes;
    int sent = 0;
    int rc = sendall_nb(dest_fd, buf, to_send, &sent);

    if (rc == -1)
      perror("send");
    else if (rc == 1)
      printf("Would block on fd %d, sent %d of %d\n", dest_fd, sent, to_send);
  }
}

void process_connection(int listener, int *fd_count, int *fd_size,
                        struct pollfd **pfds) {
  for (int i = 0; i < *fd_count; i++) {
    // Check if someone's ready to read
    if ((*pfds)[i].revents & (POLL_IN | POLL_HUP)) {
      // We got one
      if ((*pfds)[i].fd == listener) {
        // Then its a new connection
        handle_new_connection(listener, fd_count, fd_size, pfds);
      } else {
        handle_client_data(listener, fd_count, *pfds, &i);
      }
    }
  }
}

int main(void) {
  int listener;

  int fd_size = 5;
  int fd_count = 0;

  struct pollfd *pfds = malloc(sizeof *pfds * fd_size);

  listener = get_listener_socket();

  if (listener == -1) {
    fprintf(stderr, "error getting listening socket\n");
    exit(1);
  }

  // Add the listener to set;
  // Report ready to read on incoming connection
  pfds[0].fd = listener;
  pfds[0].events = POLLIN;

  fd_count = 1;

  puts("pollserver: waiting for connections...");

  for (;;) {
    int poll_count = poll(pfds, fd_count, -1);

    if (poll_count == -1) {
      perror("poll");
      exit(1);
    }

    process_connection(listener, &fd_count, &fd_size, &pfds);
  }

  free(pfds);
}
