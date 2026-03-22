#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <fcntl.h>

#define PORT 8080
#define MAX_EVENTS 1024

static const char *RESPONSE =
    "HTTP/1.1 200 OK\r\n"
    "Content-Length: 13\r\n"
    "Content-Type: text/plain\r\n"
    "Connection: close\r\n"
    "\r\n"
    "Hello, World!";

static int make_server_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int on = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(port),
        .sin_addr.s_addr = INADDR_ANY
    };
    bind(fd, (struct sockaddr*)&addr, sizeof(addr));
    listen(fd, 4096);
    fcntl(fd, F_SETFL, O_NONBLOCK);
    return fd;
}

int main(void) {
    int sfd = make_server_socket(PORT);

    int epfd = epoll_create1(0);
    struct epoll_event ev = { .events = EPOLLIN, .data.fd = sfd };
    epoll_ctl(epfd, EPOLL_CTL_ADD, sfd, &ev);

    struct epoll_event events[MAX_EVENTS];

    while (1) {
        int n = epoll_wait(epfd, events, MAX_EVENTS, -1);
        for (int i = 0; i < n; i++) {
            int fd = events[i].data.fd;

            if (fd == sfd) {
                // accept as many as possible
                for (;;) {
                    int cfd = accept(sfd, NULL, NULL);
                    if (cfd < 0) break;
                    fcntl(cfd, F_SETFL, O_NONBLOCK);
                    struct epoll_event cev = { .events = EPOLLIN, .data.fd = cfd };
                    epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &cev);
                }
            } else {
                char buf[1024];
                int r = read(fd, buf, sizeof(buf));
                if (r <= 0) {
                    close(fd);
                } else {
                    write(fd, RESPONSE, (int)strlen(RESPONSE));
                    close(fd);
                }
            }
        }
    }
    return 0;
}
