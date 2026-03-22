#include <stdlib.h>
#include <liburing.h>
#include <netinet/in.h>
#include <string.h>
#include <unistd.h>
#include <stdio.h>
#include <fcntl.h>
#include <errno.h>

#define PORT 8081
#define MAX_CONNECTIONS 4096
#define BUFFER_SIZE 4096
#define QUEUE_DEPTH 1024
#define BACKLOG 512

const char *response =
    "HTTP/1.1 200 OK\r\n"
    "Content-Length: 13\r\n"
    "Content-Type: text/plain\r\n"
    "Connection: close\r\n"
    "\r\n"
    "Hello, World!";

enum conn_state {
    ACCEPT,
    READ,
    WRITE
};

struct conn_info {
    int fd;
    enum conn_state state;
    char buffer[BUFFER_SIZE];
    size_t bytes_read;
    int in_use;
};

// 메모리 풀
struct conn_info conn_pool[MAX_CONNECTIONS];
int pool_initialized = 0;

void init_pool() {
    if (pool_initialized) return;
    memset(conn_pool, 0, sizeof(conn_pool));
    pool_initialized = 1;
}

struct conn_info* get_conn() {
    for (int i = 0; i < MAX_CONNECTIONS; i++) {
        if (!conn_pool[i].in_use) {
            memset(&conn_pool[i], 0, sizeof(struct conn_info));
            conn_pool[i].in_use = 1;
            return &conn_pool[i];
        }
    }
    return NULL;
}

void release_conn(struct conn_info *conn) {
    if (conn) {
        if (conn->fd > 0) {
            close(conn->fd);
        }
        conn->in_use = 0;
    }
}

void add_accept(struct io_uring *ring, int server_fd, struct conn_info *conn) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        fprintf(stderr, "Failed to get SQE for accept\n");
        return;
    }
    
    conn->fd = server_fd;
    conn->state = ACCEPT;
    
    io_uring_prep_accept(sqe, server_fd, NULL, NULL, 0);
    io_uring_sqe_set_data(sqe, conn);
}

void add_read(struct io_uring *ring, struct conn_info *conn) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        fprintf(stderr, "Failed to get SQE for read\n");
        release_conn(conn);
        return;
    }
    
    conn->state = READ;
    conn->bytes_read = 0;
    
    io_uring_prep_recv(sqe, conn->fd, conn->buffer, BUFFER_SIZE, 0);
    io_uring_sqe_set_data(sqe, conn);
}

void add_write(struct io_uring *ring, struct conn_info *conn) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        fprintf(stderr, "Failed to get SQE for write\n");
        release_conn(conn);
        return;
    }
    
    conn->state = WRITE;
    
    io_uring_prep_send(sqe, conn->fd, response, strlen(response), 0);
    io_uring_sqe_set_data(sqe, conn);
}

int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

int main() {
    // 서버 소켓 생성 및 설정
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("socket");
        return 1;
    }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(PORT),
        .sin_addr.s_addr = INADDR_ANY
    };

    if (bind(server_fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(server_fd);
        return 1;
    }

    if (listen(server_fd, BACKLOG) < 0) {
        perror("listen");
        close(server_fd);
        return 1;
    }

    if (set_nonblocking(server_fd) < 0) {
        perror("set_nonblocking");
        close(server_fd);
        return 1;
    }

    // io_uring 초기화
    struct io_uring ring;
    struct io_uring_params params;
    memset(&params, 0, sizeof(params));
    
    if (io_uring_queue_init_params(QUEUE_DEPTH, &ring, &params) < 0) {
        perror("io_uring_queue_init_params");
        close(server_fd);
        return 1;
    }

    // 메모리 풀 초기화
    init_pool();

    printf("Server listening on port %d (io_uring optimized)\n", PORT);
    printf("Queue depth: %d, Max connections: %d\n", QUEUE_DEPTH, MAX_CONNECTIONS);

    // 초기 accept 요청들을 미리 제출 (다중 accept)
    int initial_accepts = 32;
    for (int i = 0; i < initial_accepts; i++) {
        struct conn_info *conn = get_conn();
        if (conn) {
            add_accept(&ring, server_fd, conn);
        }
    }
    io_uring_submit(&ring);

    // 메인 이벤트 루프
    struct io_uring_cqe *cqes[256];
    
    while (1) {
        // 배치로 완료 이벤트 가져오기
        int ret = io_uring_submit_and_wait(&ring, 1);
        if (ret < 0) {
            fprintf(stderr, "io_uring_submit_and_wait: %s\n", strerror(-ret));
            continue;
        }

        // 가능한 모든 완료 이벤트를 한 번에 처리
        unsigned count = io_uring_peek_batch_cqe(&ring, cqes, 256);
        
        for (unsigned i = 0; i < count; i++) {
            struct io_uring_cqe *cqe = cqes[i];
            struct conn_info *conn = (struct conn_info*)io_uring_cqe_get_data(cqe);
            
            if (!conn) {
                io_uring_cqe_seen(&ring, cqe);
                continue;
            }

            switch (conn->state) {
                case ACCEPT: {
                    int client_fd = cqe->res;
                    if (client_fd >= 0) {
                        // 클라이언트 연결 설정
                        set_nonblocking(client_fd);
                        
                        struct conn_info *client_conn = get_conn();
                        if (client_conn) {
                            client_conn->fd = client_fd;
                            add_read(&ring, client_conn);
                        } else {
                            // 연결 풀이 가득 참
                            close(client_fd);
                        }
                        
                        // 다음 accept 준비
                        add_accept(&ring, server_fd, conn);
                    } else if (client_fd == -EAGAIN || client_fd == -EWOULDBLOCK) {
                        // 일시적 오류, 재시도
                        add_accept(&ring, server_fd, conn);
                    } else {
                        // 심각한 오류
                        fprintf(stderr, "Accept error: %s\n", strerror(-client_fd));
                        add_accept(&ring, server_fd, conn);
                    }
                    break;
                }

                case READ: {
                    int bytes_read = cqe->res;
                    if (bytes_read > 0) {
                        // 데이터 수신 성공 - 응답 전송
                        conn->bytes_read = bytes_read;
                        add_write(&ring, conn);
                    } else if (bytes_read == 0 || bytes_read == -ECONNRESET) {
                        // 연결 종료
                        release_conn(conn);
                    } else if (bytes_read == -EAGAIN || bytes_read == -EWOULDBLOCK) {
                        // 일시적 오류, 재시도
                        add_read(&ring, conn);
                    } else {
                        // 기타 오류
                        release_conn(conn);
                    }
                    break;
                }

                case WRITE: {
                    int bytes_written = cqe->res;
                    if (bytes_written > 0) {
                        // 응답 전송 완료 - 연결 종료 (HTTP/1.1 Connection: close)
                        release_conn(conn);
                    } else if (bytes_written == -EAGAIN || bytes_written == -EWOULDBLOCK) {
                        // 일시적 오류, 재시도
                        add_write(&ring, conn);
                    } else {
                        // 오류 발생
                        release_conn(conn);
                    }
                    break;
                }
            }

            io_uring_cqe_seen(&ring, cqe);
        }

        // 모든 준비된 작업을 한 번에 제출
        // (이미 submit_and_wait에서 제출되었지만, 루프 중 추가된 작업들을 제출)
        io_uring_submit(&ring);
    }

    // 정리 (실제로는 도달하지 않음)
    io_uring_queue_exit(&ring);
    close(server_fd);
    return 0;
}
