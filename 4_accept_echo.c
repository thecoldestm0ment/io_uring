//gcc -o uring_echo 4_accept_echo.c -luring
// ./uring_echo
//  nc localhost 8080
#include <liburing.h>
#include <netinet/in.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>

// 서버 설정 상수
#define PORT 8080            // 서버 listening 포트
#define QUEUE_DEPTH 256      // io_uring 큐 깊이 (동시 처리 요청 수)
#define BUF_SIZE 2048        // 클라이언트 데이터 버퍼 크기

// io_uring 요청 타입 enum (작업 구분용)
enum {
    ACCEPT = 1,    // 새 클라이언트 연결 수락
    READ,          // 클라이언트로부터 데이터 수신
    WRITE          // 클라이언트에게 데이터 송신 (에코)
};

// 각 io_uring 요청에 첨부될 컨텍스트 정보
struct conn_info {
    int type;                    // 요청 타입 (ACCEPT/READ/WRITE)
    int client_fd;               // 클라이언트 소켓 파일 디스크립터
    char buffer[BUF_SIZE];       // 데이터 수신/송신 버퍼
};

// 서버 listening 소켓 설정 및 초기화
// TCP 소켓 생성, 포트 바인딩, 연결 대기 상태 설정
int setup_listening_socket() {
    // IPv4 TCP 소켓 생성
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        exit(1);
    }

    // 소켓 옵션: 주소 재사용 가능 (서버 재시작 시 TIME_WAIT 상태 무시)
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // 서버 주소 설정 (모든 인터페이스에서 접속 허용)
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_addr.s_addr = INADDR_ANY,  // 0.0.0.0
        .sin_port = htons(PORT)         // 네트워크 바이트 순서로 포트 변환
    };

    // 소켓에 주소 바인딩
    if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        exit(1);
    }

    // 연결 대기 시작 (SOMAXCONN: 시스템 최대 백로그 큐)
    if (listen(fd, SOMAXCONN) < 0) {
        perror("listen");
        close(fd);
        exit(1);
    }

    return fd;  // listening 소켓 fd 반환
}

int main() {
    // 서버 listening 소켓 생성
    int server_fd = setup_listening_socket();

    // io_uring 인스턴스 초기화 (비동기 I/O 큐 생성)
    struct io_uring ring;
    io_uring_queue_init(QUEUE_DEPTH, &ring, 0);  // 큐 깊이 256, 플래그 0

    // 첫 번째 ACCEPT 요청 등록 (새 클라이언트 연결 대기)
    struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);  // Submission Queue Entry 가져오기
    struct conn_info *info = calloc(1, sizeof(*info));    // 요청 컨텍스트 메모리 할당
    info->type = ACCEPT;                                   // 요청 타입 설정

    // ACCEPT 요청 준비 (새 클라이언트 수락)
    io_uring_prep_accept(sqe, server_fd, NULL, NULL, 0);   // 클라이언트 주소는 저장하지 않음
    io_uring_sqe_set_data(sqe, info);                      // 컨텍스트 정보 연결

    // 요청을 커널에 제출
    io_uring_submit(&ring);

    printf("io_uring echo server running on port %d\n", PORT);

    // 이벤트 처리 메인 루프 (무한 반복)
    while (1) {
        struct io_uring_cqe *cqe;  // Completion Queue Entry 포인터
        io_uring_wait_cqe(&ring, &cqe);  // 완료된 요청 대기 (blocking)

        // 완료된 요청의 컨텍스트 정보 가져오기
        struct conn_info *data = io_uring_cqe_get_data(cqe);

        // 요청 타입에 따른 처리 분기
        if (data->type == ACCEPT) {
            // ===== 클라이언트 연결 수락 처리 =====
            int client_fd = cqe->res;  // 새 클라이언트 소켓 fd
            printf("Client connected: %d\n", client_fd);

            // 새 클라이언트의 첫 READ 요청 준비
            struct io_uring_sqe *n = io_uring_get_sqe(&ring);
            struct conn_info *rinfo = calloc(1, sizeof(*rinfo));
            rinfo->type = READ;           // 요청 타입: READ
            rinfo->client_fd = client_fd; // 클라이언트 fd 저장

            // READ 요청 설정 (클라이언트로부터 데이터 수신 대기)
            io_uring_prep_read(n, client_fd, rinfo->buffer, BUF_SIZE, 0);
            io_uring_sqe_set_data(n, rinfo);

            // 다음 클라이언트를 위한 ACCEPT 요청 즉시 재등록
            struct io_uring_sqe *a = io_uring_get_sqe(&ring);
            struct conn_info *new_acc = calloc(1, sizeof(*new_acc));
            new_acc->type = ACCEPT;

            io_uring_prep_accept(a, server_fd, NULL, NULL, 0);
            io_uring_sqe_set_data(a, new_acc);

            // 두 요청(READ, ACCEPT)을 한번에 커널에 제출
            io_uring_submit(&ring);
        }

              else if (data->type == READ) {
            // ===== 클라이언트 데이터 수신 처리 =====
            int bytes = cqe->res;  // 수신된 바이트 수

            // 클라이언트 연결 종료 감지 (EOF 또는 에러)
            if (bytes <= 0) {
                printf("Client disconnected: %d\n", data->client_fd);
                close(data->client_fd);    // 클라이언트 소켓 닫기
                free(data);                // READ 요청 컨텍스트 메모리 해제
                io_uring_cqe_seen(&ring, cqe);  // 완료된 CQE 처리 완료 표시
                continue;                  // 다음 이벤트 대기
            }

            // 에코 응답을 위한 WRITE 요청 준비
            struct io_uring_sqe *n = io_uring_get_sqe(&ring);
            struct conn_info *winfo = calloc(1, sizeof(*winfo));
            winfo->type = WRITE;                    // 요청 타입: WRITE
            winfo->client_fd = data->client_fd;     // 클라이언트 fd
            memcpy(winfo->buffer, data->buffer, bytes);  // 수신 데이터를 에코 버퍼에 복사

            // WRITE 요청 설정 (수신된 데이터를 클라이언트에 에코)
            io_uring_prep_write(n, data->client_fd, winfo->buffer, bytes, 0);
            io_uring_sqe_set_data(n, winfo);

            // 다음 데이터 수신을 위한 READ 요청 즉시 재등록 (파이프라이닝)
            struct io_uring_sqe *r = io_uring_get_sqe(&ring);
            struct conn_info *next = calloc(1, sizeof(*next));
            next->type = READ;           // 요청 타입: READ
            next->client_fd = data->client_fd;

            // 다음 READ 요청 설정 (지속적인 데이터 수신 대기)
            io_uring_prep_read(r, data->client_fd, next->buffer, BUF_SIZE, 0);
            io_uring_sqe_set_data(r, next);

            free(data);  // 현재 READ 요청 컨텍스트 메모리 해제
            io_uring_submit(&ring);  // WRITE + READ 요청 제출
        }

            else if (data->type == WRITE) {
            // ===== 에코 전송 완료 처리 =====
            // WRITE 요청이 완료되면 별도의 후처리가 필요 없음
            // 데이터는 이미 클라이언트에게 전송됨
            free(data);  // WRITE 요청 컨텍스트 메모리 해제
            io_uring_submit(&ring);  // 큐 상태 갱신 (실제로는 새 요청 없음)
        }

        // 완료된 이벤트 처리를 io_uring에 알림 (CQE 소비)
        io_uring_cqe_seen(&ring, cqe);
    }

    // 프로그램 종료 시 정리 (실제로는 무한 루프로 도달하지 않음)
    io_uring_queue_exit(&ring);  // io_uring 리소스 해제
    close(server_fd);            // 서버 listening 소켓 닫기
    return 0;
}
