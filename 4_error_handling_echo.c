// io_uring Echo 서버 - 강화된 에러 처리 버전
// CQE(Completion Queue Entry) 결과 코드 해석 및 SQE 재등록 로직 포함
// 비동기 I/O 환경에서의 강력한 에러 복구 시스템 구현

#include <liburing.h>
#include <netinet/in.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <errno.h>
#include <signal.h>

// 서버 설정 상수
#define PORT 8080            // 서버 listening 포트
#define QUEUE_DEPTH 256      // io_uring 큐 깊이 (동시 처리 요청 수)
#define BUF_SIZE 2048        // 클라이언트 데이터 버퍼 크기
#define MAX_RETRIES 3        // 실패한 작업의 최대 재시도 횟수

// io_uring 작업 타입 정의 (요청 구분용)
enum {
    ACCEPT = 1,    // 새 클라이언트 연결 수락 작업
    READ,          // 클라이언트로부터 데이터 수신 작업
    WRITE          // 클라이언트에게 데이터 송신 작업 (에코)
};

// 재시도 정보를 포함한 확장된 컨텍스트 구조체
// 각 io_uring 요청에 첨부되어 작업 상태와 재시도 정보 관리
struct conn_info {
    int type;                    // 작업 타입 (ACCEPT/READ/WRITE)
    int client_fd;               // 대상 소켓 파일 디스크립터
    char buffer[BUF_SIZE];       // 데이터 수신/송신용 버퍼
    int retry_count;             // 현재까지의 재시도 횟수
    int operation;               // 원래 작업 식별자 (예약용)
    size_t data_size;            // 전송/수신할 데이터 크기 (재시도용)
};

// ===================================================================
// 에러 로깅 및 모니터링 기능
// ===================================================================

// 상세 에러 로깅 함수
// 작업 실패 시 원인, errno, 관련 fd 정보를 표준 에러에 기록
void log_error(const char* operation, int error_code, int client_fd) {
    fprintf(stderr, "[ERROR] %s failed: %s (errno: %d, fd: %d)\n",
            operation, strerror(error_code), error_code, client_fd);
}

// 에러 복구 가능 여부 판별 함수
// 일시적인 에러는 재시도, 치명적 에러는 즉시 처리 중단
int is_recoverable_error(int error_code) {
    switch (error_code) {
        case EINTR:      // 시스템 콜이 신호로 인터럽트됨 (재시도 가능)
        case EAGAIN:     // 리소스 일시적 부족, 잠시 후 재시도 권장
        case ENOBUFS:    // 네트워크 버퍼 부족 (일시적)
        case ENOMEM:     // 메모리 부족 (일시적일 수 있음)
        case ENFILE:     // 시스템 전체 파일 테이블 부족
        case EMFILE:     // 프로세스 파일 디스크립터 한계 도달
            return 1;    // 재시도로 복구 가능한 에러

        // 복구 불가능한 치명적 에러들
        case EBADF:      // 잘못된 파일 디스크립터
        case EFAULT:     // 잘못된 메모리 주소
        case EINVAL:     // 잘못된 인자
        case ECONNRESET: // 연결이 상대방에 의해 리셋됨
        case EPIPE:      // 송신 파이프 broken
        default:
            return 0;    // 복구 불가능, 즉시 리소스 정리 필요
    }
}

// ===================================================================
// SQE 재등록 및 자동 복구 시스템
// ===================================================================

// SQE 재등록 및 자동 복구 함수
// 실패한 작업을 분석하고, 복구 가능하다면 재시도 로직 수행
struct conn_info* resubmit_operation(struct io_uring *ring, struct conn_info *old_info,
                                   int error_code, const char* operation) {
    // ===== 최대 재시도 횟수 초과 확인 =====
    if (old_info->retry_count >= MAX_RETRIES) {
        log_error(operation, error_code, old_info->client_fd);
        printf("[FATAL] Max retries (%d) exceeded for %s (fd: %d)\n",
               MAX_RETRIES, operation, old_info->client_fd);

        // 최대 재시도 초과 시 리소스 정리
        if (old_info->client_fd > 0) {
            close(old_info->client_fd);
        }
        free(old_info);
        return NULL;  // 복구 실패
    }

    // ===== 새 컨텍스트 생성 및 상태 복사 =====
    struct conn_info *new_info = calloc(1, sizeof(*new_info));
    if (!new_info) {
        log_error("calloc", errno, old_info->client_fd);
        free(old_info);
        return NULL;
    }

    // 이전 작업의 모든 상태 정보를 새 컨텍스트로 복사
    *new_info = *old_info;  // 구조체 전체 복사
    new_info->retry_count++;  // 재시도 횟수 증가

    printf("[RETRY] %s retry %d/%d (fd: %d, errno: %s)\n",
           operation, new_info->retry_count, MAX_RETRIES,
           new_info->client_fd, strerror(error_code));

    // ===== 새 SQE(Submission Queue Entry) 획득 =====
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        log_error("io_uring_get_sqe", ENOSPC, old_info->client_fd);
        free(new_info);
        free(old_info);
        return NULL;  // 큐 공간 부족으로 재시도 실패
    }

    // ===== 작업 타입에 따른 SQE 재설정 =====
    switch (new_info->type) {
        case ACCEPT:
            // ACCEPT 작업 재시도 (새 클라이언트 연결 대기)
            io_uring_prep_accept(sqe, new_info->client_fd, NULL, NULL, 0);
            break;

        case READ:
            // READ 작업 재시도 (클라이언트로부터 데이터 재수신 대기)
            io_uring_prep_read(sqe, new_info->client_fd, new_info->buffer,
                              new_info->data_size > 0 ? new_info->data_size : BUF_SIZE, 0);
            break;

        case WRITE:
            // WRITE 작업 재시도 (클라이언트에게 데이터 재전송)
            io_uring_prep_write(sqe, new_info->client_fd, new_info->buffer,
                               new_info->data_size, 0);
            break;

        default:
            fprintf(stderr, "[ERROR] Unknown operation type: %d\n", new_info->type);
            free(new_info);
            free(old_info);
            return NULL;
    }

    // 재설정된 SQE에 새 컨텍스트 연결
    io_uring_sqe_set_data(sqe, new_info);

    // 이전 컨텍스트 메모리 해제
    free(old_info);

    return new_info;  // 재시도할 새 작업 정보 반환
}

// 서버 listening 소켓 설정
int setup_listening_socket() {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        log_error("socket", errno, -1);
        exit(1);
    }

    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        log_error("setsockopt", errno, fd);
        close(fd);
        exit(1);
    }

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_addr.s_addr = INADDR_ANY,
        .sin_port = htons(PORT)
    };

    if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        log_error("bind", errno, fd);
        close(fd);
        exit(1);
    }

    if (listen(fd, SOMAXCONN) < 0) {
        log_error("listen", errno, fd);
        close(fd);
        exit(1);
    }

    return fd;
}

// 시그널 핸들러 (Graceful shutdown)
volatile sig_atomic_t running = 1;
void signal_handler(int sig) {
    printf("\n[INFO] Received signal %d, shutting down gracefully...\n", sig);
    running = 0;
}

int main() {
    // 시그널 핸들러 설정
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    printf("=== io_uring Echo Server with Enhanced Error Handling ===\n");

    int server_fd = setup_listening_socket();
    printf("[INFO] Listening socket created: fd=%d, port=%d\n", server_fd, PORT);

    // io_uring 초기화
    struct io_uring ring;
    if (io_uring_queue_init(QUEUE_DEPTH, &ring, 0) < 0) {
        log_error("io_uring_queue_init", errno, -1);
        close(server_fd);
        exit(1);
    }
    printf("[INFO] io_uring initialized with queue depth: %d\n", QUEUE_DEPTH);

    // 첫 번째 ACCEPT 요청 등록
    struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
    if (!sqe) {
        log_error("io_uring_get_sqe", ENOSPC, -1);
        io_uring_queue_exit(&ring);
        close(server_fd);
        exit(1);
    }

    struct conn_info *info = calloc(1, sizeof(*info));
    if (!info) {
        log_error("calloc", errno, -1);
        io_uring_queue_exit(&ring);
        close(server_fd);
        exit(1);
    }

    info->type = ACCEPT;
    info->client_fd = server_fd;  // server_fd 저장 (재시도용)

    io_uring_prep_accept(sqe, server_fd, NULL, NULL, 0);
    io_uring_sqe_set_data(sqe, info);

    if (io_uring_submit(&ring) < 0) {
        log_error("io_uring_submit", errno, -1);
        free(info);
        io_uring_queue_exit(&ring);
        close(server_fd);
        exit(1);
    }

    printf("[INFO] Server started successfully. Waiting for connections...\n");

    // 이벤트 처리 메인 루프
    while (running) {
        struct io_uring_cqe *cqe;
        int ret = io_uring_wait_cqe(&ring, &cqe);

        if (ret < 0) {
            log_error("io_uring_wait_cqe", -ret, -1);
            continue;
        }

        struct conn_info *data = io_uring_cqe_get_data(cqe);
        if (!data) {
            fprintf(stderr, "[ERROR] Null data in CQE\n");
            io_uring_cqe_seen(&ring, cqe);
            continue;
        }

              // ===================================================================
        // CQE(Completion Queue Entry) 결과 코드 해석 및 처리
        // ===================================================================
        if (cqe->res < 0) {
            // ===== 에러 감지 및 코드 변환 =====
            // io_uring은 실패 시 음수 errno 값을 반환, 양수로 변환 필요
            int error_code = -cqe->res;  // io_uring은 음수로 에러 반환

            // 에러 타입별 작업 이름 결정 (로깅용)
            const char *op_name = (data->type == ACCEPT) ? "ACCEPT" :
                                 (data->type == READ) ? "READ" : "WRITE";

            printf("[CQE_ERROR] Operation %s failed with errno %d: %s\n",
                   op_name, error_code, strerror(error_code));

            // ===== 에러 복구 가능성 판단 및 처리 =====
            if (is_recoverable_error(error_code)) {
                // 복구 가능한 에러: 자동 재시도 로직 실행
                printf("[RECOVERY] Attempting automatic retry for %s\n", op_name);
                resubmit_operation(&ring, data, error_code, op_name);
            } else {
                // 복구 불가능한 치명적 에러: 즉시 리소스 정리
                printf("[FATAL] Unrecoverable error in %s, cleaning up resources\n", op_name);
                log_error(op_name, error_code, data->client_fd);

                // 관련 소켓 정리 (server_fd는 제외)
                if (data->client_fd > 0 && data->client_fd != server_fd) {
                    close(data->client_fd);
                    printf("[CLEANUP] Closed fd=%d due to fatal error\n", data->client_fd);
                }
                free(data);  // 실패한 작업 컨텍스트 메모리 해제
            }

            // 완료된 CQE 처리 완료 표시 및 재시도 요청들 제출
            io_uring_cqe_seen(&ring, cqe);
            io_uring_submit(&ring);
            continue;  // 다음 이벤트 대기
        }

              // ===================================================================
        // 정상 처리 로직 - 에러 없이 성공한 작업들
        // ===================================================================
        if (data->type == ACCEPT) {
            // ===== 클라이언트 연결 수락 성공 처리 =====
            int client_fd = cqe->res;  // 새로 생성된 클라이언트 소켓 fd
            printf("[CONNECT] New client connected successfully: fd=%d\n", client_fd);

            // ===== 클라이언트 소켓 설정 =====
            // 논블로킹 모드로 설정하여 io_uring과의 호환성 확보
            int flags = fcntl(client_fd, F_GETFL, 0);
            if (flags >= 0) {
                fcntl(client_fd, F_SETFL, flags | O_NONBLOCK);
                printf("[CONFIG] Set fd=%d to non-blocking mode\n", client_fd);
            }

            // ===== 새 클라이언트용 첫 READ 요청 준비 =====
            // 연결된 클라이언트로부터 데이터 수신 대기 시작
            struct io_uring_sqe *read_sqe = io_uring_get_sqe(&ring);
            struct conn_info *read_info = calloc(1, sizeof(*read_info));
            if (read_info && read_sqe) {
                // READ 작업 컨텍스트 설정
                read_info->type = READ;              // 요청 타입: READ
                read_info->client_fd = client_fd;    // 대상 클라이언트 fd
                read_info->data_size = BUF_SIZE;     // 버퍼 크기 저장

                // READ 요청 설정 (클라이언트 데이터 수신 대기)
                io_uring_prep_read(read_sqe, client_fd, read_info->buffer, BUF_SIZE, 0);
                io_uring_sqe_set_data(read_sqe, read_info);
                printf("[READY] Prepared READ operation for fd=%d\n", client_fd);
            } else {
                // READ 요청 준비 실패 시 클라이언트 연결 종료
                log_error("read preparation", ENOMEM, client_fd);
                if (read_info) free(read_info);
                close(client_fd);
                printf("[ERROR] Failed to prepare READ for fd=%d, connection closed\n", client_fd);
            }

            // ===== 다음 클라이언트를 위한 ACCEPT 요청 재등록 =====
            // 서버는 항상 새로운 클라이언트 연결을 대기해야 함
            struct io_uring_sqe *accept_sqe = io_uring_get_sqe(&ring);
            struct conn_info *accept_info = calloc(1, sizeof(*accept_info));
            if (accept_info && accept_sqe) {
                // ACCEPT 작업 컨텍스트 설정
                accept_info->type = ACCEPT;           // 요청 타입: ACCEPT
                accept_info->client_fd = server_fd;   // listening 소켓 fd

                // 새 ACCEPT 요청 설정 (다음 클라이언트 대기)
                io_uring_prep_accept(accept_sqe, server_fd, NULL, NULL, 0);
                io_uring_sqe_set_data(accept_sqe, accept_info);
                printf("[READY] Re-registered ACCEPT operation for new connections\n");
            } else {
                // ACCEPT 재등록 실패 (치명적 에러)
                log_error("accept preparation", ENOMEM, -1);
                if (accept_info) free(accept_info);
            }

            free(data);  // 완료된 ACCEPT 작업 컨텍스트 메모리 해제
        }
          else if (data->type == READ) {
            // ===== 클라이언트 데이터 수신 성공 처리 =====
            int bytes = cqe->res;  // 실제 수신된 바이트 수

            // ===== 클라이언트 연결 종료 감지 (EOF) =====
            if (bytes == 0) {
                printf("[DISCONNECT] Client gracefully disconnected: fd=%d\n", data->client_fd);
                close(data->client_fd);  // 클라이언트 소켓 정리
                free(data);              // READ 작업 컨텍스트 메모리 해제
                printf("[CLEANUP] Resources cleaned up for disconnected fd=%d\n", data->client_fd);
            } else {
                // ===== 데이터 수신 성공 - 에코 응답 준비 =====
                printf("[RECEIVE] Received %d bytes from fd=%d: %.*s\n",
                       bytes, data->client_fd, bytes, data->buffer);

                // 에코 WRITE 요청 준비 (수신된 데이터를 다시 클라이언트에게 전송)
                struct io_uring_sqe *write_sqe = io_uring_get_sqe(&ring);
                struct conn_info *write_info = calloc(1, sizeof(*write_info));
                if (write_info && write_sqe) {
                    // WRITE 작업 컨텍스트 설정
                    write_info->type = WRITE;                 // 요청 타입: WRITE
                    write_info->client_fd = data->client_fd; // 대상 클라이언트 fd
                    write_info->data_size = bytes;           // 전송할 데이터 크기
                    memcpy(write_info->buffer, data->buffer, bytes);  // 데이터 복사

                    // WRITE 요청 설정 (에코 전송)
                    io_uring_prep_write(write_sqe, data->client_fd,
                                      write_info->buffer, bytes, 0);
                    io_uring_sqe_set_data(write_sqe, write_info);

                    printf("[SEND] Prepared echo operation: %d bytes to fd=%d\n", bytes, data->client_fd);
                } else {
                    log_error("write preparation", ENOMEM, data->client_fd);
                    if (write_info) free(write_info);
                    printf("[ERROR] Failed to prepare WRITE for fd=%d\n", data->client_fd);
                }

                // ===== 다음 데이터 수신을 위한 READ 요청 즉시 등록 (파이프라이닝) =====
                // 현재 데이터 처리와 병행하여 다음 데이터 수신 대기 시작
                struct io_uring_sqe *next_read_sqe = io_uring_get_sqe(&ring);
                struct conn_info *next_read_info = calloc(1, sizeof(*next_read_info));
                if (next_read_info && next_read_sqe) {
                    // 다음 READ 작업 컨텍스트 설정
                    next_read_info->type = READ;              // 요청 타입: READ
                    next_read_info->client_fd = data->client_fd;  // 동일 클라이언트
                    next_read_info->data_size = BUF_SIZE;     // 버퍼 크기 저장

                    // 다음 READ 요청 설정 (지속적인 데이터 수신 대기)
                    io_uring_prep_read(next_read_sqe, data->client_fd,
                                      next_read_info->buffer, BUF_SIZE, 0);
                    io_uring_sqe_set_data(next_read_sqe, next_read_info);
                    printf("[PIPELINE] Registered next READ operation for fd=%d (pipelining)\n", data->client_fd);
                } else {
                    log_error("next read preparation", ENOMEM, data->client_fd);
                    if (next_read_info) free(next_read_info);
                    printf("[ERROR] Failed to prepare next READ for fd=%d\n", data->client_fd);
                }

                free(data);  // 현재 READ 작업 컨텍스트 메모리 해제
            }
        }
        else if (data->type == WRITE) {
            // ===== 에코 전송 완료 처리 =====
            int bytes_sent = cqe->res;  // 실제 전송된 바이트 수
            printf("[COMPLETE] Echo transmission completed: %d bytes sent to fd=%d\n",
                   bytes_sent, data->client_fd);

            // WRITE 작업 성공 시 별도의 후처리 불필요
            // 데이터는 이미 클라이언트에게 성공적으로 전송됨
            free(data);  // WRITE 작업 컨텍스트 메모리 해제
            printf("[CLEANUP] WRITE operation context cleaned up for fd=%d\n", data->client_fd);
        }

        // ===================================================================
        // 이벤트 처리 완료 및 큐 정리
        // ===================================================================

        // 완료된 CQE 처리를 io_uring에 알림 (CQE 소비)
        // 이 호출을 통해 해당 CQE가 재사용될 수 있음
        io_uring_cqe_seen(&ring, cqe);

        // 대기 중인 모든 SQE(Submission Queue Entry)들을 커널에 제출
        // 새로 등록된 재시도 요청들도 이 시점에서 함께 제출됨
        if (io_uring_submit(&ring) < 0) {
            log_error("io_uring_submit", errno, -1);
            printf("[ERROR] Failed to submit pending operations to kernel\n");
        }
    }

    // ===================================================================
// 프로그램 종료 및 리소스 정리
// ===================================================================

    // 그레이스풀 서버 종료 절차
    printf("[INFO] Initiating graceful server shutdown...\n");

    // io_uring 리소스 해제 (메모리 및 커널 자원 정리)
    io_uring_queue_exit(&ring);
    printf("[CLEANUP] io_uring resources released\n");

    // 서버 listening 소켓 닫기
    close(server_fd);
    printf("[CLEANUP] Server listening socket closed\n");

    printf("[SUCCESS] Server shutdown completed successfully.\n");
    return 0;
}