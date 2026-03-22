#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <liburing.h>

#define QUEUE_DEPTH 256
#define BUF_SIZE 1024

// 요청 타입 구분용
enum {
    OP_ACCEPT,
    OP_READ,
    OP_WRITE
};

// 각 요청마다 붙일 컨텍스트 정보
typedef struct {
    int fd;
    int type;
    char buffer[BUF_SIZE];
} Request;

// SQE 등록 헬퍼 함수 (재등록 시 사용)
void add_read_request(struct io_uring *ring, int fd, Request *req) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        fprintf(stderr, "SQE full\n");
        return;
    }
    
    req->fd = fd;
    req->type = OP_READ;
    
    io_uring_prep_read(sqe, fd, req->buffer, BUF_SIZE, 0);
    io_uring_sqe_set_data(sqe, req); // CQE에서 다시 꺼내 쓰려고 포인터 저장
    io_uring_submit(ring);
}

void handle_error(int res) {
    // res는 음수 값으로 반환됨 (예: -EACCES)
    // -res를 하면 양수 errno 코드가 됨
    fprintf(stderr, "Error: %s (code: %d)\n", strerror(-res), -res);
}

int main() {
    struct io_uring ring;
    io_uring_queue_init(QUEUE_DEPTH, &ring, 0);

    // ... (여기서 초기 Accept 요청 등록 로직 생략) ...

    struct io_uring_cqe *cqe;
    
    // 메인 이벤트 루프
    while (1) {
        // 1. 완료된 작업 기다림 (Blocking)
        int ret = io_uring_wait_cqe(&ring, &cqe);
        if (ret < 0) {
            perror("io_uring_wait_cqe");
            break;
        }

        // user_data로 요청 정보 복원
        Request *req = (Request *)io_uring_cqe_get_data(cqe);
        
        // 2. 결과 코드(res) 확인 - 핵심!
        if (cqe->res < 0) {
            // 에러 발생 상황
            handle_error(cqe->res);

            // 에러별 처리 로직
            if (cqe->res == -EAGAIN || cqe->res == -EINTR) {
                // 일시적 에러면 다시 재등록 (Retry)
                printf("Transient error, retrying...\n");
                add_read_request(&ring, req->fd, req); 
            } else {
                // 치명적 에러 (연결 끊김 등) -> 자원 해제
                printf("Fatal error, closing socket.\n");
                close(req->fd);
                free(req);
            }
        } else {
            // 3. 성공 상황 (res >= 0)
            // res는 읽거나 쓴 바이트 수
            
            if (req->type == OP_READ) {
                if (cqe->res == 0) {
                    // EOF (클라이언트가 연결 끊음)
                    close(req->fd);
                    free(req);
                } else {
                    // 읽기 성공 -> 쓰기 요청 등록 (Echo)
                    // ... (쓰기 등록 로직 생략) ...
                    // 쓰기가 끝나면 다시 add_read_request를 호출해서 순환
                }
            }
        }

        // 처리가 끝난 CQE는 반드시 반환해야 함
        io_uring_cqe_seen(&ring, cqe);
    }

    io_uring_queue_exit(&ring);
    return 0;
}