#include <liburing.h>
#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>

#define BUF_SIZE 4096

int main() {
    struct io_uring ring;
    struct io_uring_sqe *sqe;
    struct io_uring_cqe *cqe;
    char buf[BUF_SIZE];

    // 1️ 링 초기화 (setup)
    io_uring_queue_init(8, &ring, 0);  // 동시에 최대 8개 요청 가능

    // 2️ SQE 준비 (readv)
    int fd = open("input.txt", O_RDONLY); // input 파일 읽기 전용으로 열기, 파일디스크립터 반환
    struct iovec iov = { 
        .iov_base = buf, .iov_len = sizeof(buf) 
    }; // 구조체 설정 - iov_base= 버퍼 주소 , .iov_len= 버퍼 크기

    sqe = io_uring_get_sqe(&ring);
    io_uring_prep_readv(sqe, fd, &iov, 1, 0); // readv 요청 등록
    // 이 파일의 0번째 위치부터 buf 데이터 읽어와라

    // 3️ 제출 (submit)
    io_uring_submit(&ring);

    // 4️ 완료 대기 (CQE)
    io_uring_wait_cqe(&ring, &cqe);
    printf("Read %d bytes\n", cqe->res);

    // 5️ 완료 보고 후 자원 정리
    io_uring_cqe_seen(&ring, cqe);
    io_uring_queue_exit(&ring);
    close(fd);
}
