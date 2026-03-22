#include <liburing.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define BUF_SIZE 4096

// 파일 복사 예제

int main(int argc, char *argv[]) {

    // 프로그램 실행 시 필요한 인자가 부족하면 사용법 출력 후 종료
    if (argc < 3) { 
        fprintf(stderr, "Usage: %s <src> <dst>\n", argv[0]); 
        return 1;
    }

    // 원본 파일명과 복사할 파일명을 인자에서 가져오기
    char *src = argv[1]; 
    char *dst = argv[2]; 

    // O_CREAT: 파일 없으면 새로 생성, O_TRUNC: 기존 내용 삭제 후 새로 작성
    int in_fd = open(src, O_RDONLY); // 원본 파일 디스크립터(읽기전용)
    int out_fd = open(dst, O_WRONLY | O_CREAT | O_TRUNC, 0644); // 대상 파일 디스크립터(쓰기전용)

    // open() 실패 시 에러 출력 후 종료
    if (in_fd < 0 || out_fd < 0) { 
        perror("open"); 
        return 1;
    }

    // io_uring 메인 구조체 선언
    struct io_uring ring;

    // io_uring 초기화 (엔트리 8개 → 한 번에 8개의 I/O 요청 가능)
    // 내부적으로 io_uring_setup + mmap을 호출하여 SQ/CQ 링 버퍼를 커널과 공유함
    io_uring_queue_init(8, &ring, 0);

    // 실제 데이터를 담을 버퍼 선언 (4KB)
    char buf[BUF_SIZE];

    // iovec 구조체 설정: 입출력 버퍼 정보를 담아 커널에 알려주는 구조체
    struct iovec iov = {
        .iov_base = buf,             // 버퍼 시작 주소
        .iov_len = sizeof(buf)       // 버퍼 크기 (4096 bytes)
    };

    off_t offset = 0; // 파일 오프셋(복사 추적)
    ssize_t bytes_read = 0; // 읽은 바이트 수 저장
    struct io_uring_sqe *sqe;
    struct io_uring_cqe *cqe;

    // 메인 루프
    while(1){

        // read용 새로운 SQE 한개 가져오기
        sqe = io_uring_get_sqe(&ring);
        if(!sqe){ 
            fprintf(stderr,"Failed to get SQE for read\n");
            break; // SQE 없으면 오류메세지 출력
        }

        iov.iov_len = BUF_SIZE;

        // 원본 fd, &읽어올 버퍼정보, iovec 개수, 읽기시작할 위치
        io_uring_prep_readv(sqe, in_fd, &iov, 1, offset);

        // 커널에 SQE 제출

        if (io_uring_submit(&ring) < 0) {
            fprintf(stderr, "io_uring_submit(read) failed\n");
            break;
        }
        if (io_uring_wait_cqe(&ring, &cqe) < 0) {
            fprintf(stderr, "io_uring_wait_cqe(read) failed\n");
            break;
        }
        bytes_read = cqe -> res; // 읽은 바이트 수 또는 에러코드
        io_uring_cqe_seen(&ring, cqe); // CQ head 한칸 증가

        // EOF(0) 또는 에러(음수)면 루프 종료
        if (bytes_read <= 0) {
            if (bytes_read < 0)
                fprintf(stderr, "read error: %zd\n", bytes_read);
            break; // // bytes_read == 0 이면 정상 EOF
        }

        // write용 새 SQE 가져오기
        sqe = io_uring_get_sqe(&ring);

        if (!sqe) {
            fprintf(stderr, "Failed to get SQE for write\n");
            break;
        }

        iov.iov_len = bytes_read; // 쓸 데이터 길이 방금 읽은 bytes_read만큼
        io_uring_prep_writev(sqe, out_fd, &iov, 1, offset);

        if (io_uring_submit(&ring) < 0) {
            fprintf(stderr, "io_uring_submit(write) failed\n");
            break; // 제출 실패
        }
        if (io_uring_wait_cqe(&ring, &cqe) < 0) {
            fprintf(stderr, "io_uring_wait_cqe(write) failed\n");
            break;
        }
        if (cqe->res < 0) {
            fprintf(stderr, "write error: %d\n", cqe->res);
            io_uring_cqe_seen(&ring, cqe);
            break;
        }
        // CQE 소비 완료
        io_uring_cqe_seen(&ring, cqe);

        // 이번에 읽고 쓴 만큼 offset을 앞으로 이동
        offset += bytes_read;
    }

    // io_uring 자원 해제
    io_uring_queue_exit(&ring);
    close(in_fd);
    close(out_fd);
    // 최종 결과 출력
    printf("Copied %ld bytes from %s to %s\n", (long)offset, src, dst);

    return 0;
}
