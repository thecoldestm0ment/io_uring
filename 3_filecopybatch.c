#include <liburing.h>
#include <sys/uio.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

#define BUF_SIZE     4096
#define QUEUE_DEPTH  64
#define BATCH_SIZE   16   // 한 번에 보낼 read 요청 개수

enum {
    OP_READ = 0,
    OP_WRITE = 1
};

struct io_data {
    off_t offset;
    int type;
    struct iovec iov;
};

// 메모리 정리를 위한 구조체
struct cleanup_context {
    struct io_data **pending_data;
    int pending_count;
    int pending_capacity;
};

// 메모리 정리 함수
void cleanup_pending_data(struct cleanup_context *ctx) {
    if (!ctx) return;

    for (int i = 0; i < ctx->pending_count; i++) {
        if (ctx->pending_data[i]) {
            if (ctx->pending_data[i]->iov.iov_base) {
                free(ctx->pending_data[i]->iov.iov_base);
            }
            free(ctx->pending_data[i]);
        }
    }
    free(ctx->pending_data);
    ctx->pending_data = NULL;
    ctx->pending_count = 0;
    ctx->pending_capacity = 0;
}

// cleanup_context에 데이터 추가
int add_pending_data(struct cleanup_context *ctx, struct io_data *data) {
    if (ctx->pending_count >= ctx->pending_capacity) {
        int new_capacity = ctx->pending_capacity == 0 ? 16 : ctx->pending_capacity * 2;
        struct io_data **new_data = realloc(ctx->pending_data,
                                          new_capacity * sizeof(struct io_data*));
        if (!new_data) {
            return -1;
        }
        ctx->pending_data = new_data;
        ctx->pending_capacity = new_capacity;
    }

    ctx->pending_data[ctx->pending_count++] = data;
    return 0;
}

// cleanup_context에서 데이터 제거
void remove_pending_data(struct cleanup_context *ctx, struct io_data *data) {
    for (int i = 0; i < ctx->pending_count; i++) {
        if (ctx->pending_data[i] == data) {
            // 마지막 요소와 교체
            ctx->pending_data[i] = ctx->pending_data[ctx->pending_count - 1];
            ctx->pending_count--;
            return;
        }
    }
}

int main(int argc, char *argv[]) {
    struct io_uring ring = {0};
    int in_fd = -1, out_fd = -1;
    struct cleanup_context cleanup_ctx = {0};
    int ret = 1;

    if (argc < 3) {
        fprintf(stderr, "Usage: %s <src> <dst>\n", argv[0]);
        return 1;
    }

    char *src = argv[1];
    char *dst = argv[2];

    in_fd = open(src, O_RDONLY);
    if (in_fd < 0) {
        fprintf(stderr, "Failed to open source file '%s': %s\n", src, strerror(errno));
        goto out;
    }

    out_fd = open(dst, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out_fd < 0) {
        fprintf(stderr, "Failed to open destination file '%s': %s\n", dst, strerror(errno));
        goto out;
    }

    if (io_uring_queue_init(QUEUE_DEPTH, &ring, 0) < 0) {
        fprintf(stderr, "io_uring_queue_init failed: %s\n", strerror(errno));
        goto out;
    }

    off_t next_offset = 0;
    long long total_copied = 0;

    int inflight = 0;       // 처리중인 요청 수
    int read_eof = 0;       // 파일 끝났는지

    while (inflight > 0 || !read_eof) {

        // READ 요청을 배치로 생성
        int submitted_reads = 0;

        while (!read_eof && inflight < QUEUE_DEPTH && submitted_reads < BATCH_SIZE) {

            struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
            if (!sqe) break;

            struct io_data *data = malloc(sizeof(*data));
            if (!data) {
                fprintf(stderr, "malloc(io_data) failed: %s\n", strerror(errno));
                goto out;
            }

            data->offset = next_offset;
            data->type = OP_READ;

            data->iov.iov_base = malloc(BUF_SIZE);
            if (!data->iov.iov_base) {
                fprintf(stderr, "malloc(buf) failed: %s\n", strerror(errno));
                free(data);
                goto out;
            }
            data->iov.iov_len = BUF_SIZE;

            // cleanup_context에 추가하여 메모리 누수 방지
            if (add_pending_data(&cleanup_ctx, data) < 0) {
                fprintf(stderr, "Failed to track allocated memory\n");
                free(data->iov.iov_base);
                free(data);
                goto out;
            }

            io_uring_prep_readv(sqe, in_fd, &data->iov, 1, data->offset);
            io_uring_sqe_set_data(sqe, data);

            next_offset += BUF_SIZE;
            inflight++;
            submitted_reads++;
        }

        // READ 배치 제출
        if (submitted_reads > 0) {
            int submit_ret = io_uring_submit(&ring);
            if (submit_ret < 0) {
                fprintf(stderr, "io_uring_submit(read batch) failed: %s\n", strerror(-submit_ret));
                goto out;
            } else if (submit_ret != submitted_reads) {
                fprintf(stderr, "Warning: only %d of %d read requests submitted\n", submit_ret, submitted_reads);
            }
        }

        // 완료된 요청(CQE) 처리
        struct io_uring_cqe *cqe;

        // 첫 cqe는 기다림
        int wait_ret = io_uring_wait_cqe(&ring, &cqe);
        if (wait_ret < 0) {
            fprintf(stderr, "io_uring_wait_cqe failed: %s\n", strerror(-wait_ret));
            goto out;
        }

        // 완료된 cqe 모두 처리
        do {
            struct io_data *data = io_uring_cqe_get_data(cqe);
            int res = cqe->res;
            io_uring_cqe_seen(&ring, cqe);
            inflight--;

            if (data == NULL) {
                fprintf(stderr, "Warning: CQE with no user data\n");
                continue;
            }

            if (res < 0) {
                fprintf(stderr, "%s error at offset %lld: %s\n",
                        data->type == OP_READ ? "read" : "write",
                        (long long)data->offset, strerror(-res));
                remove_pending_data(&cleanup_ctx, data);
                free(data->iov.iov_base);
                free(data);
                goto out;
            }

            if (data->type == OP_READ) {

                if (res == 0) {
                    // EOF
                    read_eof = 1;
                    remove_pending_data(&cleanup_ctx, data);
                    free(data->iov.iov_base);
                    free(data);
                    continue;
                }

                // WRITE 준비
                data->iov.iov_len = res;
                data->type = OP_WRITE;

                struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
                if (!sqe) {
                    fprintf(stderr, "Failed to get SQE for write at offset %lld\n",
                            (long long)data->offset);
                    remove_pending_data(&cleanup_ctx, data);
                    free(data->iov.iov_base);
                    free(data);
                    goto out;
                }

                io_uring_prep_writev(sqe, out_fd, &data->iov, 1, data->offset);
                io_uring_sqe_set_data(sqe, data);

                inflight++;

            } else {
                // WRITE 완료
                total_copied += res;
                remove_pending_data(&cleanup_ctx, data);
                free(data->iov.iov_base);
                free(data);
            }

        } while (io_uring_peek_cqe(&ring, &cqe) == 0);

        // WRITE SQE들 제출 (더 이상 pending_writes 변수 필요 없음)
        // WRITE SQE들은 READ 완료 후 바로 제출되므로 별도 배치가 필요 없음
    }

    printf("Successfully copied %lld bytes from %s to %s\n", total_copied, src, dst);
    ret = 0;

out:
    // 할당된 모든 메모리 정리
    cleanup_pending_data(&cleanup_ctx);

    // 리소스 정리
    if (ring.ring_fd >= 0) {
        io_uring_queue_exit(&ring);
    }
    if (in_fd >= 0) {
        close(in_fd);
    }
    if (out_fd >= 0) {
        close(out_fd);
    }

    return ret;
}
