#ifndef SOFTVERBS_H
#define SOFTVERBS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* C99, x86-64, default struct packing and C calling convention.
 * All handles are opaque, process-local and scoped to a single open session.
 * No caller pointer is retained. For the duration of each call provide valid,
 * aligned, non-overlapping storage for the indicated number of elements.
 * Initialize every field, including reserved zeros. Outputs change on success
 * only. Never unload the library until all calls and sessions have ended. */
typedef uint64_t sv_context;
typedef uint64_t sv_mr;
typedef uint64_t sv_cq;
typedef uint64_t sv_qp;

#define SV_ABI_VERSION UINT32_C(1)
#define SV_MAX_BATCH 64
#define SV_MAX_SGE 32
#define SV_MAX_CQ_DEPTH 4096
#define SV_MAX_MR_BYTES UINT32_C(8388608)
#define SV_MAX_TRANSFER UINT32_C(4194304)

enum sv_status {
    SV_OK = 0, SV_LOCAL_ACCESS = 1, SV_REMOTE_ACCESS = 2, SV_INVALID_STATE = 3,
    SV_RNR = 4, SV_LOCAL_LENGTH = 5, SV_QUEUE_FULL = 6, SV_BAD_OPCODE = 7,
    SV_INVALID_ARGUMENT = -1, SV_INVALID_HANDLE = -2, SV_TIMEOUT = -3,
    SV_IO = -4, SV_PANIC = -5
};
enum sv_access {
    SV_LOCAL_WRITE = 1, SV_REMOTE_READ = 2, SV_REMOTE_WRITE = 4,
    SV_REMOTE_ATOMIC = 8, SV_ACCESS_ALL = 15
};
enum sv_opcode {
    SV_SEND = 1, SV_RECV = 2, SV_WRITE = 3, SV_WRITE_WITH_IMM = 4,
    SV_READ = 5, SV_CAS = 14, SV_FAA = 15
};
enum sv_wc_flags { SV_WC_WITH_IMM = 1 };

typedef struct sv_wr {
    uint64_t wr_id;
    sv_mr local_mr;
    uint64_t local_offset;
    sv_mr remote_mr;
    uint64_t remote_offset;
    uint64_t compare_add; /* CAS expected word, or wrapping FAA increment */
    uint64_t swap;        /* CAS replacement */
    uint32_t len;
    uint32_t opcode;
    uint32_t immediate;
    uint32_t reserved;
} sv_wr;

typedef struct sv_sge {
    sv_mr mr;
    uint64_t offset;
    uint32_t len;
    uint32_t reserved;
} sv_sge;

typedef struct sv_wc {
    uint64_t wr_id;
    sv_qp qp;
    uint32_t opcode;
    int32_t status;
    uint32_t bytes;
    uint32_t flags;
    uint32_t immediate; /* valid when flags includes SV_WC_WITH_IMM */
    uint32_t reserved;
} sv_wc;

uint32_t sv_abi_version(void);
const char *sv_strerror(int32_t code); /* static storage, never free */

/* sv_open starts a private SRD2 responder on a real shared-memory channel.
 * For separate processes start the blocking server first, then open the
 * same name on the client. Name is 1..96 ASCII letters, digits or underscores
 * with no trailing NUL included in name_len. Use only trusted local peers. */
int32_t sv_open(sv_context *out);
int32_t sv_serve_shm(const char *name, uint32_t name_len, uint32_t access);
int32_t sv_open_shm(const char *name, uint32_t name_len, sv_context *out);
int32_t sv_close(sv_context ctx);

/* Separate zeroed local and peer allocations. All offsets are in bytes.
 * Copy at most SV_MAX_TRANSFER per call. sv_mr_write needs SV_LOCAL_WRITE.
 * Remote access goes through work requests. A posted receive pins its MR. */
int32_t sv_reg_mr(sv_context ctx, uint32_t len, uint32_t access, sv_mr *out);
int32_t sv_reg_remote_mr(sv_context ctx, uint32_t len, uint32_t access, sv_mr *out);
int32_t sv_dereg_mr(sv_context ctx, sv_mr mr);
int32_t sv_mr_write(sv_context ctx, sv_mr mr, uint64_t offset, const void *data, uint32_t len);
int32_t sv_mr_read(sv_context ctx, sv_mr mr, uint64_t offset, void *data, uint32_t len);

int32_t sv_create_cq(sv_context ctx, uint32_t depth, sv_cq *out);
int32_t sv_destroy_cq(sv_context ctx, sv_cq cq);
int32_t sv_create_qp(sv_context ctx, sv_cq send_cq, sv_cq recv_cq, sv_qp *out);
int32_t sv_destroy_qp(sv_context ctx, sv_qp qp);

/* Post 1..64 WRs. For SEND, READ, WRITE, WRITE_WITH_IMM, CAS and FAA use
 * sv_post_send*. CAS/FAA return the old little-endian word at local_offset.
 * Both offsets must be 8-byte aligned and len must be 8 for atomics.
 * For SV_RECV set wr_id, remote_mr, remote_offset and len. The peer needs
 * both LOCAL_WRITE and REMOTE_WRITE. SEND and WRITE_WITH_IMM each consume
 * one receive on success. Only SEND writes the receive buffer.
 *
 * Successful data submission queues one send WC per WR, including failed
 * WRs with zero bytes. Inspect each status. Receive admission is all-or-none.
 * Room for all possible completions is checked before execution. A shared
 * CQ receives the send list first, then successful receives in FIFO order.
 * On SV_IO or SV_PANIC close the session. Effects may be indeterminate. */
int32_t sv_post_send(sv_context ctx, sv_qp qp, const sv_wr *wr);
int32_t sv_post_recv(sv_context ctx, sv_qp qp, const sv_wr *wr);
int32_t sv_post_send_batch(sv_context ctx, sv_qp qp, const sv_wr *wrs, uint32_t count);
int32_t sv_post_recv_batch(sv_context ctx, sv_qp qp, const sv_wr *wrs, uint32_t count);

/* One WR, 1..32 entries. Send SGEs replace the local MR and offset and
 * must sum to wr->len. Receive SGEs identify buffers on the peer. */
int32_t sv_post_sendv(sv_context ctx, sv_qp qp, const sv_wr *wr,
                      const sv_sge *list, uint32_t count);
int32_t sv_post_recvv(sv_context ctx, sv_qp qp, uint64_t wr_id,
                      const sv_sge *list, uint32_t count);

/* Poll writes up to capacity WCs and sets *count, including zero when empty.
 * Wait consumes one WC or returns SV_TIMEOUT. Zero milliseconds never sleeps.
 * Closing a session or destroying a free CQ wakes waiters with INVALID_HANDLE.
 * Drain completions and consume posted receives before destroying a QP.
 * sv_close also supports forced teardown and discards outstanding work. */
int32_t sv_poll_cq(sv_context ctx, sv_cq cq, sv_wc *out, uint32_t capacity, uint32_t *count);
int32_t sv_wait_cq(sv_context ctx, sv_cq cq, uint32_t timeout_ms, sv_wc *out);

#ifdef __cplusplus
}
#endif
#endif
