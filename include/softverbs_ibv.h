/* SPDX-License-Identifier: MIT OR Apache-2.0 */
#ifndef SOFTVERBS_IBV_H
#define SOFTVERBS_IBV_H
/* Small C99 source adapter for softverbs RC sessions, not the binary ABI of
 * a system libibverbs. Use this header instead of <infiniband/verbs.h>.
 * All functions below are exported by softverbs.dll / libsoftverbs.so.
 *
 * A device uses real SRD2 loopback transport. The software client provisions
 * the peer's receive and RDMA buffers. Registered application memory is
 * borrowed, never owned, until ibv_dereg_mr. Keep each buffer and object live
 * and do not modify object fields, close objects concurrently with their use,
 * or access active data ranges before completion. Opaque pointers are valid
 * only until successful destruction. WR and SGE descriptors may be reused
 * when post returns. Zero-initialize all descriptors and use disjoint
 * input/output storage. Keys and transport addresses are scoped to this adapter.
 *
 * New RC QPs are ready for self-loopback. Optionally use IBV_QP_DEST_QPN to
 * connect two QPs in the same context. Each side uses its own PD and receive
 * CQ. All sends finish the transport transaction before returning. CQ events
 * can be awaited concurrently. This adapter copies registered byte ranges
 * to/from SRD2 storage and does not pin application pages or expose an RNIC.
 * The external responder must permit SV_ACCESS_ALL for the internal mirrors.
 * The adapter checks user MR rights independently. Drain receives, WCs and
 * events before destroying QPs/CQs, release all children before their parent.
 * QP caps allow up to 64 WRs and 32 SGEs per WR, no inline data. Each SGE
 * is nonempty, total payload <=4 MiB. An atomic needs one aligned 8-byte
 * segment and aligned offsets. Invalid atomic keys, permissions, length or
 * address complete with a zero-byte error WC. Invalid descriptor shapes are
 * rejected by post with bad_wr. QPs may share a receive FIFO in the same
 * protection domain. Post to the SRQ instead of each attached QP. The
 * receiver CQ and qp_num are those of the QP consuming the FIFO head.
 * ERR flushes private receives to the receive CQ in order. Drain WCs
 * before RESET, then enter INIT, RTR and RTS. A shared FIFO survives ERR.
 * RESET resets the destination to self. Use IBV_QP_DEST_QPN to rebind.
 *
 * Object creation returns NULL on failure. Post returns a positive error
 * number and the first bad WR, queued prefixes remain committed. Poll returns
 * a count or a negative error. Get-event returns 0 or -1 with errno set.
 * Other int functions return 0 or a positive error number. */
#include "softverbs.h"
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

struct ibv_device;
struct ibv_context { struct ibv_device *device; int num_comp_vectors; };
struct ibv_pd { struct ibv_context *context; uint32_t handle; };
struct ibv_mr {
    struct ibv_context *context;
    struct ibv_pd *pd;
    void *addr;
    size_t length;
    uint32_t handle, lkey, rkey;
};
struct ibv_comp_channel {
    struct ibv_context *context;
    int fd; /* -1, use ibv_get_cq_event instead of OS fd operations */
};
struct ibv_cq {
    struct ibv_context *context;
    struct ibv_comp_channel *channel;
    void *cq_context;
    uint32_t handle;
    int cqe;
};
enum ibv_qp_type { IBV_QPT_RC=2 };
enum ibv_qp_state { IBV_QPS_RESET=0, IBV_QPS_INIT=1, IBV_QPS_RTR=2, IBV_QPS_RTS=3, IBV_QPS_ERR=6 };
enum ibv_qp_attr_mask { IBV_QP_STATE=1, IBV_QP_DEST_QPN=1<<20 };
struct ibv_qp_attr { enum ibv_qp_state qp_state; uint32_t dest_qp_num; };
struct ibv_qp_cap {
    uint32_t max_send_wr, max_recv_wr, max_send_sge, max_recv_sge, max_inline_data;
};
struct ibv_srq {
    struct ibv_context *context;
    void *srq_context;
    struct ibv_pd *pd;
    uint32_t handle;
};
struct ibv_srq_attr { uint32_t max_wr, max_sge, srq_limit; };
struct ibv_srq_init_attr { void *srq_context; struct ibv_srq_attr attr; };
enum ibv_srq_attr_mask { IBV_SRQ_LIMIT=2 };
struct ibv_qp_init_attr {
    void *qp_context;
    struct ibv_cq *send_cq, *recv_cq;
    struct ibv_srq *srq; /* optional, receive caps come from the pool */
    struct ibv_qp_cap cap;
    enum ibv_qp_type qp_type;
    int sq_sig_all;
};
struct ibv_qp {
    struct ibv_context *context;
    void *qp_context;
    struct ibv_pd *pd;
    struct ibv_cq *send_cq, *recv_cq;
    uint32_t handle, qp_num;
    enum ibv_qp_state state;
    enum ibv_qp_type qp_type;
};
enum ibv_access_flags {
    IBV_ACCESS_LOCAL_WRITE=1, IBV_ACCESS_REMOTE_WRITE=2,
    IBV_ACCESS_REMOTE_READ=4, IBV_ACCESS_REMOTE_ATOMIC=8
};
enum ibv_wr_opcode {
    IBV_WR_RDMA_WRITE=0, IBV_WR_RDMA_WRITE_WITH_IMM=1, IBV_WR_SEND=2,
    IBV_WR_RDMA_READ=4, IBV_WR_ATOMIC_CMP_AND_SWP=5, IBV_WR_ATOMIC_FETCH_AND_ADD=6
};
enum ibv_send_flags { IBV_SEND_FENCE=1, IBV_SEND_SIGNALED=2, IBV_SEND_SOLICITED=4 };
enum ibv_wc_status {
    IBV_WC_SUCCESS=0, IBV_WC_LOC_LEN_ERR=1, IBV_WC_LOC_QP_OP_ERR=2,
    IBV_WC_LOC_PROT_ERR=4, IBV_WC_WR_FLUSH_ERR=5, IBV_WC_REM_ACCESS_ERR=10,
    IBV_WC_RNR_RETRY_EXC_ERR=13, IBV_WC_GENERAL_ERR=21
};
enum ibv_wc_opcode {
    IBV_WC_SEND=0, IBV_WC_RDMA_WRITE=1, IBV_WC_RDMA_READ=2,
    IBV_WC_COMP_SWAP=3, IBV_WC_FETCH_ADD=4, IBV_WC_RECV=128,
    IBV_WC_RECV_RDMA_WITH_IMM=129
};
enum ibv_wc_flags { IBV_WC_WITH_IMM=2 };

struct ibv_sge { uint64_t addr; uint32_t length, lkey; };
struct ibv_recv_wr {
    uint64_t wr_id;
    struct ibv_recv_wr *next;
    struct ibv_sge *sg_list;
    int num_sge;
};
struct ibv_send_wr {
    uint64_t wr_id;
    struct ibv_send_wr *next;
    struct ibv_sge *sg_list;
    int num_sge;
    enum ibv_wr_opcode opcode;
    unsigned int send_flags;
    uint32_t imm_data; /* transported unchanged, as for libibverbs */
    union {
        struct { uint64_t remote_addr; uint32_t rkey; } rdma;
        struct { uint64_t remote_addr, compare_add, swap; uint32_t rkey; } atomic;
    } wr;
};
struct ibv_wc {
    uint64_t wr_id;
    enum ibv_wc_status status;
    enum ibv_wc_opcode opcode;
    uint32_t vendor_err, byte_len, imm_data, qp_num, src_qp;
    unsigned int wc_flags;
    uint16_t pkey_index, slid;
    uint8_t sl, dlid_path_bits;
};

struct ibv_device **ibv_get_device_list(int *num_devices);
void ibv_free_device_list(struct ibv_device **list);
const char *ibv_get_device_name(struct ibv_device *device);
struct ibv_context *ibv_open_device(struct ibv_device *device);
struct ibv_context *sv_ibv_open_transport(const sv_transport *params);
int ibv_close_device(struct ibv_context *context);
struct ibv_pd *ibv_alloc_pd(struct ibv_context *context);
int ibv_dealloc_pd(struct ibv_pd *pd);
struct ibv_mr *ibv_reg_mr(struct ibv_pd *pd, void *addr, size_t length, int access);
int ibv_dereg_mr(struct ibv_mr *mr);

struct ibv_comp_channel *ibv_create_comp_channel(struct ibv_context *context);
int ibv_destroy_comp_channel(struct ibv_comp_channel *channel);
struct ibv_cq *ibv_create_cq(struct ibv_context *context, int cqe,
                              void *cq_context, struct ibv_comp_channel *channel,
                              int comp_vector);
int ibv_destroy_cq(struct ibv_cq *cq);
/* One-shot events. Any nonzero filter selects errors plus received SEND
 * or WRITE_WITH_IMM with IBV_SEND_SOLICITED. Successful send WCs never
 * match that filter. An ordinary arm widens an existing filtered arm.
 * A CQ stays busy while events are queued or awaiting acknowledgement.
 * An unattached channel can be destroyed while get waits, waking it
 * with -1/EINVAL. Use get_cq_event_ms with 0 to poll or UINT32_MAX to
 * block indefinitely. Timeouts are -1/EAGAIN without changing outputs.
 * For 0.4.1 applications expecting nonzero filters to be rejected, set
 * SOFTVERBS_IBV_LEGACY_NOTIFY=1 before opening their context. */
int ibv_req_notify_cq(struct ibv_cq *cq, int solicited_only);
int ibv_get_cq_event(struct ibv_comp_channel *channel, struct ibv_cq **cq,
                     void **cq_context);
int sv_ibv_get_cq_event_ms(struct ibv_comp_channel *channel, struct ibv_cq **cq,
                           void **cq_context, uint32_t timeout_ms); /* EAGAIN on timeout */
void ibv_ack_cq_events(struct ibv_cq *cq, unsigned int nevents);

/* Limit zero disables notifications. Crossing below a nonzero limit
 * disarms it until ibv_modify_srq(..., IBV_SRQ_LIMIT). Waiting returns
 * EAGAIN on timeout; UINT32_MAX waits until an event or transport failure.
 * Destroy all attached QPs first. Destruction releases unused receives. */
struct ibv_srq *ibv_create_srq(struct ibv_pd *pd, struct ibv_srq_init_attr *init);
int ibv_modify_srq(struct ibv_srq *srq, struct ibv_srq_attr *attr, int mask);
int ibv_post_srq_recv(struct ibv_srq *srq, struct ibv_recv_wr *wr, struct ibv_recv_wr **bad_wr);
int sv_ibv_wait_srq_event_ms(struct ibv_srq *srq, uint32_t timeout_ms);
int ibv_destroy_srq(struct ibv_srq *srq);

struct ibv_qp *ibv_create_qp(struct ibv_pd *pd, struct ibv_qp_init_attr *init);
int ibv_modify_qp(struct ibv_qp *qp, struct ibv_qp_attr *attr, int mask);
int ibv_destroy_qp(struct ibv_qp *qp);
int ibv_post_send(struct ibv_qp *qp, struct ibv_send_wr *wr, struct ibv_send_wr **bad_wr);
int ibv_post_recv(struct ibv_qp *qp, struct ibv_recv_wr *wr, struct ibv_recv_wr **bad_wr);
int ibv_poll_cq(struct ibv_cq *cq, int num_entries, struct ibv_wc *wc);
const char *ibv_wc_status_str(enum ibv_wc_status status);

#ifdef __cplusplus
}
#endif
#endif
