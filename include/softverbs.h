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
typedef uint64_t sv_comp_channel;
typedef uint64_t sv_srq;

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
    SV_IO = -4, SV_PANIC = -5, SV_UNSUPPORTED = -6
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

/* V4 extensions preserve the v1 calls and their struct layouts. Zero the
 * entire description before assigning fields. IPv4 is four octets in wire
 * order (e.g. {127,0,0,1}), ports are host order. No DNS or hidden TCP
 * rendezvous. Each server invocation accepts one SRD2 session.
 *
 * SV_PRIVATE: client only, leave all addresses, ports and name_len zero.
 * A peer thread runs on a real loopback pair of the chosen backend.
 * Otherwise SHM needs name and name_len, just as sv_open_shm.
 * UDP and RIO both require local and peer endpoints, swapped on the other end.
 * TCP server specifies only local, client only peer. timeout_ms is for TCP
 * accept/connect only, 0 means 5000 ms, otherwise 1..60000. All modes use
 * SRD2's existing heartbeat and operation timeouts once connected.
 * Use matching SV_NO_CC settings at both ends for a fixed-window run. */
enum sv_backend { SV_SHM = 1, SV_UDP = 2, SV_RIO = 3, SV_TCP = 4 };
/* Default V4 gradient. Select the same mode on both peers. SV_CC_V5
 * and SV_NO_CC are mutually exclusive. */
enum sv_transport_flags { SV_PRIVATE = 1, SV_NO_CC = 2, SV_CC_V5 = 4 };
typedef struct sv_transport {
    uint32_t backend, flags;
    uint8_t local_ipv4[4], peer_ipv4[4];
    uint16_t local_port, peer_port;
    uint32_t name_len;
    char name[96];
    uint32_t timeout_ms, reserved;
} sv_transport;
int32_t sv_open_transport(const sv_transport *params, sv_context *out);
int32_t sv_serve_transport(const sv_transport *params, uint32_t access);

/* Snapshot of this endpoint. Pass qp=0 for session totals and last active
 * QP's controller. Byte totals include SRD2 headers, ACKs and retries.
 * RTT ranks use the most recent 4096 unambiguous fragment samples.
 * rate_bps is the congestion controller's estimate, not application goodput. */
typedef struct sv_metrics {
    uint64_t tx_bytes, rx_bytes, tx_packets, rx_packets;
    uint64_t retransmits, sacks, sack_hits, atomic_replays;
    uint64_t cwnd, rate_bps, cc_decreases, rtt_samples;
    uint64_t rtt_p50_us, rtt_p95_us, rtt_p99_us, rtt_p999_us;
} sv_metrics;
int32_t sv_get_metrics(sv_context ctx, sv_qp qp, sv_metrics *out);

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

/* A CQ created with sv_create_cq_ex subscribes to one channel. Arm before
 * polling the CQ. The next publication produces exactly one event, even for
 * a batch. Arming an already armed CQ is idempotent. Existing WCs do not
 * fire retroactively. An event does not consume a WC, and polling does not
 * consume an event. Re-arm after each event before draining the CQ.
 *
 * Both outputs of get are required. Timeout 0 polls, UINT32_MAX waits
 * indefinitely. Acknowledge only delivered events, on their originating CQ.
 * Pending and unacknowledged events prevent CQ destruction. A channel must
 * have no attached CQs before destruction. Channel destruction or sv_close
 * wakes waiters. An idle wait also observes SRD2 heartbeat failure and
 * returns SV_IO. Shutdown via sv_close discards all events. At most 4096
 * armed plus queued events per channel, or sv_req_notify_cq returns QUEUE_FULL. */
int32_t sv_create_comp_channel(sv_context ctx, sv_comp_channel *out);
int32_t sv_destroy_comp_channel(sv_context ctx, sv_comp_channel channel);
int32_t sv_create_cq_ex(sv_context ctx, uint32_t depth, sv_comp_channel channel,
                        uint64_t cookie, sv_cq *out);
int32_t sv_req_notify_cq(sv_context ctx, sv_cq cq);
int32_t sv_get_cq_event(sv_context ctx, sv_comp_channel channel, uint32_t timeout_ms,
                        sv_cq *out_cq, uint64_t *out_cookie);
int32_t sv_ack_cq_events(sv_context ctx, sv_cq cq, uint32_t count);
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
/* 1..64 independent WRs, each up to 4 MiB, issue depth 1..32.
 * Snapshot inputs at submission. Do not depend on earlier local outputs. */
int32_t sv_post_send_sliding(sv_context ctx, sv_qp qp, const sv_wr *wrs,
                             uint32_t count, uint32_t depth);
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

/* V5 additive entry points. An SRQ has 1..64 slots. Post SV_RECV
 * descriptors as for sv_post_recv. A bound QP cannot post private receives.
 * All QPs in this session sharing the SRQ consume from one FIFO. A failed
 * send leaves the head intact. Each successful receive appears on its
 * consuming QP's receive CQ with that QP's handle. Destroy all attached
 * QPs before destroying an SRQ. Unconsumed buffers are then unpinned.
 *
 * A dequeue from >= limit to < limit fires one event and disarms it.
 * Limit 0 disables notification. Re-arm with sv_modify_srq. The event
 * survives a later re-arm and is consumed by sv_wait_srq_event. Destroy
 * or close wakes waiters with SV_INVALID_HANDLE. Both V5 waits use 0 to
 * poll and UINT32_MAX for no deadline. */
int32_t sv_create_srq(sv_context ctx, uint32_t depth, uint32_t limit, sv_srq *out);
int32_t sv_create_qp_srq(sv_context ctx, sv_cq tx, sv_cq rx, sv_srq srq, sv_qp *out);
int32_t sv_post_srq_recv(sv_context ctx, sv_srq srq, const sv_wr *wr);
int32_t sv_modify_srq(sv_context ctx, sv_srq srq, uint32_t limit);
int32_t sv_wait_srq_event(sv_context ctx, sv_srq srq, uint32_t timeout_ms);
int32_t sv_destroy_srq(sv_context ctx, sv_srq srq);

/* Same list and depth bounds as sv_post_send_sliding. Return after
 * descriptor copy, validation and CQ admission. A session worker completes
 * the batch. Other session mutations serialize behind it. Poll and event
 * waits proceed independently. An accepted batch is joined at sv_close.
 * On SV_IO reconcile effects with the peer and close this session. */
int32_t sv_post_send_async(sv_context ctx, sv_qp qp, const sv_wr *wrs,
                           uint32_t count, uint32_t depth);

/* Capacities are 1..4096. Poll drains directly into the supplied array.
 * Wait sleeps until the first event, then drains available events in order.
 * Each returned event still needs one sv_ack_cq_events on its own CQ.
 * A timeout leaves both the count and the array unchanged. */
typedef struct sv_cq_event { sv_cq cq; uint64_t cookie; } sv_cq_event;
int32_t sv_poll_cq_batch(sv_context ctx, sv_cq cq, sv_wc *out, uint32_t capacity,
                         uint32_t *count);
int32_t sv_wait_cq_events(sv_context ctx, sv_comp_channel channel, uint32_t timeout_ms,
                          sv_cq_event *out, uint32_t capacity, uint32_t *count);

/* JSON with session counts, active CQ/channel counters, async retirement
 * and wire metrics. A failed submission retains a terminal SV_IO snapshot
 * until close. A lost peer leaves the remote effects indeterminate.
 * Query bytes including NUL via NULL and zero, or use SV_TRACE_CAPACITY.
 * Capacity 1..4096, SV_LOCAL_LENGTH on a short buffer. */
#define SV_TRACE_CAPACITY 4096
int32_t sv_get_trace_json(sv_context ctx, char *out, uint32_t capacity, uint32_t *bytes);

#ifdef __cplusplus
}
#endif
#endif
