/* SPDX-License-Identifier: MIT OR Apache-2.0 */
/* Public C99 adapter contract. No other provider or SDK is required. */
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif
#include "softverbs_ibv.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr,"FAIL %d %s errno=%d\n",__LINE__,#c,errno);exit(1); } } while (0)
#define OK(c) CHECK((c) == 0)
#define ADDR(x) ((uint64_t)(uintptr_t)(x))

static const char *label[] = { "none","shm","udp","rio","tcp" };
#include "endpoint.h"

static void poll_empty(struct ibv_comp_channel *ch, struct ibv_cq *sentinel, uint32_t timeout) {
    struct ibv_cq *cq = sentinel;
    void *cookie = sentinel;
    errno = 0;
    CHECK(sv_ibv_get_cq_event_ms(ch,&cq,&cookie,timeout) == -1 && errno == EAGAIN);
    CHECK(cq == sentinel && cookie == sentinel);
}

static void event(struct ibv_cq *expected) {
    struct ibv_cq *cq = NULL;
    void *cookie = NULL;
    OK(sv_ibv_get_cq_event_ms(expected->channel,&cq,&cookie,1000));
    CHECK(cq == expected && cookie == expected->cq_context);
}

static struct ibv_wc completion(struct ibv_cq *cq, struct ibv_qp *qp,
                                uint64_t id, enum ibv_wc_opcode op, enum ibv_wc_status status) {
    struct ibv_wc wc;
    CHECK(ibv_poll_cq(cq,1,&wc) == 1);
    CHECK(wc.qp_num == qp->qp_num && wc.wr_id == id && wc.opcode == op && wc.status == status);
    CHECK(wc.byte_len == (status == IBV_WC_SUCCESS ? 8u : 0u));
    return wc;
}

static void submit(struct ibv_qp *qp, struct ibv_send_wr *wr) {
    struct ibv_send_wr *bad = wr;
    OK(ibv_post_send(qp,wr,&bad));
    CHECK(!bad);
}

static void atomic_error(struct ibv_qp *qp, struct ibv_send_wr *wr, enum ibv_wc_status status) {
    OK(ibv_req_notify_cq(qp->send_cq,1));
    wr->send_flags = 0;
    submit(qp,wr);
    event(qp->send_cq);
    ibv_ack_cq_events(qp->send_cq,1);
    completion(qp->send_cq,qp,wr->wr_id,IBV_WC_FETCH_ADD,status);
    poll_empty(qp->send_cq->channel,qp->send_cq,0);
}

static void exercise(struct ibv_context *ctx, const char *name) {
    uint64_t data[6] = { 100, 101, UINT64_MAX, 103, 104, 105 };
    uint64_t disabled = 122, no_write = 123;
    int first = 1, second = 2;
    CHECK(ctx);
    struct ibv_pd *pd = ibv_alloc_pd(ctx);
    struct ibv_comp_channel *channel = ibv_create_comp_channel(ctx);
    struct ibv_cq *tx = ibv_create_cq(ctx,64,&first,channel,0);
    struct ibv_cq *rx = ibv_create_cq(ctx,64,&second,channel,0);
    CHECK(pd && channel && tx && rx);
    struct ibv_qp_init_attr init = {0};
    init.send_cq = tx;
    init.recv_cq = rx;
    init.cap.max_send_wr = init.cap.max_recv_wr = 16;
    init.cap.max_send_sge = init.cap.max_recv_sge = 2;
    init.qp_type = IBV_QPT_RC;
    struct ibv_qp *qp = ibv_create_qp(pd,&init);
    struct ibv_mr *mr = ibv_reg_mr(pd,data,sizeof(data),IBV_ACCESS_LOCAL_WRITE |
                                                            IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_ATOMIC);
    struct ibv_mr *denied = ibv_reg_mr(pd,&disabled,sizeof(disabled),IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    struct ibv_mr *ro = ibv_reg_mr(pd,&no_write,sizeof(no_write),IBV_ACCESS_REMOTE_READ);
    CHECK(qp && mr && denied && ro);
    struct ibv_sge src = { ADDR(data),8,mr->lkey };
    struct ibv_sge dst = { ADDR(data+1),8,mr->lkey };
    struct ibv_recv_wr recv = { 8,NULL,&dst,1 };
    struct ibv_send_wr send = {0};
    send.wr_id = 9;
    send.sg_list = &src;
    send.num_sge = 1;
    send.opcode = IBV_WR_SEND;
    send.send_flags = IBV_SEND_SIGNALED;
    OK(ibv_req_notify_cq(tx,1));
    OK(ibv_req_notify_cq(rx,1));
    poll_empty(channel,rx,2);
    OK(ibv_post_recv(qp,&recv,NULL));
    submit(qp,&send);
    CHECK(data[1] == data[0]);
    poll_empty(channel,rx,0);
    completion(tx,qp,9,IBV_WC_SEND,IBV_WC_SUCCESS);
    completion(rx,qp,8,IBV_WC_RECV,IBV_WC_SUCCESS);

    /* The filtered receive arm survived a successful ordinary receive. */
    OK(ibv_post_recv(qp,&recv,NULL));
    send.send_flags |= IBV_SEND_SOLICITED;
    submit(qp,&send);
    event(rx);
    poll_empty(channel,tx,0);
    completion(tx,qp,9,IBV_WC_SEND,IBV_WC_SUCCESS);
    completion(rx,qp,8,IBV_WC_RECV,IBV_WC_SUCCESS);

    /* Every nonzero value means solicited only. First submit an ordinary
     * completion so a handler checking exactly 1 cannot pass by accident. */
    OK(ibv_req_notify_cq(rx,-1));
    OK(ibv_post_recv(qp,&recv,NULL));
    send.send_flags = IBV_SEND_SIGNALED;
    submit(qp,&send);
    poll_empty(channel,rx,0);
    completion(tx,qp,9,IBV_WC_SEND,IBV_WC_SUCCESS);
    completion(rx,qp,8,IBV_WC_RECV,IBV_WC_SUCCESS);

    /* WRITE_WITH_IMM consumes the retained receive arm. */
    OK(ibv_post_recv(qp,&recv,NULL));
    send.send_flags |= IBV_SEND_SOLICITED;
    send.opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
    send.imm_data = UINT32_C(0x80000007);
    send.wr.rdma.rkey = mr->rkey;
    send.wr.rdma.remote_addr = ADDR(data+3);
    submit(qp,&send);
    event(rx);
    CHECK(data[3] == data[0]);
    completion(tx,qp,9,IBV_WC_RDMA_WRITE,IBV_WC_SUCCESS);
    struct ibv_wc result = completion(rx,qp,8,IBV_WC_RECV_RDMA_WITH_IMM,IBV_WC_SUCCESS);
    CHECK(result.wc_flags == IBV_WC_WITH_IMM && result.imm_data == send.imm_data);
    poll_empty(channel,tx,0);
    ibv_ack_cq_events(rx,2);

    /* An unsuccessful unsignaled send still causes one event and one WC. */
    send.opcode = IBV_WR_SEND;
    send.send_flags = 0;
    submit(qp,&send);
    event(tx);
    completion(tx,qp,9,IBV_WC_SEND,IBV_WC_RNR_RETRY_EXC_ERR);
    ibv_ack_cq_events(tx,1);

    /* Both results are eligible, in publication order, on one channel. */
    OK(ibv_req_notify_cq(tx,0));
    OK(ibv_req_notify_cq(tx,1));
    OK(ibv_req_notify_cq(rx,1));
    OK(ibv_post_recv(qp,&recv,NULL));
    send.send_flags = IBV_SEND_SOLICITED | IBV_SEND_SIGNALED;
    submit(qp,&send);
    event(tx);
    event(rx);
    poll_empty(channel,tx,0);
    completion(tx,qp,9,IBV_WC_SEND,IBV_WC_SUCCESS);
    completion(rx,qp,8,IBV_WC_RECV,IBV_WC_SUCCESS);
    ibv_ack_cq_events(tx,1);
    ibv_ack_cq_events(rx,1);

    struct ibv_send_wr op = {0}, *bad = NULL;
    op.wr_id = 23;
    op.sg_list = &src;
    op.num_sge = 1;
    op.opcode = IBV_WR_ATOMIC_FETCH_AND_ADD;
    op.wr.atomic.remote_addr = ADDR(data+2);
    op.wr.atomic.rkey = mr->rkey;
    op.wr.atomic.compare_add = 2;
    op.send_flags = IBV_SEND_SOLICITED;
    CHECK(ibv_post_send(qp,&op,&bad) == EINVAL && bad == &op);
    op.send_flags = 0;
    struct ibv_sge duo[2] = {src,src};
    op.sg_list = duo;
    op.num_sge = 2;
    CHECK(ibv_post_send(qp,&op,&bad) == EINVAL && bad == &op);
    op.num_sge = 1;
    op.sg_list = &src;

    src.length = 4;
    atomic_error(qp,&op,IBV_WC_LOC_LEN_ERR);
    src.length = 8;
    src.addr++;
    atomic_error(qp,&op,IBV_WC_LOC_LEN_ERR);
    src.addr = ADDR(&no_write);
    src.lkey = ro->lkey;
    atomic_error(qp,&op,IBV_WC_LOC_PROT_ERR);
    src.addr = ADDR(data);
    src.lkey = 0;
    atomic_error(qp,&op,IBV_WC_LOC_PROT_ERR);
    src.lkey = mr->lkey;
    op.wr.atomic.remote_addr++;
    atomic_error(qp,&op,IBV_WC_REM_ACCESS_ERR);
    op.wr.atomic.remote_addr = ADDR(data+6);
    atomic_error(qp,&op,IBV_WC_REM_ACCESS_ERR);
    op.wr.atomic.remote_addr = ADDR(&disabled);
    op.wr.atomic.rkey = denied->rkey;
    atomic_error(qp,&op,IBV_WC_REM_ACCESS_ERR);
    OK(ibv_dereg_mr(denied));
    atomic_error(qp,&op,IBV_WC_REM_ACCESS_ERR);
    CHECK(data[2] == UINT64_MAX && data[0] == 100 && disabled == 122 && no_write == 123);

    op.send_flags = IBV_SEND_SIGNALED;
    op.wr.atomic.remote_addr = ADDR(data+2);
    op.wr.atomic.rkey = mr->rkey;
    submit(qp,&op);
    completion(tx,qp,23,IBV_WC_FETCH_ADD,IBV_WC_SUCCESS);
    CHECK(data[0] == UINT64_MAX && data[2] == 1);
    op.opcode = IBV_WR_ATOMIC_CMP_AND_SWP;
    op.wr.atomic.swap = 44;
    submit(qp,&op);
    completion(tx,qp,23,IBV_WC_COMP_SWAP,IBV_WC_SUCCESS);
    CHECK(data[0] == 1 && data[2] == 1);
    op.wr.atomic.compare_add = 1;
    submit(qp,&op);
    completion(tx,qp,23,IBV_WC_COMP_SWAP,IBV_WC_SUCCESS);
    CHECK(data[0] == 1 && data[2] == 44);
    CHECK(ibv_poll_cq(tx,1,&result) == 0 && ibv_poll_cq(rx,1,&result) == 0);

    /* Flushed receives are errors and must wake filtered notifications too. */
    OK(ibv_req_notify_cq(rx,1));
    OK(ibv_post_recv(qp,&recv,NULL));
    struct ibv_qp_attr change = {IBV_QPS_ERR,0};
    OK(ibv_modify_qp(qp,&change,IBV_QP_STATE));
    completion(rx,qp,8,IBV_WC_RECV,IBV_WC_WR_FLUSH_ERR);
    OK(ibv_destroy_qp(qp));
    CHECK(ibv_destroy_cq(rx) == EBUSY);
    event(rx);
    CHECK(ibv_destroy_cq(rx) == EBUSY);
    errno = 0;
    ibv_ack_cq_events(rx,2);
    CHECK(errno == EINVAL && ibv_destroy_cq(rx) == EBUSY);
    ibv_ack_cq_events(rx,1);
    OK(ibv_destroy_cq(rx));
    OK(ibv_destroy_cq(tx));
    OK(ibv_destroy_comp_channel(channel));
    OK(ibv_dereg_mr(mr));
    OK(ibv_dereg_mr(ro));
    OK(ibv_dealloc_pd(pd));
    OK(ibv_close_device(ctx));
    printf("PASS backend=%s atomic_errors=8 cas_hit=1 cas_miss=1 faa_wrap=1 filtered=1 multiplexed=2 flush=1\n",name);
}

int main(int argc, char **argv) {
    CHECK(sv_abi_version() == 1);
    if (argc >= 4) {
        CHECK(!strcmp(argv[1],"--connect"));
        sv_transport p = test_endpoint(argc,argv,0);
        exercise(sv_ibv_open_transport(&p),label[p.backend]);
        return 0;
    }
    CHECK(argc == 1);
    int count = 0;
    struct ibv_device **list = ibv_get_device_list(&count);
#ifdef _WIN32
    CHECK(list && count == 4);
#else
    CHECK(list && count == 3);
#endif
    for (int i=0; i<count; ++i)
        exercise(ibv_open_device(list[i]),ibv_get_device_name(list[i]));
    ibv_free_device_list(list);
    return 0;
}
