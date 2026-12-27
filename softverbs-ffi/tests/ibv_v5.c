/* SPDX-License-Identifier: MIT OR Apache-2.0 */
/* Independent C99 client. Run without arguments on all private transports
 * or pass an explicit --connect endpoint to use a separate responder. */
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif
#include "softverbs_ibv.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <dirent.h>
#include <pthread.h>
#endif

#define CHECK(x) do { if (!(x)) { fprintf(stderr,"FAIL %d %s errno=%d\n",__LINE__,#x,errno); exit(1); } } while (0)
#define OK(x) CHECK((x)==0)
static const char *label[]={"none","shm","udp","rio","tcp"};
#include "endpoint.h"

static unsigned resources(void) {
#ifdef _WIN32
    DWORD count=0;
    CHECK(GetProcessHandleCount(GetCurrentProcess(),&count));
    return (unsigned)count;
#else
    DIR *dir=opendir("/proc/self/fd");
    unsigned count=0;
    CHECK(dir);
    while (readdir(dir)) ++count;
    OK(closedir(dir));
    return count;
#endif
}

struct waiter { struct ibv_srq *pool; int result; };
#ifdef _WIN32
static DWORD WINAPI wait_edge(void *opaque)
#else
static void *wait_edge(void *opaque)
#endif
{
    struct waiter *w=(struct waiter *)opaque;
    w->result=sv_ibv_wait_srq_event_ms(w->pool,5000);
    return 0;
}

static int transition(struct ibv_qp *q, enum ibv_qp_state state) {
    struct ibv_qp_attr a={state,0};
    return ibv_modify_qp(q,&a,IBV_QP_STATE);
}
static void recover(struct ibv_qp *q) {
    CHECK(q->state==IBV_QPS_ERR);
    CHECK(transition(q,IBV_QPS_RTS)==EINVAL);
    CHECK(transition(q,IBV_QPS_INIT)==EINVAL);
    OK(transition(q,IBV_QPS_RESET));
    CHECK(q->state==IBV_QPS_RESET);
    CHECK(transition(q,IBV_QPS_RTR)==EINVAL);
    OK(transition(q,IBV_QPS_INIT));
    OK(transition(q,IBV_QPS_RTR));
    OK(transition(q,IBV_QPS_RTS));
    CHECK(q->state==IBV_QPS_RTS);
}
static void check_wc(struct ibv_cq *cq,uint32_t qp,uint64_t id,enum ibv_wc_opcode op,
                     enum ibv_wc_status status) {
    struct ibv_wc wc={0};
    CHECK(ibv_poll_cq(cq,1,&wc)==1);
    CHECK(wc.qp_num==qp && wc.wr_id==id && wc.opcode==op && wc.status==status);
    CHECK(wc.byte_len==(status==IBV_WC_SUCCESS ? 4u : 0u));
    if (op==IBV_WC_RECV && status==IBV_WC_SUCCESS) CHECK(wc.src_qp==qp);
}
static void run(struct ibv_context *ctx,const char *name) {
    CHECK(ctx);
    struct ibv_pd *pd=ibv_alloc_pd(ctx),*other=ibv_alloc_pd(ctx);
    struct ibv_cq *cq=ibv_create_cq(ctx,4,NULL,NULL,0);
    uint32_t words[8]={0};
    struct ibv_mr *mr=ibv_reg_mr(pd,words,sizeof(words),IBV_ACCESS_LOCAL_WRITE);
    CHECK(pd && other && cq && mr);
    struct ibv_srq_init_attr attr={words,{4,1,2}};
    struct ibv_srq *pool=ibv_create_srq(pd,&attr);
    CHECK(pool && pool->srq_context==words && pool->pd==pd && pool->context==ctx);
    CHECK(sizeof(*pool)==32 && sizeof(attr)==24 && sizeof(attr.attr)==12);
    struct ibv_srq_attr bad_limit={0,0,5};
    CHECK(ibv_modify_srq(pool,&bad_limit,IBV_SRQ_LIMIT)==EINVAL);
    struct ibv_qp_init_attr init={0};
    init.srq=pool;
    init.send_cq=init.recv_cq=cq;
    init.qp_type=IBV_QPT_RC;
    init.cap.max_send_wr=4;
    init.cap.max_send_sge=1;
    init.sq_sig_all=1;
    CHECK(!ibv_create_qp(other,&init));
    struct ibv_qp *q[2]={ibv_create_qp(pd,&init),ibv_create_qp(pd,&init)};
    CHECK(q[0] && q[1] && q[0]->qp_num!=q[1]->qp_num);
    CHECK(ibv_destroy_srq(pool)==EBUSY);
    struct ibv_sge sg[6];
    struct ibv_recv_wr wr[5],*bad=NULL;
    for (unsigned i=0;i<6;i++)
        sg[i]=(struct ibv_sge){(uint64_t)(uintptr_t)&words[i],4,mr->lkey};
    for (unsigned i=0;i<5;i++)
        wr[i]=(struct ibv_recv_wr){100+i,i==4?NULL:&wr[i+1],&sg[i+1],1};
    CHECK(ibv_post_recv(q[0],wr,&bad)==EINVAL && bad==wr);
    CHECK(ibv_post_srq_recv(pool,wr,&bad)==ENOMEM && bad==&wr[4]);
    CHECK(ibv_dereg_mr(mr)!=0);
    CHECK(sv_ibv_wait_srq_event_ms(pool,0)==EAGAIN);
    struct ibv_send_wr send={0},*rejected=NULL;
    send.opcode=IBV_WR_SEND;
    send.sg_list=&sg[0];
    send.num_sge=1;
    OK(transition(q[0],IBV_QPS_ERR));
    CHECK(ibv_post_send(q[0],&send,&rejected)!=0 && rejected==&send);
    struct waiter w={pool,-1};
#ifdef _WIN32
    HANDLE tid=CreateThread(NULL,0,wait_edge,&w,0,NULL);
    CHECK(tid);
#else
    pthread_t tid;
    OK(pthread_create(&tid,NULL,wait_edge,&w));
#endif
    for (unsigned i=0;i<4;i++) {
        if (i==1) recover(q[0]);
        struct ibv_qp *qp=q[(i+1)%2];
        words[0]=0x334400u+i;
        send.wr_id=40+i;
        OK(ibv_post_send(qp,&send,NULL));
        check_wc(cq,qp->qp_num,40+i,IBV_WC_SEND,IBV_WC_SUCCESS);
        check_wc(cq,qp->qp_num,100+i,IBV_WC_RECV,IBV_WC_SUCCESS);
        CHECK(words[i+1]==words[0]);
    }
#ifdef _WIN32
    CHECK(WaitForSingleObject(tid,6000)==WAIT_OBJECT_0);
    CHECK(CloseHandle(tid));
#else
    OK(pthread_join(tid,NULL));
#endif
    OK(w.result);
    CHECK(sv_ibv_wait_srq_event_ms(pool,0)==EAGAIN);
    attr.attr.srq_limit=1;
    OK(ibv_modify_srq(pool,&attr.attr,IBV_SRQ_LIMIT));
    OK(ibv_post_srq_recv(pool,&wr[4],NULL));
    OK(ibv_post_send(q[0],&send,NULL));
    check_wc(cq,q[0]->qp_num,43,IBV_WC_SEND,IBV_WC_SUCCESS);
    check_wc(cq,q[0]->qp_num,104,IBV_WC_RECV,IBV_WC_SUCCESS);
    OK(sv_ibv_wait_srq_event_ms(pool,0));
    OK(ibv_post_srq_recv(pool,&wr[4],NULL));
    OK(ibv_destroy_qp(q[1]));
    OK(ibv_destroy_qp(q[0]));
    CHECK(ibv_dereg_mr(mr)!=0);
    OK(ibv_destroy_srq(pool));
    OK(ibv_destroy_cq(cq));

    /* RQ depth exceeds CQ capacity. A flush must never lose the tail. */
    cq=ibv_create_cq(ctx,2,NULL,NULL,0);
    init.send_cq=init.recv_cq=cq;
    init.srq=NULL;
    init.cap.max_recv_wr=5;
    init.cap.max_recv_sge=1;
    struct ibv_qp *private_qp=ibv_create_qp(pd,&init);
    CHECK(private_qp);
    OK(ibv_post_recv(private_qp,wr,NULL));
    OK(transition(private_qp,IBV_QPS_ERR));
    CHECK(transition(private_qp,IBV_QPS_RESET)==EBUSY);
    CHECK(ibv_destroy_qp(private_qp)==EBUSY);
    CHECK(ibv_post_recv(private_qp,wr,&bad)!=0 && bad==wr);
    for (unsigned i=0;i<5;++i)
        check_wc(cq,private_qp->qp_num,100+i,IBV_WC_RECV,IBV_WC_WR_FLUSH_ERR);
    recover(private_qp);
    OK(ibv_post_recv(private_qp,&wr[4],NULL));
    OK(ibv_post_send(private_qp,&send,NULL));
    check_wc(cq,private_qp->qp_num,43,IBV_WC_SEND,IBV_WC_SUCCESS);
    check_wc(cq,private_qp->qp_num,104,IBV_WC_RECV,IBV_WC_SUCCESS);
    OK(ibv_destroy_qp(private_qp));
    OK(ibv_dereg_mr(mr));
    OK(ibv_destroy_cq(cq));
    OK(ibv_dealloc_pd(other));
    OK(ibv_dealloc_pd(pd));
    OK(ibv_close_device(ctx));
    printf("PASS ibv V5 %s shared=5 flush=5 recovery=1\n",name);
}

int main(int argc,char **argv) {
    if (argc>1) {
        CHECK(!strcmp(argv[1],"--connect"));
        sv_transport t=test_endpoint(argc,argv,0);
        run(sv_ibv_open_transport(&t),label[t.backend]);
        return 0;
    }
    int n=0;
    struct ibv_device **devices=ibv_get_device_list(&n);
    CHECK(devices && n>=3);
    for(int i=0;i<n;++i) {
        const char *name=ibv_get_device_name(devices[i]);
        run(ibv_open_device(devices[i]),name);
        unsigned start=resources();
        run(ibv_open_device(devices[i]),name);
        unsigned end=resources();
        printf("resources %s %u -> %u\n",name,start,end);
        CHECK(end==start);
    }
    ibv_free_device_list(devices);
    return 0;
}
