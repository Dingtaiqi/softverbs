/* SPDX-License-Identifier: MIT OR Apache-2.0 */
/* Independent linked WR / shared event channel stress. */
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
#define ADDRESS(p) ((uint64_t)(uintptr_t)(p))
enum { WORKERS=4, WIDTH=16, DEPTH=WORKERS*WIDTH };

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
typedef HANDLE worker;
typedef HANDLE gate;
#define THREAD_RESULT DWORD WINAPI
static void wait_for_release(gate *start) {
    CHECK(WaitForSingleObject(*start,30000)==WAIT_OBJECT_0);
}
#else
#include <pthread.h>
typedef pthread_t worker;
typedef pthread_barrier_t gate;
#define THREAD_RESULT void *
static void wait_for_release(gate *start) {
    int rc=pthread_barrier_wait(start);
    CHECK(rc==0 || rc==PTHREAD_BARRIER_SERIAL_THREAD);
}
#endif

struct task {
    struct ibv_qp *qp;
    struct ibv_send_wr *send;
    gate *start;
};

static THREAD_RESULT issue(void *arg) {
    struct task *task=(struct task *)arg;
    struct ibv_send_wr *bad=task->send;
    wait_for_release(task->start);
    OK(ibv_post_send(task->qp,task->send,&bad));
    CHECK(!bad);
    return 0;
}

static void compete(struct task tasks[WORKERS]) {
    worker handles[WORKERS];
    gate start;
#ifdef _WIN32
    start=CreateEventW(NULL,TRUE,FALSE,NULL);
    CHECK(start!=NULL);
#else
    OK(pthread_barrier_init(&start,NULL,WORKERS+1));
#endif
    for(unsigned i=0;i<WORKERS;i++) {
        tasks[i].start=&start;
#ifdef _WIN32
        handles[i]=CreateThread(NULL,0,issue,&tasks[i],0,NULL);
        CHECK(handles[i]!=NULL);
#else
        OK(pthread_create(&handles[i],NULL,issue,&tasks[i]));
#endif
    }
#ifdef _WIN32
    CHECK(SetEvent(start));
    CHECK(WaitForMultipleObjects(WORKERS,handles,TRUE,30000)==WAIT_OBJECT_0);
    for(unsigned i=0;i<WORKERS;i++) CHECK(CloseHandle(handles[i]));
    CHECK(CloseHandle(start));
#else
    wait_for_release(&start);
    for(unsigned i=0;i<WORKERS;i++) OK(pthread_join(handles[i],NULL));
    OK(pthread_barrier_destroy(&start));
#endif
}

static const char *label[]={"none","shm","udp","rio","tcp"};
#include "endpoint.h"

struct buffers {
    uint64_t input[DEPTH],output[DEPTH];
    struct ibv_sge src[DEPTH],dst[DEPTH];
    struct ibv_send_wr send[DEPTH];
    struct ibv_recv_wr recv[DEPTH];
};

static void prepare(struct buffers *b, uint32_t key, unsigned round, unsigned width) {
    for (unsigned i=0;i<DEPTH;i++) {
        b->input[i]=((uint64_t)round<<32)|(i+1);
        b->output[i]=UINT64_MAX;
        b->src[i]=(struct ibv_sge){ADDRESS(b->input+i),8,key};
        b->dst[i]=(struct ibv_sge){ADDRESS(b->output+i),8,key};
        b->recv[i]=(struct ibv_recv_wr){
            .wr_id=UINT64_C(0x8000000000000000)|((uint64_t)round<<32)|i,
            .next=i+1<DEPTH ? b->recv+i+1 : NULL,
            .sg_list=b->dst+i,.num_sge=1
        };
        b->send[i]=(struct ibv_send_wr){
            .wr_id=b->input[i],.opcode=IBV_WR_SEND,.sg_list=b->src+i,.num_sge=1,
            .next=(i+1)%width ? b->send+i+1 : NULL,
            .send_flags=IBV_SEND_SIGNALED|((i+1)%width ? 0:IBV_SEND_SOLICITED)
        };
    }
}

static unsigned consume_events(struct ibv_comp_channel *channel, struct ibv_cq *tx,
                                struct ibv_cq **rx, unsigned queues) {
    unsigned seen=0;
    for(unsigned i=0;i<=queues;i++) {
        struct ibv_cq *q=NULL; void *cookie=NULL;
        OK(sv_ibv_get_cq_event_ms(channel,&q,&cookie,5000));
        CHECK(cookie==q->cq_context);
        unsigned bit=0;
        if (q==tx) bit=1;
        for(unsigned j=0;j<queues;j++) if (q==rx[j]) bit=2u<<j;
        CHECK(bit && !(seen & bit));
        seen|=bit;
        ibv_ack_cq_events(q,1);
    }
    struct ibv_cq *none=NULL; void *cookie=NULL;
    CHECK(sv_ibv_get_cq_event_ms(channel,&none,&cookie,0)==-1 && errno==EAGAIN);
    CHECK(seen==(2u<<queues)-1);
    return queues+1;
}

static void private_chain(struct ibv_qp *qp,struct ibv_mr *mr,
                          struct buffers *b,struct ibv_cq **rx) {
    struct ibv_wc wc[DEPTH];
    struct ibv_cq *tx=qp->send_cq;
    prepare(b,mr->lkey,0,DEPTH);
    OK(ibv_req_notify_cq(tx,0));
    OK(ibv_req_notify_cq(rx[0],1));
    OK(ibv_post_recv(qp,b->recv,NULL));
    OK(ibv_post_send(qp,b->send,NULL));
    CHECK(consume_events(tx->channel,tx,rx,1)==2);
    CHECK(ibv_poll_cq(tx,DEPTH,wc)==DEPTH);
    for(unsigned i=0;i<DEPTH;i++)
        CHECK(wc[i].wr_id==b->send[i].wr_id && wc[i].status==IBV_WC_SUCCESS &&
              wc[i].opcode==IBV_WC_SEND && wc[i].byte_len==8);
    CHECK(ibv_poll_cq(rx[0],DEPTH,wc)==DEPTH);
    for(unsigned i=0;i<DEPTH;i++)
        CHECK(wc[i].wr_id==b->recv[i].wr_id && wc[i].status==IBV_WC_SUCCESS &&
              wc[i].opcode==IBV_WC_RECV && wc[i].byte_len==8 && b->output[i]==b->input[i]);

    /* Admission failure at node four must commit just the first three.
       No successful RPC can be replayed as a scalar fallback. */
    prepare(b,mr->lkey,1,DEPTH);
    struct ibv_recv_wr *bad_recv=NULL;
    struct ibv_send_wr *bad_send=NULL;
    b->dst[3].lkey=0;
    CHECK(ibv_post_recv(qp,b->recv,&bad_recv)==EACCES && bad_recv==b->recv+3);
    b->src[3].lkey=0;
    CHECK(ibv_post_send(qp,b->send,&bad_send)==EACCES && bad_send==b->send+3);
    CHECK(ibv_poll_cq(tx,DEPTH,wc)==3 && ibv_poll_cq(rx[0],DEPTH,wc)==3);
    CHECK(b->output[3]==UINT64_MAX);
    for(unsigned i=0;i<3;i++)
        CHECK(wc[i].wr_id==b->recv[i].wr_id && b->input[i]==b->output[i]);

    /* A later SEND can depend on the bytes published by an earlier one. */
    prepare(b,mr->lkey,2,DEPTH);
    b->send[1].next=NULL;
    b->recv[1].next=NULL;
    b->src[1]=b->dst[0];
    OK(ibv_post_recv(qp,b->recv,NULL));
    OK(ibv_post_send(qp,b->send,NULL));
    CHECK(ibv_poll_cq(tx,DEPTH,wc)==2 && ibv_poll_cq(rx[0],DEPTH,wc)==2);
    CHECK(b->output[1]==b->input[0] && b->output[0]==b->input[0]);
}

static void exercise(struct ibv_context *ctx,const char *name,unsigned rounds) {
    CHECK(ctx);
    struct buffers b;
    unsigned tx_cookie=0;
    struct ibv_pd *pd=ibv_alloc_pd(ctx);
    struct ibv_comp_channel *channel=ibv_create_comp_channel(ctx);
    struct ibv_cq *tx=ibv_create_cq(ctx,DEPTH,&tx_cookie,channel,0);
    struct ibv_cq *rx[WORKERS];
    struct task tasks[WORKERS];
    struct ibv_srq_init_attr attr={NULL,{DEPTH,1,DEPTH/2+1}};
    struct ibv_srq *pool=ibv_create_srq(pd,&attr);
    struct ibv_mr *mr=ibv_reg_mr(pd,&b,sizeof(b.input)+sizeof(b.output),IBV_ACCESS_LOCAL_WRITE);
    CHECK(pd && channel && tx && pool && mr);
    struct ibv_qp_init_attr init={0};
    init.qp_type=IBV_QPT_RC;
    init.send_cq=tx;
    init.cap.max_send_wr=DEPTH;
    init.cap.max_send_sge=1;
    for(unsigned i=0;i<WORKERS;i++) {
        rx[i]=ibv_create_cq(ctx,DEPTH,tasks+i,channel,0);
        CHECK(rx[i]);
        init.recv_cq=rx[i];
        init.srq=pool;
        tasks[i].qp=ibv_create_qp(pd,&init);
        CHECK(tasks[i].qp);
        tasks[i].send=&b.send[i*WIDTH];
    }
    init.srq=NULL;
    init.recv_cq=rx[0];
    init.cap.max_recv_wr=DEPTH;
    init.cap.max_recv_sge=1;
    struct ibv_qp *private_qp=ibv_create_qp(pd,&init);
    CHECK(private_qp);
    private_chain(private_qp,mr,&b,rx);
    OK(ibv_destroy_qp(private_qp));
    uint64_t events=0;
    for (unsigned r=1;r<=rounds;r++) {
        prepare(&b,mr->lkey,r,WIDTH);
        OK(ibv_modify_srq(pool,&attr.attr,IBV_SRQ_LIMIT));
        struct ibv_recv_wr *bad=&b.recv[0];
        OK(ibv_post_srq_recv(pool,b.recv,&bad));
        CHECK(!bad);
        CHECK(sv_ibv_wait_srq_event_ms(pool,0)==EAGAIN);
        OK(ibv_req_notify_cq(tx,0));
        for(unsigned i=0;i<WORKERS;i++) OK(ibv_req_notify_cq(rx[i],1));
        compete(tasks);
        events+=consume_events(channel,tx,rx,WORKERS);
        OK(sv_ibv_wait_srq_event_ms(pool,1000));
        CHECK(sv_ibv_wait_srq_event_ms(pool,0)==EAGAIN);
        struct ibv_wc wc[DEPTH];
        CHECK(ibv_poll_cq(tx,DEPTH,wc)==DEPTH);
        unsigned next[WORKERS]={0};
        for(unsigned i=0;i<DEPTH;i++) {
            CHECK(wc[i].status==IBV_WC_SUCCESS && wc[i].opcode==IBV_WC_SEND && wc[i].byte_len==8);
            unsigned w=0;
            while(w<WORKERS && tasks[w].qp->qp_num!=wc[i].qp_num) ++w;
            CHECK(w<WORKERS && next[w]<WIDTH);
            CHECK(wc[i].wr_id==b.input[w*WIDTH+next[w]]);
            ++next[w];
        }
        CHECK(!ibv_poll_cq(tx,1,wc));
        uint64_t seen=0;
        for(unsigned w=0;w<WORKERS;w++) {
            CHECK(next[w]==WIDTH && ibv_poll_cq(rx[w],DEPTH,wc)==WIDTH);
            for(unsigned j=0;j<WIDTH;j++) {
                uint32_t index=(uint32_t)wc[j].wr_id;
                CHECK(index<DEPTH && wc[j].wr_id==b.recv[index].wr_id);
                CHECK(!(seen&(UINT64_C(1)<<index)));
                seen|=UINT64_C(1)<<index;
                CHECK(wc[j].qp_num==tasks[w].qp->qp_num && wc[j].src_qp==wc[j].qp_num);
                CHECK(wc[j].status==IBV_WC_SUCCESS && wc[j].opcode==IBV_WC_RECV && wc[j].byte_len==8);
                CHECK(j==0 || wc[j-1].wr_id+1==wc[j].wr_id);
                CHECK(b.output[index]==b.input[w*WIDTH+j]);
            }
            CHECK(!ibv_poll_cq(rx[w],1,wc));
        }
        CHECK(seen==UINT64_MAX);
    }
    for(unsigned w=0;w<WORKERS;w++) {
        OK(ibv_destroy_qp(tasks[w].qp));
        OK(ibv_destroy_cq(rx[w]));
    }
    OK(ibv_destroy_cq(tx));
    OK(ibv_destroy_comp_channel(channel));
    OK(ibv_destroy_srq(pool));
    OK(ibv_dereg_mr(mr));
    OK(ibv_dealloc_pd(pd));
    OK(ibv_close_device(ctx));
    printf("PASS chains backend=%s threads=4 private=64 partial=3 alias=2 srqs=1 cqs=5 rounds=%u send=%u recv=%u low_water=%u events=%llu errors=0\n",
        name,rounds,rounds*DEPTH,rounds*DEPTH,rounds,(unsigned long long)events);
}

int main(int argc,char **argv) {
    unsigned rounds=16;
    if(argc>=4) {
        CHECK(!strcmp(argv[1],"--connect"));
        sv_transport p=test_endpoint(argc,argv,0);
        exercise(sv_ibv_open_transport(&p),label[p.backend],rounds);
        return 0;
    }
    if(argc==3 && !strcmp(argv[1],"--rounds")) {
        char *end=NULL;
        unsigned long n=strtoul(argv[2],&end,10);
        CHECK(n>=1 && n<=10000 && end && !*end);
        rounds=(unsigned)n;
    } else CHECK(argc==1);
    int count=0;
    struct ibv_device **devices=ibv_get_device_list(&count);
#ifdef _WIN32
    CHECK(devices && count==4);
#else
    CHECK(devices && count==3);
#endif
    for(int i=0;i<count;i++)
        exercise(ibv_open_device(devices[i]),ibv_get_device_name(devices[i]),rounds);
    ibv_free_device_list(devices);
    return 0;
}
