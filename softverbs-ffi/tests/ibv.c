/* SPDX-License-Identifier: MIT OR Apache-2.0 */
/* Compile as C99. Only the public source adapter and the dynamic library
 * are needed. No system RDMA headers, drivers or ibverbs library. */
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif
#include "softverbs_ibv.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <dirent.h>
#include <pthread.h>
#include <time.h>
#endif

#define CHECK(x) do { if (!(x)) { fprintf(stderr,"FAIL %d %s errno=%d\n",__LINE__,#x,errno);exit(1); } } while (0)
#define OK(x) CHECK((x)==0)
#define ADDR(x) ((uint64_t)(uintptr_t)(x))
#define ALL (IBV_ACCESS_LOCAL_WRITE|IBV_ACCESS_REMOTE_READ|IBV_ACCESS_REMOTE_WRITE|IBV_ACCESS_REMOTE_ATOMIC)

static void layout(void) {
    CHECK(sizeof(struct ibv_context)==16 && sizeof(struct ibv_mr)==48 && sizeof(struct ibv_pd)==16);
    CHECK(offsetof(struct ibv_mr,lkey)==36 && sizeof(struct ibv_qp)==56);
    CHECK(offsetof(struct ibv_qp_init_attr,qp_type)==52 && sizeof(struct ibv_qp_init_attr)==64);
    CHECK(sizeof(struct ibv_cq)==32 && sizeof(struct ibv_comp_channel)==16);
    CHECK(sizeof(struct ibv_send_wr)==72 && offsetof(struct ibv_send_wr,wr)==40);
    CHECK(sizeof(struct ibv_recv_wr)==32 && sizeof(struct ibv_sge)==16);
    CHECK(sizeof(struct ibv_wc)==48 && offsetof(struct ibv_wc,wc_flags)==36);
    CHECK(IBV_WC_RECV==128 && IBV_WC_WITH_IMM==2);
    CHECK(strcmp(ibv_wc_status_str(IBV_WC_REM_ACCESS_ERR),"remote access error")==0);
    puts("PASS ibv C99 public field offsets and layouts");
}

typedef struct {
    struct ibv_comp_channel *channel;
    struct ibv_cq *cq;
    void *cookie;
    int rc;
} waiter;
#ifdef _WIN32
typedef HANDLE worker;
#define THREAD_FN DWORD WINAPI
#else
typedef pthread_t worker;
#define THREAD_FN void *
#endif
static THREAD_FN get_event(void *arg){
    waiter *w=arg;
    w->rc=ibv_get_cq_event(w->channel,&w->cq,&w->cookie);
    return 0;
}
static worker start(waiter *w,struct ibv_comp_channel *ch) {
    worker t;
    memset(w,0,sizeof(*w));
    w->channel=ch;
#ifdef _WIN32
    t=CreateThread(NULL,0,get_event,w,0,NULL);
    CHECK(t!=NULL);
    Sleep(20);
#else
    struct timespec delay={0,20000000};
    OK(pthread_create(&t,NULL,get_event,w));
    OK(nanosleep(&delay,NULL));
#endif
    return t;
}
static void join(worker t) {
#ifdef _WIN32
    CHECK(WaitForSingleObject(t,6000)==WAIT_OBJECT_0);
    CHECK(CloseHandle(t));
#else
    OK(pthread_join(t,NULL));
#endif
}

static struct ibv_qp *make_qp(struct ibv_pd *pd,struct ibv_cq *cq,int all) {
    struct ibv_qp_init_attr a={0};
    a.qp_type=IBV_QPT_RC;a.sq_sig_all=all;a.send_cq=cq;a.recv_cq=cq;a.qp_context=pd;
    a.cap.max_send_wr=8;a.cap.max_recv_wr=8;
    a.cap.max_send_sge=4;a.cap.max_recv_sge=4;
    struct ibv_qp *qp=ibv_create_qp(pd,&a);
    CHECK(qp && qp->qp_type==IBV_QPT_RC && qp->state==IBV_QPS_RTS && qp->qp_num>0);
    CHECK(qp->pd==pd && qp->context==pd->context && qp->send_cq==cq && qp->recv_cq==cq);
    return qp;
}
static void connect_qp(struct ibv_qp *q,struct ibv_qp *peer) {
    struct ibv_qp_attr a={0};
    a.qp_state=IBV_QPS_INIT;
    OK(ibv_modify_qp(q,&a,IBV_QP_STATE));
    a.qp_state=IBV_QPS_RTR;
    a.dest_qp_num=peer->qp_num;
    OK(ibv_modify_qp(q,&a,IBV_QP_STATE|IBV_QP_DEST_QPN));
    CHECK(q->state==IBV_QPS_RTR);
    a.qp_state=IBV_QPS_RTS;
    OK(ibv_modify_qp(q,&a,IBV_QP_STATE));
}
static struct ibv_wc completion(struct ibv_qp *q,uint64_t id,enum ibv_wc_opcode op,enum ibv_wc_status status) {
    struct ibv_wc wc;
    CHECK(ibv_poll_cq(q->send_cq,1,&wc)==1);
    CHECK(wc.qp_num==q->qp_num && wc.wr_id==id && wc.opcode==op && wc.status==status);
    return wc;
}
static void send_one(struct ibv_qp *q,struct ibv_send_wr *wr,enum ibv_wc_opcode op,enum ibv_wc_status status) {
    struct ibv_send_wr *bad=wr;
    OK(ibv_post_send(q,wr,&bad));CHECK(!bad);
    struct ibv_wc wc=completion(q,wr->wr_id,op,status);
    CHECK(wc.wc_flags==0 && wc.byte_len==(status==IBV_WC_SUCCESS?wr->sg_list->length:0));
}

static void run(struct ibv_context *ctx) {
    uint64_t local[64]={0},remote[64]={0},readonly[8]={0};
    unsigned char *src=(unsigned char*)local,*dst=(unsigned char*)remote;
    struct ibv_send_wr *bad;
    struct ibv_recv_wr *bad_recv;
    struct ibv_cq *got=NULL;
    void *cookie=NULL;
    struct ibv_wc wc;
    int first=123,second=456;
    CHECK(ctx && ctx->num_comp_vectors==1);
    struct ibv_pd *a=ibv_alloc_pd(ctx),*b=ibv_alloc_pd(ctx);
    CHECK(a && b && a!=b && a->handle!=b->handle && a->context==ctx);
    CHECK(ibv_close_device(ctx)!=0);
    struct ibv_comp_channel *ch=ibv_create_comp_channel(ctx);
    CHECK(ch && ch->context==ctx && ch->fd==-1);
    struct ibv_cq *tx=ibv_create_cq(ctx,4,&first,ch,0);
    struct ibv_cq *rx=ibv_create_cq(ctx,8,&second,ch,0);
    CHECK(tx && rx && tx->cqe==4 && tx->channel==ch && tx->cq_context==&first);
    CHECK(!ibv_create_cq(ctx,0,NULL,ch,0));
    const char *legacy=getenv("SOFTVERBS_IBV_LEGACY_NOTIFY");
    if(legacy && !strcmp(legacy,"1")) CHECK(ibv_req_notify_cq(tx,1)==EINVAL);
    else OK(ibv_req_notify_cq(tx,1));
    CHECK(ibv_destroy_comp_channel(ch)!=0);
    CHECK(sv_ibv_get_cq_event_ms(ch,&got,&cookie,1)==-1 && errno==EAGAIN);
    struct ibv_qp *q=make_qp(a,tx,0),*peer=make_qp(b,rx,1);
    connect_qp(q,peer);connect_qp(peer,q);
    CHECK(ibv_destroy_cq(tx)!=0 && ibv_dealloc_pd(a)!=0);
    struct ibv_mr *m=ibv_reg_mr(a,local,sizeof(local),ALL);
    struct ibv_mr *r=ibv_reg_mr(b,remote,sizeof(remote),ALL);
    struct ibv_mr *ro=ibv_reg_mr(b,readonly,sizeof(readonly),IBV_ACCESS_REMOTE_READ);
    CHECK(m && r && ro && m->addr==local && m->length==sizeof(local) && m->lkey!=m->rkey);
    CHECK(m->pd==a && m->context==ctx && m->lkey!=r->lkey);
    CHECK(!ibv_reg_mr(a,NULL,8,ALL));
    CHECK(!ibv_reg_mr(a,local,0,ALL));
    CHECK(!ibv_reg_mr(a,local,sizeof(local),IBV_ACCESS_REMOTE_WRITE));
    CHECK(!ibv_reg_mr(a,local,sizeof(local),IBV_ACCESS_REMOTE_ATOMIC));
    for(int i=0;i<64;i++)src[i]=(unsigned char)(i+17);
    memset(dst,0xa5,64);
    struct ibv_sge source[2]={{ADDR(src+1),8,m->lkey},{ADDR(src+25),7,m->lkey}};
    struct ibv_sge target[2]={{ADDR(dst+3),5,r->lkey},{ADDR(dst+30),12,r->lkey}};
    struct ibv_recv_wr recv={0};
    recv.wr_id=101;recv.sg_list=target;recv.num_sge=2;
    CHECK(ibv_post_recv(q,&recv,&bad_recv)!=0 && bad_recv==&recv);
    OK(ibv_post_recv(peer,&recv,&bad_recv));CHECK(!bad_recv);
    CHECK(ibv_dereg_mr(r)!=0 && ibv_destroy_qp(peer)!=0);
    struct ibv_send_wr send={0};
    send.wr_id=100;send.sg_list=source;send.num_sge=2;send.opcode=IBV_WR_SEND;
    send.send_flags=IBV_SEND_SIGNALED;
    OK(ibv_req_notify_cq(tx,0));OK(ibv_req_notify_cq(tx,0));OK(ibv_req_notify_cq(rx,0));
    waiter w;
    worker t=start(&w,ch);
    OK(ibv_post_send(q,&send,&bad));CHECK(!bad);
    join(t);CHECK(w.rc==0 && w.cq==tx && w.cookie==&first);
    OK(sv_ibv_get_cq_event_ms(ch,&got,&cookie,500));CHECK(got==rx && cookie==&second);
    CHECK(sv_ibv_get_cq_event_ms(ch,&got,&cookie,0)==-1);
    ibv_ack_cq_events(tx,1);
    CHECK(completion(q,100,IBV_WC_SEND,IBV_WC_SUCCESS).byte_len==15);
    wc=completion(peer,101,IBV_WC_RECV,IBV_WC_SUCCESS);
    CHECK(wc.byte_len==15 && !wc.wc_flags && wc.src_qp==q->qp_num);
    CHECK(memcmp(dst+3,src+1,5)==0 && memcmp(dst+30,src+6,3)==0 && memcmp(dst+33,src+25,7)==0);
    CHECK(dst[2]==0xa5 && dst[8]==0xa5 && dst[40]==0xa5);
    OK(ibv_post_send(q,&send,&bad));
    completion(q,100,IBV_WC_SEND,IBV_WC_RNR_RETRY_EXC_ERR);

    struct ibv_sge sg={ADDR(local+16),8,m->lkey};
    struct ibv_send_wr op={0};
    op.wr_id=200;op.opcode=IBV_WR_RDMA_WRITE;op.sg_list=&sg;op.num_sge=1;op.send_flags=IBV_SEND_SIGNALED;
    op.wr.rdma.remote_addr=ADDR(remote+16);op.wr.rdma.rkey=r->rkey;
    local[16]=UINT64_C(0xff11223344556677);
    send_one(q,&op,IBV_WC_RDMA_WRITE,IBV_WC_SUCCESS);
    CHECK(remote[16]==local[16]);
    remote[16]=UINT64_C(0x13579bdf2468ace0);
    op.opcode=IBV_WR_RDMA_READ;
    send_one(q,&op,IBV_WC_RDMA_READ,IBV_WC_SUCCESS);
    CHECK(local[16]==remote[16]);

    recv.num_sge=1;recv.wr_id=202;
    OK(ibv_post_recv(peer,&recv,&bad_recv));
    op.opcode=IBV_WR_RDMA_WRITE_WITH_IMM;op.imm_data=UINT32_C(0x80001122);
    local[16]^=UINT64_C(0x1020304050607080);
    send_one(q,&op,IBV_WC_RDMA_WRITE,IBV_WC_SUCCESS);
    wc=completion(peer,202,IBV_WC_RECV_RDMA_WITH_IMM,IBV_WC_SUCCESS);
    CHECK(wc.wc_flags==IBV_WC_WITH_IMM && wc.imm_data==op.imm_data);
    CHECK(remote[16]==local[16] && memcmp(dst+3,src+1,5)==0);
    op.opcode=IBV_WR_ATOMIC_FETCH_AND_ADD;
    op.wr.atomic.remote_addr=ADDR(remote+16);op.wr.atomic.rkey=r->rkey;
    remote[16]=UINT64_MAX;op.wr.atomic.compare_add=2;
    send_one(q,&op,IBV_WC_FETCH_ADD,IBV_WC_SUCCESS);
    CHECK(local[16]==UINT64_MAX && remote[16]==1);
    op.opcode=IBV_WR_ATOMIC_CMP_AND_SWP;
    op.wr.atomic.compare_add=0;op.wr.atomic.swap=44;
    send_one(q,&op,IBV_WC_COMP_SWAP,IBV_WC_SUCCESS);
    CHECK(local[16]==1 && remote[16]==1);
    op.wr.atomic.compare_add=1;
    send_one(q,&op,IBV_WC_COMP_SWAP,IBV_WC_SUCCESS);
    CHECK(local[16]==1 && remote[16]==44);

    /* Logical protection domains and user rights override mirror access.
     * A stale key cannot select a replacement registration at the same VA. */
    op.opcode=IBV_WR_RDMA_WRITE;op.wr.rdma.remote_addr=ADDR(readonly);
    op.wr.rdma.rkey=ro->rkey;op.send_flags=0;
    send_one(q,&op,IBV_WC_RDMA_WRITE,IBV_WC_REM_ACCESS_ERR);
    CHECK(readonly[0]==0);
    OK(ibv_dereg_mr(ro));ro=ibv_reg_mr(b,readonly,sizeof(readonly),ALL);
    CHECK(ro && ro->rkey!=op.wr.rdma.rkey);
    send_one(q,&op,IBV_WC_RDMA_WRITE,IBV_WC_REM_ACCESS_ERR);
    CHECK(readonly[0]==0);
    op.wr.rdma.remote_addr=ADDR(local);op.wr.rdma.rkey=m->rkey;
    send_one(q,&op,IBV_WC_RDMA_WRITE,IBV_WC_REM_ACCESS_ERR);
    op.wr.rdma.remote_addr=UINT64_MAX;op.wr.rdma.rkey=r->rkey;
    send_one(q,&op,IBV_WC_RDMA_WRITE,IBV_WC_REM_ACCESS_ERR);
    op.wr.rdma.remote_addr=ADDR(remote+16);
    sg.addr=UINT64_MAX;
    CHECK(ibv_post_send(q,&op,&bad)!=0 && bad==&op);
    sg.addr=ADDR(local+16);sg.lkey=r->lkey;
    CHECK(ibv_post_send(q,&op,&bad)!=0 && bad==&op);
    sg.lkey=m->lkey;
    CHECK(ibv_poll_cq(tx,1,&wc)==0 && remote[16]==44);

    struct ibv_send_wr chain[3]={op,op,op};
    for(int i=0;i<3;i++){
        chain[i].wr_id=(uint64_t)(301+i);
        chain[i].wr.rdma.remote_addr=ADDR(remote+20+i);
        if(i<2)chain[i].next=&chain[i+1];
    }
    chain[2].send_flags=IBV_SEND_SIGNALED;
    OK(ibv_post_send(q,chain,&bad));CHECK(!bad);
    completion(q,303,IBV_WC_RDMA_WRITE,IBV_WC_SUCCESS);
    CHECK(remote[20]==1 && remote[21]==1 && remote[22]==1);
    CHECK(ibv_poll_cq(tx,1,&wc)==0);
    chain[0].send_flags=IBV_SEND_SIGNALED;
    chain[1].num_sge=5;local[16]=9;
    CHECK(ibv_post_send(q,chain,&bad)!=0 && bad==&chain[1]);
    CHECK(remote[20]==9 && remote[21]==1 && remote[22]==1);
    completion(q,301,IBV_WC_RDMA_WRITE,IBV_WC_SUCCESS);
    op.send_flags=IBV_SEND_SIGNALED;
    /* A cyclic list executes the accepted prefix exactly once. */
    op.next=&op;
    CHECK(ibv_post_send(q,&op,&bad)!=0 && bad==&op);
    op.next=NULL;
    completion(q,op.wr_id,IBV_WC_RDMA_WRITE,IBV_WC_SUCCESS);
    CHECK(ibv_poll_cq(tx,1,&wc)==0);
    for(int i=0;i<4;i++)OK(ibv_post_send(q,&op,&bad));
    local[16]=11;
    CHECK(ibv_post_send(q,&op,&bad)!=0 && bad==&op);
    CHECK(remote[16]==9 && ibv_destroy_qp(q)!=0);
    struct ibv_wc batch[5];
    CHECK(ibv_poll_cq(tx,5,batch)==4 && ibv_poll_cq(tx,1,&wc)==0);

    OK(ibv_dereg_mr(ro));OK(ibv_dereg_mr(r));OK(ibv_dereg_mr(m));
    OK(ibv_destroy_qp(q));OK(ibv_destroy_qp(peer));
    CHECK(ibv_destroy_cq(rx)!=0);
    ibv_ack_cq_events(rx,1);
    OK(ibv_destroy_cq(tx));OK(ibv_destroy_cq(rx));
    t=start(&w,ch);OK(ibv_destroy_comp_channel(ch));join(t);CHECK(w.rc==-1);
    OK(ibv_dealloc_pd(a));OK(ibv_dealloc_pd(b));OK(ibv_close_device(ctx));
}

static unsigned resources(void) {
#ifdef _WIN32
    DWORD handles;
    CHECK(GetProcessHandleCount(GetCurrentProcess(),&handles));return (unsigned)handles;
#else
    DIR *fds=opendir("/proc/self/fd");unsigned count=0;
    CHECK(fds);while (readdir(fds)!=NULL)++count;OK(closedir(fds));return count-3;
#endif
}

static void self_loop(struct ibv_device *d) {
    struct ibv_context *c=ibv_open_device(d);
    struct ibv_pd *p=ibv_alloc_pd(c);
    struct ibv_cq *cq=ibv_create_cq(c,8,NULL,NULL,0);
    struct ibv_qp *q=make_qp(p,cq,1);
    uint32_t words[2]={12,13};
    struct ibv_mr *mr=ibv_reg_mr(p,words,sizeof(words),IBV_ACCESS_LOCAL_WRITE);
    CHECK(mr && ibv_req_notify_cq(cq,0)!=0);
    struct ibv_sge a={ADDR(words),4,mr->lkey}, b={ADDR(words+1),4,mr->lkey};
    struct ibv_recv_wr recv={0};struct ibv_send_wr send={0};
    recv.wr_id=2;recv.sg_list=&b;recv.num_sge=1;send.wr_id=1;send.sg_list=&a;send.num_sge=1;send.opcode=IBV_WR_SEND;
    OK(ibv_post_recv(q,&recv,NULL));OK(ibv_post_send(q,&send,NULL));
    completion(q,1,IBV_WC_SEND,IBV_WC_SUCCESS);
    completion(q,2,IBV_WC_RECV,IBV_WC_SUCCESS);
    CHECK(words[1]==12);
    OK(ibv_destroy_qp(q));OK(ibv_dereg_mr(mr));OK(ibv_destroy_cq(cq));
    OK(ibv_dealloc_pd(p));OK(ibv_close_device(c));
}

static void cross_context(struct ibv_device *device) {
    struct ibv_context *a=ibv_open_device(device),*b=ibv_open_device(device);
    struct ibv_pd *p=ibv_alloc_pd(a);
    struct ibv_comp_channel *ch=ibv_create_comp_channel(a);
    struct ibv_cq *cq=ibv_create_cq(b,8,NULL,NULL,0);
    CHECK(a && b && p && ch && cq);
    CHECK(!ibv_create_cq(b,8,NULL,ch,0));
    struct ibv_qp_init_attr attr={0};
    attr.qp_type=IBV_QPT_RC;attr.send_cq=cq;attr.recv_cq=cq;
    attr.cap.max_send_wr=attr.cap.max_recv_wr=1;
    attr.cap.max_send_sge=attr.cap.max_recv_sge=1;
    CHECK(!ibv_create_qp(p,&attr));
    CHECK(!ibv_create_cq(a,8,NULL,NULL,1));
    OK(ibv_destroy_cq(cq));OK(ibv_destroy_comp_channel(ch));OK(ibv_dealloc_pd(p));
    OK(ibv_close_device(a));OK(ibv_close_device(b));
    puts("PASS foreign channel and foreign CQ rejected across live contexts");
}

static const char *label[]={ "none","shm","udp","rio","tcp" };
#include "endpoint.h"

int main(int argc,char **argv) {
    int n=0;
    layout();
    if(argc>=4) {
        CHECK(!strcmp(argv[1],"--connect"));
        sv_transport params=test_endpoint(argc,argv,0);
        run(sv_ibv_open_transport(&params));
        printf("PASS ibv explicit external transport=%s paired PD SEND/RECV WRITE/IMM READ CAS FAA events\n",label[params.backend]);
        return 0;
    }
    CHECK(argc==1);
    struct ibv_device **list=ibv_get_device_list(&n);
#ifdef _WIN32
    CHECK(list && n==4);
#else
    CHECK(list && n==3);
#endif
    CHECK(list[n]==NULL && !ibv_open_device(NULL));
    for(int i=0;i<n;i++){
        const char *name=ibv_get_device_name(list[i]);
        struct ibv_context *c=ibv_open_device(list[i]);
        CHECK(name && c && c->device==list[i]);
        run(c);
        printf("PASS device=%s RC paired PD isolation, SGE, event, SEND/RECV, WRITE/IMM, READ, CAS, FAA, bad_wr, stale rkey, CQ pressure\n",name);
    }
    sv_transport t={0};t.backend=SV_SHM;t.flags=SV_PRIVATE|SV_NO_CC;
    run(sv_ibv_open_transport(&t));
    cross_context(list[0]);
    self_loop(list[0]);
    unsigned before=resources();
    for(int i=0;i<32;i++)self_loop(list[0]);
    unsigned after=resources();
    printf("PASS ibv self-loop 32 lifetimes descriptors_or_handles=%u->%u\n",before,after);
    CHECK(after<=before);
    ibv_free_device_list(list);
    puts("PASS ibv C99 compatibility");
    return 0;
}
