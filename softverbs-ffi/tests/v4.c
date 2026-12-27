/* Standalone C99 consumer. Link only the installed public ABI and OS threads.
 * No arguments run all available private transports. For a separate server,
 * run --serve udp SERVER_PORT CLIENT_PORT, then --connect udp with the same
 * two ports. TCP takes only SERVER_PORT. SHM takes a unique mapping name. */
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif
#include "softverbs.h"
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <pthread.h>
#include <time.h>
#endif

#define CHECK(x) do { if (!(x)) { fprintf(stderr,"FAIL %d %s\n",__LINE__,#x);exit(1); } } while (0)
#define WANT(x,n) do { int32_t rc_=(x); if(rc_!=(n)) { fprintf(stderr,"FAIL %d %s got %d %s expected %d\n",__LINE__,#x,(int)rc_,sv_strerror(rc_),(int)(n));exit(1); }} while (0)
#define OK(x) WANT(x,SV_OK)

typedef struct {
    sv_context ctx;
    sv_comp_channel ch;
    sv_cq cq;
    uint64_t cookie;
    int32_t rc;
} waiter;

#ifdef _WIN32
typedef HANDLE worker;
#define THREAD_FN DWORD WINAPI
#else
typedef pthread_t worker;
#define THREAD_FN void *
#endif

static THREAD_FN await_event(void *arg) {
    waiter *w=(waiter *)arg;
    w->rc=sv_get_cq_event(w->ctx,w->ch,5000,&w->cq,&w->cookie);
    return 0;
}
static worker start(waiter *w,sv_context ctx,sv_comp_channel channel) {
    worker thread;
    w->ctx=ctx; w->ch=channel; w->cq=0; w->cookie=0;
#ifdef _WIN32
    thread=CreateThread(NULL,0,await_event,w,0,NULL);
    CHECK(thread!=NULL);
    Sleep(20);
#else
    struct timespec t={0,20000000};
    CHECK(pthread_create(&thread,NULL,await_event,w)==0);
    CHECK(nanosleep(&t,NULL)==0);
#endif
    return thread;
}
static void join(worker thread) {
#ifdef _WIN32
    CHECK(WaitForSingleObject(thread,6000)==WAIT_OBJECT_0);
    CHECK(CloseHandle(thread));
#else
    CHECK(pthread_join(thread,NULL)==0);
#endif
}

static const char *label[]={ "none","shm","udp","rio","tcp" };

static void session(const sv_transport *p) {
    sv_context c;
    sv_mr src,dst,peer;
    sv_cq a,b,got;
    sv_qp q;
    sv_comp_channel channel;
    sv_wc wc[64];
    sv_wr wr[64]={{0}};
    uint64_t cookie;
    uint32_t n;
    uint32_t bytes=SV_MAX_TRANSFER;
    unsigned char *data=malloc(bytes),*actual=calloc(1,bytes);
    uint64_t before[62]={0};
    sv_metrics qp={0},total={0};
    waiter w;
    CHECK(data && actual);
    for(uint32_t i=0;i<bytes;i++)data[i]=(unsigned char)((i*37u)^(i>>11));
    OK(sv_open_transport(p,&c));
    OK(sv_create_comp_channel(c,&channel));
    OK(sv_create_cq_ex(c,128,channel,UINT64_C(0xabc000001234),&a));
    OK(sv_create_cq_ex(c,8,channel,42,&b));
    OK(sv_create_qp(c,a,b,&q));
    OK(sv_reg_mr(c,bytes,SV_LOCAL_WRITE,&src));
    OK(sv_reg_mr(c,bytes+sizeof(before),SV_LOCAL_WRITE,&dst));
    OK(sv_reg_remote_mr(c,bytes+8,SV_ACCESS_ALL,&peer));
    OK(sv_mr_write(c,src,0,data,bytes));
    got=77; cookie=91;
    WANT(sv_get_cq_event(c,channel,1,&got,&cookie),SV_TIMEOUT);
    CHECK(got==77 && cookie==91);
    WANT(sv_get_cq_event(c,channel,0,&cookie,&cookie),SV_INVALID_ARGUMENT);
    WANT(sv_destroy_comp_channel(c,channel),SV_INVALID_STATE);
    WANT(sv_ack_cq_events(c,a,1),SV_INVALID_ARGUMENT);
    OK(sv_req_notify_cq(c,a)); OK(sv_req_notify_cq(c,a));
    worker t=start(&w,c,channel);
    for(uint32_t i=0;i<64;i++){
        wr[i].wr_id=i+1;
        wr[i].local_mr=dst;
        wr[i].remote_mr=peer;
        if(i==0){wr[i].opcode=SV_WRITE;wr[i].len=bytes;wr[i].local_mr=src;}
        else if(i==63){wr[i].opcode=SV_READ;wr[i].len=bytes;}
        else {
            wr[i].opcode=SV_FAA;wr[i].len=8;wr[i].compare_add=1;
            wr[i].local_offset=bytes+(i-1)*8;
            wr[i].remote_offset=bytes;
        }
    }
    WANT(sv_post_send_sliding(c,q,wr,64,33),SV_INVALID_ARGUMENT);
    OK(sv_post_send_sliding(c,q,wr,64,8));
    join(t);
    CHECK(w.rc==SV_OK && w.cq==a && w.cookie==UINT64_C(0xabc000001234));
    WANT(sv_ack_cq_events(c,b,1),SV_INVALID_ARGUMENT);
    WANT(sv_ack_cq_events(c,a,2),SV_INVALID_ARGUMENT);
    WANT(sv_get_cq_event(c,channel,0,&got,&cookie),SV_TIMEOUT);
    /* Re-arming while older WCs exist must not replay an old event. */
    OK(sv_req_notify_cq(c,a));
    WANT(sv_get_cq_event(c,channel,0,&got,&cookie),SV_TIMEOUT);
    OK(sv_poll_cq(c,a,wc,64,&n)); CHECK(n==64);
    for(uint32_t i=0;i<n;i++){
        CHECK(wc[i].qp==q && wc[i].wr_id==wr[i].wr_id && wc[i].opcode==wr[i].opcode);
        CHECK(wc[i].status==SV_OK && wc[i].bytes==wr[i].len);
    }
    OK(sv_mr_read(c,dst,0,actual,bytes));
    CHECK(memcmp(data,actual,bytes)==0);
    OK(sv_mr_read(c,dst,bytes,before,sizeof(before)));
    for(unsigned i=0;i<62;i++)CHECK(before[i]==i);
    OK(sv_req_notify_cq(c,b));
    sv_wr recv={0},send={0};
    recv.remote_mr=peer;recv.wr_id=89;recv.len=8;recv.opcode=SV_RECV;
    send.local_mr=src;send.wr_id=90;send.len=8;send.opcode=SV_SEND;
    OK(sv_post_recv(c,q,&recv));OK(sv_post_send(c,q,&send));
    OK(sv_get_cq_event(c,channel,1000,&got,&cookie));
    CHECK(got==a && cookie==UINT64_C(0xabc000001234));
    OK(sv_ack_cq_events(c,a,2));
    WANT(sv_ack_cq_events(c,a,1),SV_INVALID_ARGUMENT);
    OK(sv_wait_cq(c,a,0,wc));CHECK(wc[0].wr_id==90 && wc[0].status==SV_OK);
    OK(sv_wait_cq(c,b,0,wc));CHECK(wc[0].wr_id==89 && wc[0].status==SV_OK);
    OK(sv_get_metrics(c,q,&qp)); OK(sv_get_metrics(c,0,&total));
    CHECK(qp.tx_bytes>bytes && qp.rx_bytes>bytes && qp.tx_bytes<total.tx_bytes && qp.rx_bytes<total.rx_bytes);
    CHECK(qp.rtt_samples && qp.rtt_p50_us<=qp.rtt_p95_us && qp.rtt_p95_us<=qp.rtt_p99_us && qp.rtt_p99_us<=qp.rtt_p999_us);
    CHECK(qp.cwnd>=2 && qp.cwnd<=32 && qp.rate_bps>0);
    if(p->flags&SV_NO_CC)CHECK(qp.cwnd==32 && qp.cc_decreases==0);
    OK(sv_destroy_qp(c,q));
    WANT(sv_get_metrics(c,q,&total),SV_INVALID_HANDLE);
    WANT(sv_destroy_cq(c,b),SV_INVALID_STATE);
    OK(sv_get_cq_event(c,channel,0,&got,&cookie));CHECK(got==b && cookie==42);
    WANT(sv_destroy_cq(c,b),SV_INVALID_STATE);
    OK(sv_ack_cq_events(c,b,1));
    OK(sv_destroy_cq(c,a));OK(sv_destroy_cq(c,b));
    t=start(&w,c,channel);
    OK(sv_destroy_comp_channel(c,channel));
    join(t);CHECK(w.rc==SV_INVALID_HANDLE && !w.cq && !w.cookie);
    OK(sv_dereg_mr(c,src)); OK(sv_dereg_mr(c,dst)); OK(sv_dereg_mr(c,peer));
    OK(sv_create_comp_channel(c,&channel));
    t=start(&w,c,channel);OK(sv_close(c));join(t);
    CHECK(w.rc==SV_INVALID_HANDLE && !w.cq && !w.cookie);
    free(data); free(actual);
    printf("PASS transport=%s private=%d cc=%d bytes=%u depth=8 writes=1 reads=1 faa=62 events=3 close_wakes=2 tx=%llu rx=%llu cwnd=%llu rtt_p99_us=%llu\n",
        label[p->backend],(p->flags&SV_PRIVATE)!=0,(p->flags&SV_NO_CC)==0,bytes,
        (unsigned long long)qp.tx_bytes,(unsigned long long)qp.rx_bytes,
        (unsigned long long)qp.cwnd,(unsigned long long)qp.rtt_p99_us);
}

static void external(int argc,char **argv) {
    sv_transport p={0};
    int server=strcmp(argv[1],"--serve")==0;
    CHECK(server || strcmp(argv[1],"--connect")==0);
    for(unsigned b=SV_SHM;b<=SV_TCP;b++)if(!strcmp(argv[2],label[b]))p.backend=b;
    CHECK(p.backend);
    if(p.backend==SV_SHM){
        CHECK(argc==4 && strlen(argv[3])<=sizeof(p.name));
        p.name_len=(uint32_t)strlen(argv[3]);
        memcpy(p.name,argv[3],p.name_len);
    }else {
        uint16_t port=(uint16_t)strtoul(argv[3],NULL,10);
        const uint8_t loop[4]={127,0,0,1};
        CHECK(port);
        if(p.backend==SV_TCP){
            CHECK(argc==4);
            if(server){p.local_port=port;memcpy(p.local_ipv4,loop,4);}
            else {p.peer_port=port;memcpy(p.peer_ipv4,loop,4);}
        }else {
            CHECK(argc==5);
            uint16_t other=(uint16_t)strtoul(argv[4],NULL,10);
            CHECK(other && other!=port);
            memcpy(p.local_ipv4,loop,4);memcpy(p.peer_ipv4,loop,4);
            p.local_port=server?port:other;p.peer_port=server?other:port;
        }
    }
    if(server){OK(sv_serve_transport(&p,SV_ACCESS_ALL));printf("PASS server=%s\n",label[p.backend]);}
    else session(&p);
}

int main(int argc,char **argv){
    CHECK(sizeof(sv_transport)==128 && sizeof(sv_metrics)==128);
    CHECK(offsetof(sv_transport,local_port)==16 && offsetof(sv_transport,name)==24);
    CHECK(offsetof(sv_transport,timeout_ms)==120 && offsetof(sv_metrics,rtt_p999_us)==120);
    if(argc>=4){external(argc,argv);return 0;}
    CHECK(argc==1);
    sv_transport p={0};
    sv_context id=7;
    WANT(sv_open_transport(NULL,&id),SV_INVALID_ARGUMENT);
    WANT(sv_open_transport(&p,&id),SV_INVALID_ARGUMENT);
    p.backend=SV_SHM;p.flags=SV_PRIVATE;p.reserved=1;
    WANT(sv_open_transport(&p,&id),SV_INVALID_ARGUMENT);
    p.reserved=0;
    WANT(sv_serve_transport(&p,SV_ACCESS_ALL),SV_INVALID_ARGUMENT);
    CHECK(id==7);
    for(uint32_t b=SV_SHM;b<=SV_TCP;b++){
        p.backend=b;
#ifndef _WIN32
        if(b==SV_RIO){WANT(sv_open_transport(&p,&id),SV_UNSUPPORTED);continue;}
#endif
        session(&p);
    }
    p.backend=SV_UDP;p.flags|=SV_NO_CC;
    session(&p);
    puts("PASS C99 V4 transport + completion channel + metrics");
    return 0;
}
