/* SPDX-License-Identifier: MIT OR Apache-2.0 */
/* Standalone consumer of only the public header and OS threading APIs. */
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
typedef HANDLE worker;
#define THREAD_FN DWORD WINAPI
#else
#include <dirent.h>
#include <pthread.h>
typedef pthread_t worker;
#define THREAD_FN void *
#endif
#define CHECK(x) do { if(!(x)){fprintf(stderr,"FAIL %d %s\n",__LINE__,#x);exit(1);} } while(0)
#define WANT(x,n) do { int32_t rc_=(x); if(rc_!=(n)){fprintf(stderr,"FAIL %d %s got %d expected %d\n",__LINE__,#x,(int)rc_,(int)(n));exit(1);} } while(0)
#define OK(x) WANT(x,SV_OK)

static const char *label[]={"none","shm","udp","rio","tcp"};
#include "endpoint.h"

typedef struct {
    sv_context ctx;
    sv_srq srq;
    sv_qp qp;
    sv_mr src;
    uint32_t index;
    int32_t rc;
} task;

static THREAD_FN run(void *arg) {
    task *t=arg;
    if(!t->qp) {
        t->rc=sv_wait_srq_event(t->ctx,t->srq,5000);
    } else {
        sv_wr w={0};
        w.local_mr=t->src;
        w.local_offset=t->index;
        w.opcode=SV_SEND;
        w.len=1;
        for(unsigned i=0;i<16;i++) {
            w.wr_id=(t->index+1)*100+i;
            OK(sv_post_send(t->ctx,t->qp,&w));
        }
    }
    return 0;
}

static worker start(task *t) {
    worker w;
#ifdef _WIN32
    w=CreateThread(NULL,0,run,t,0,NULL);
    CHECK(w!=NULL);
#else
    CHECK(pthread_create(&w,NULL,run,t)==0);
#endif
    return w;
}

static void join(worker w) {
#ifdef _WIN32
    CHECK(WaitForSingleObject(w,10000)==WAIT_OBJECT_0);
    CHECK(CloseHandle(w));
#else
    CHECK(pthread_join(w,NULL)==0);
#endif
}

static unsigned handles(void) {
#ifdef _WIN32
    DWORD count=0;
    CHECK(GetProcessHandleCount(GetCurrentProcess(),&count));
    return (unsigned)count;
#else
    DIR *d=opendir("/proc/self/fd");
    unsigned n=0;
    CHECK(d!=NULL);
    while(readdir(d))n++;
    CHECK(closedir(d)==0);
    return n;
#endif
}

static void session(const sv_transport *p,int report) {
    sv_context c;
    sv_srq pool=73;
    sv_qp q[2],invalid=77;
    sv_comp_channel ch;
    sv_cq tx,rx;
    sv_wr recv={0},send={0};
    sv_mr src,peer;
    sv_wc a[32],b[32];
    sv_cq_event events[2]={{0}};
    uint32_t n,bytes,rank[2]={0,0};
    uint8_t markers[2]={0x31,0x98},data[32]={0};
    char trace[SV_TRACE_CAPACITY];
    worker threads[3];
    task tasks[3]={{0}};
    OK(sv_open_transport(p,&c));
    OK(sv_create_comp_channel(c,&ch));
    OK(sv_create_cq_ex(c,64,ch,UINT64_C(0x1111222233334444),&tx));
    OK(sv_create_cq_ex(c,64,ch,42,&rx));
    OK(sv_reg_mr(c,64,SV_LOCAL_WRITE,&src));
    OK(sv_reg_remote_mr(c,64,SV_ACCESS_ALL,&peer));
    OK(sv_mr_write(c,src,0,markers,2));
    WANT(sv_create_srq(c,0,0,&pool),SV_INVALID_ARGUMENT);
    WANT(sv_create_srq(c,32,33,&pool),SV_INVALID_ARGUMENT);
    WANT(sv_create_srq(c,65,1,&pool),SV_INVALID_ARGUMENT);
    CHECK(pool==73);
    OK(sv_create_srq(c,32,8,&pool));
    WANT(sv_create_qp_srq(c,tx,rx,ch,&invalid),SV_INVALID_HANDLE);
    CHECK(invalid==77);
    for(unsigned i=0;i<2;i++)OK(sv_create_qp_srq(c,tx,rx,pool,&q[i]));
    WANT(sv_destroy_srq(c,pool),SV_INVALID_STATE);
    WANT(sv_modify_srq(c,pool,33),SV_LOCAL_LENGTH);
    WANT(sv_wait_srq_event(c,pool,0),SV_TIMEOUT);
    recv.opcode=SV_RECV;
    recv.len=1;
    recv.remote_mr=peer;
    WANT(sv_post_recv(c,q[0],&recv),SV_INVALID_STATE);
    WANT(sv_post_srq_recv(c,pool,NULL),SV_INVALID_ARGUMENT);
    recv.remote_offset=64;
    WANT(sv_post_srq_recv(c,pool,&recv),SV_REMOTE_ACCESS);
    for(unsigned i=0;i<32;i++) {
        recv.wr_id=1000+i;
        recv.remote_offset=i;
        OK(sv_post_srq_recv(c,pool,&recv));
    }
    WANT(sv_post_srq_recv(c,pool,&recv),SV_QUEUE_FULL);
    WANT(sv_dereg_mr(c,peer),SV_INVALID_STATE);
    send.local_mr=src;
    send.opcode=SV_SEND;
    send.len=2;
    OK(sv_post_send(c,q[0],&send));
    OK(sv_poll_cq_batch(c,tx,a,1,&n));
    CHECK(n==1 && a[0].status==SV_LOCAL_LENGTH);
    OK(sv_poll_cq_batch(c,rx,b,32,&n));
    CHECK(n==0);
    OK(sv_req_notify_cq(c,tx));
    OK(sv_req_notify_cq(c,rx));
    tasks[2].ctx=c;
    tasks[2].srq=pool;
    tasks[2].rc=123;
    threads[2]=start(&tasks[2]);
    for(unsigned i=0;i<2;i++) {
        tasks[i].ctx=c;
        tasks[i].src=src;
        tasks[i].qp=q[i];
        tasks[i].index=i;
        threads[i]=start(&tasks[i]);
    }
    for(unsigned i=0;i<3;i++)join(threads[i]);
    CHECK(tasks[2].rc==SV_OK);
    WANT(sv_wait_srq_event(c,pool,0),SV_TIMEOUT);
    n=83;
    WANT(sv_wait_cq_events(c,ch,0,events,0,&n),SV_INVALID_ARGUMENT);
    CHECK(n==83);
    OK(sv_wait_cq_events(c,ch,0,events,2,&n));
    CHECK(n==2 && events[0].cq==tx && events[0].cookie==UINT64_C(0x1111222233334444));
    CHECK(events[1].cq==rx && events[1].cookie==42);
    WANT(sv_wait_cq_events(c,ch,1,events,2,&n),SV_TIMEOUT);
    CHECK(n==2 && events[1].cookie==42);
    WANT(sv_ack_cq_events(c,tx,2),SV_INVALID_ARGUMENT);
    OK(sv_ack_cq_events(c,tx,1));
    OK(sv_ack_cq_events(c,rx,1));
    OK(sv_poll_cq_batch(c,tx,a,5,&n));
    CHECK(n==5);
    OK(sv_poll_cq_batch(c,tx,a+5,27,&n));
    CHECK(n==27);
    OK(sv_poll_cq_batch(c,rx,b,32,&n));
    CHECK(n==32);
    for(unsigned i=0;i<32;i++) {
        unsigned k=a[i].qp==q[0]?0:1;
        CHECK(a[i].qp==q[k] && a[i].wr_id==(k+1)*100+rank[k]++);
        CHECK(a[i].opcode==SV_SEND && a[i].status==SV_OK && a[i].bytes==1);
        CHECK(b[i].wr_id==1000+i && b[i].qp==a[i].qp);
        CHECK(b[i].opcode==SV_RECV && b[i].status==SV_OK && b[i].bytes==1);
    }
    CHECK(rank[0]==16 && rank[1]==16);
    send.opcode=SV_READ;
    send.remote_mr=peer;
    send.wr_id=999;
    send.len=32;
    send.local_offset=16;
    OK(sv_req_notify_cq(c,tx));
    OK(sv_post_send_async(c,q[1],&send,1,1));
    memset(&send,0,sizeof(send));
    OK(sv_wait_cq_events(c,ch,5000,events,2,&n));
    CHECK(n==1 && events[0].cq==tx);
    OK(sv_ack_cq_events(c,tx,1));
    OK(sv_poll_cq_batch(c,tx,a,32,&n));
    CHECK(n==1 && a[0].wr_id==999 && a[0].status==SV_OK && a[0].bytes==32);
    OK(sv_mr_read(c,src,16,data,32));
    for(unsigned i=0;i<32;i++)CHECK(data[i]==markers[b[i].qp==q[0]?0:1]);
    /* An entire batch can cross the limit without ending exactly one below. */
    OK(sv_modify_srq(c,pool,2));
    sv_wr writes[3]={{0}};
    for(unsigned i=0;i<3;i++) {
        recv.wr_id=300+i;
        OK(sv_post_srq_recv(c,pool,&recv));
        writes[i].opcode=SV_WRITE_WITH_IMM;
        writes[i].local_mr=src;
        writes[i].remote_mr=peer;
        writes[i].remote_offset=48+i;
        writes[i].len=1;
        writes[i].immediate=0xabcdef00u+i;
    }
    OK(sv_post_send_async(c,q[0],writes,3,3));
    OK(sv_wait_srq_event(c,pool,5000));
    /* A snapshot synchronizes with the end of this session's submission. */
    OK(sv_get_trace_json(c,NULL,0,&bytes));
    CHECK(bytes>1 && bytes<=sizeof(trace));
    n=76;trace[0]='!';
    WANT(sv_get_trace_json(c,trace,1,&n),SV_LOCAL_LENGTH);
    CHECK(n==76 && trace[0]=='!');
    OK(sv_get_trace_json(c,trace,sizeof(trace),&n));
    CHECK(n==strlen(trace)+1 && strstr(trace,"\"qps\":2") && strstr(trace,"\"srqs\":1"));
    CHECK(strstr(trace,"\"async_admitted\":4") && strstr(trace,"\"async_completed\":4"));
    CHECK(strstr(trace,"\"async_aborted\":0") && strstr(trace,"\"cq_pending\":6"));
    CHECK(strstr(trace,"\"posted_receives\":0") && strstr(trace,"\"cc\":\"V5\""));
    CHECK(strstr(trace,"\"events_delivered\":3") && strstr(trace,"\"events_unacked\":0"));
    if(report)printf("{\"backend\":\"%s\",\"trace\":%s}\n",label[p->backend],trace);
    OK(sv_poll_cq_batch(c,tx,a,32,&n)); CHECK(n==3);
    OK(sv_poll_cq_batch(c,rx,b,32,&n)); CHECK(n==3);
    for(unsigned i=0;i<3;i++) {
        CHECK(a[i].status==SV_OK && b[i].qp==q[0] && b[i].wr_id==300+i);
        CHECK(b[i].flags==SV_WC_WITH_IMM && b[i].immediate==0xabcdef00u+i);
    }
    OK(sv_modify_srq(c,pool,0));
    OK(sv_post_srq_recv(c,pool,&recv));
    OK(sv_destroy_qp(c,q[0]));
    WANT(sv_destroy_srq(c,pool),SV_INVALID_STATE);
    OK(sv_destroy_qp(c,q[1]));
    WANT(sv_dereg_mr(c,peer),SV_INVALID_STATE);
    tasks[2].rc=123;
    threads[2]=start(&tasks[2]);
    OK(sv_destroy_srq(c,pool));
    join(threads[2]);
    CHECK(tasks[2].rc==SV_INVALID_HANDLE);
    WANT(sv_post_srq_recv(c,pool,&recv),SV_INVALID_HANDLE);
    OK(sv_dereg_mr(c,peer));
    OK(sv_dereg_mr(c,src));
    OK(sv_destroy_cq(c,rx));
    OK(sv_destroy_cq(c,tx));
    OK(sv_destroy_comp_channel(c,ch));
    OK(sv_close(c));
    if(report)fprintf(stderr,"PASS v5 %s shared_receives=35 qps=2 async=4 events=3\n",label[p->backend]);
}

int main(int argc,char **argv) {
    CHECK(sv_abi_version()==1 && sizeof(sv_srq)==8);
    CHECK(sizeof(sv_cq_event)==16 && offsetof(sv_cq_event,cookie)==8);
    if(argc>1) {
        int server=!strcmp(argv[1],"--serve");
        CHECK(server || !strcmp(argv[1],"--connect"));
        sv_transport p=test_endpoint(argc,argv,server);
        p.flags=SV_CC_V5;
        if(server)OK(sv_serve_transport(&p,SV_ACCESS_ALL));
        else session(&p,1);
        return 0;
    }
    sv_transport p={0};
    sv_context bad=34;
    p.backend=SV_SHM;
    p.flags=SV_PRIVATE|SV_CC_V5|SV_NO_CC;
    WANT(sv_open_transport(&p,&bad),SV_INVALID_ARGUMENT);
    CHECK(bad==34);
    p.flags=SV_PRIVATE|SV_CC_V5;
    for(unsigned backend=SV_SHM;backend<=SV_TCP;backend++) {
#ifndef _WIN32
        if(backend==SV_RIO)continue;
#endif
        p.backend=backend;
        session(&p,0);
        unsigned before=handles();
        session(&p,1);
        session(&p,0);
        unsigned after=handles();
        fprintf(stderr,"backend=%s handles_before=%u handles_after=%u delta=%d\n",label[backend],before,after,(int)after-(int)before);
        CHECK(before==after);
    }
    return 0;
}
