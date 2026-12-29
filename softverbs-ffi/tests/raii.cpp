// SPDX-License-Identifier: MIT OR Apache-2.0
#include "softverbs.hpp"
#include <array>
#include <cstdio>
#include <cstdlib>
#include <utility>

#define CHECK(v) do { if (!(v)) { std::fprintf(stderr,"FAIL %d %s errno=%d\n",__LINE__,#v,errno);std::abort(); } } while (0)
namespace sv = softverbs;

template <typename T> constexpr bool thin_owner =
    sizeof(T) == sizeof(void*) && std::is_nothrow_move_constructible_v<T> &&
    std::is_nothrow_move_assignable_v<T> && std::is_nothrow_destructible_v<T> &&
    !std::is_copy_constructible_v<T> && !std::is_copy_assignable_v<T>;

static_assert(thin_owner<sv::context> && thin_owner<sv::device_list>);
static_assert(thin_owner<sv::completion_channel> && thin_owner<sv::completion_queue>);
static_assert(thin_owner<sv::protection_domain> && thin_owner<sv::memory_region>);
static_assert(thin_owner<sv::queue_pair> && thin_owner<sv::shared_receive_queue>);
static_assert(thin_owner<sv::completion_event> && thin_owner<sv::session>);

static void run(const sv::context& ctx) {
    std::array<uint64_t,4> data{73,88,1,99};
    auto pd = sv::allocate(ctx);
    auto channel = sv::create_channel(ctx);
    auto cq = sv::create_cq(ctx,8,&data,&channel);
    auto mr = sv::register_memory(pd,data.data(),sizeof(data),
                           IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_ATOMIC);
    CHECK(pd && channel && cq && mr);
    CHECK(pd.close()==EBUSY && pd && channel.close()==EBUSY && channel);
    ibv_srq_init_attr sa{};
    sa.attr.max_sge=1;
    sa.attr.max_wr=4;
    sa.attr.srq_limit=1;
    auto pool = sv::create_srq(pd,sa);
    CHECK(pool);
    ibv_qp_init_attr init{};
    init.qp_type=IBV_QPT_RC;
    init.cap.max_send_wr=4;
    init.cap.max_send_sge=1;
    init.send_cq=init.recv_cq=cq.get();
    init.srq=pool.get();
    auto original = sv::create_qp(pd,init);
    CHECK(original && cq.close()==EBUSY && pool.close()==EBUSY);
    sv::queue_pair qp;
    qp = std::move(original);
    CHECK(qp && !original);
    ibv_sge from{reinterpret_cast<uintptr_t>(&data[0]),8,mr->lkey};
    ibv_sge to{reinterpret_cast<uintptr_t>(&data[1]),8,mr->lkey};
    ibv_recv_wr receive{44,nullptr,&to,1};
    CHECK(ibv_post_srq_recv(pool.get(),&receive,nullptr)==0);
    CHECK(mr.close()==EBUSY && mr);
    ibv_send_wr send{};
    send.wr_id=45;
    send.sg_list=&from;
    send.num_sge=1;
    send.send_flags=IBV_SEND_SIGNALED | IBV_SEND_SOLICITED;
    send.opcode=IBV_WR_SEND;
    CHECK(sv::arm(cq,true)==0);
    CHECK(!sv::wait(channel,0) && errno==EAGAIN);
    CHECK(ibv_post_send(qp.get(),&send,nullptr)==0);
    auto event=sv::wait(channel,2000);
    CHECK(event && event.get()==cq.get() && event->cq_context==&data);
    auto pending=std::move(event);
    CHECK(!event && pending);
    std::array<ibv_wc,4> wcs{};
    CHECK(ibv_poll_cq(cq.get(),4,wcs.data())==2);
    CHECK(wcs[0].wr_id==45 && wcs[1].wr_id==44 && wcs[1].opcode==IBV_WC_RECV);
    CHECK(wcs[0].status==IBV_WC_SUCCESS && wcs[1].status==IBV_WC_SUCCESS);
    CHECK(sv_ibv_wait_srq_event_ms(pool.get(),0)==0);
    CHECK(data[0]==data[1] && data[0]==73);
    CHECK(sv::arm(cq)==0);
    send.send_flags=IBV_SEND_SIGNALED;
    send.opcode=IBV_WR_ATOMIC_FETCH_AND_ADD;
    send.wr.atomic.remote_addr=reinterpret_cast<uintptr_t>(&data[2]);
    send.wr.atomic.rkey=mr->rkey;
    send.wr.atomic.compare_add=UINT64_MAX;
    CHECK(ibv_post_send(qp.get(),&send,nullptr)==0);
    {
        auto ready=sv::wait(channel);
        CHECK(ready && ready.get()==cq.get());
        CHECK(ibv_poll_cq(cq.get(),4,wcs.data())==1);
        CHECK(wcs[0].opcode==IBV_WC_FETCH_ADD && wcs[0].status==IBV_WC_SUCCESS);
        CHECK(wcs[0].byte_len==8 && data[0]==1 && data[2]==0);
    }
    CHECK(qp.close()==0 && !qp);
    CHECK(cq.close()==EBUSY && cq);
    CHECK(pending.close()==0 && !pending);
    // Destructors release the SRQ, region, CQ, channel and PD in that order.
}

int main() {
    int count=0;
    auto list=sv::devices(&count);
#ifdef _WIN32
    CHECK(list && count==4);
#else
    CHECK(list && count==3);
#endif
    for(int i=0;i<count;i++) {
        auto dev=list.get()[i];
        auto ctx=sv::open(dev);
        CHECK(ctx && ctx->device==dev);
        for(int trial=0;trial<3;trial++) run(ctx);
        CHECK(ctx.close()==0 && !ctx && ctx.close()==0);
        std::printf("PASS C++17 RAII backend=%s cycles=3 busy_retry=1 SRQ=1 event_ack=1\n",
                    ibv_get_device_name(dev));
    }
    sv_transport p{};
    p.backend=SV_SHM;
    p.flags=SV_PRIVATE;
    auto alt=sv::open(p);
    CHECK(alt);
    sv::context ctx(alt.release());
    CHECK(!alt && ctx);
    run(ctx);
    sv::session numeric;
    CHECK(numeric.open(&p)==SV_OK && numeric.open()==SV_INVALID_STATE);
    sv_cq completion=0;
    CHECK(sv_create_cq(numeric.get(),8,&completion)==SV_OK && completion);
    auto moved=std::move(numeric);
    CHECK(!numeric && moved && moved.close()==SV_OK && !moved);
    CHECK(numeric.open()==SV_OK);
    std::puts("PASS softverbs C++17 move-only single-word owners and numeric session cleanup");
}
