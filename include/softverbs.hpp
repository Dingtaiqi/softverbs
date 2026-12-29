// SPDX-License-Identifier: MIT OR Apache-2.0
#ifndef SOFTVERBS_HPP
#define SOFTVERBS_HPP

#include "softverbs_ibv.h"
#include <cerrno>
#include <exception>
#include <type_traits>
#include <utility>

// C++17. Each owner stores just the handle(s) needed by its C deleter.
// No ownership graph, extra allocations, reference counting or exceptions.
// Declare owners in dependency order, keep registered buffers alive and
// drain all outstanding WCs and event acknowledgements before destruction.
namespace softverbs {
namespace detail {

template<class T, auto Destroy>
class owner {
    T* value_ = nullptr;
    void dispose() noexcept {
        // Losing a busy object would leak a live registration. The explicit
        // close() path lets applications handle that state and retry.
        if (close() != 0 && value_) std::terminate();
    }
public:
    owner() noexcept = default;
    explicit owner(T* handle) noexcept : value_(handle) {}
    owner(const owner&) = delete;
    owner& operator=(const owner&) = delete;
    owner(owner&& src) noexcept : value_(src.release()) {}
    owner& operator=(owner&& src) noexcept {
        if (this != &src) {
            dispose();
            value_ = src.release();
        }
        return *this;
    }
    ~owner() noexcept { dispose(); }

    [[nodiscard]] T* get() const noexcept { return value_; }
    T* operator->() const noexcept { return value_; }
    explicit operator bool() const noexcept { return value_ != nullptr; }
    [[nodiscard]] T* release() noexcept { return std::exchange(value_,nullptr); }
    [[nodiscard]] int close() noexcept {
        if (!value_) return 0;
        const int rc = Destroy(value_);
        // A failed FIN still consumes the context. EBUSY preserves it.
        if (!rc || (std::is_same_v<T,ibv_context> && rc == EIO)) value_ = nullptr;
        return rc;
    }
};

inline int free_devices(ibv_device** p) noexcept { ibv_free_device_list(p); return 0; }
inline int ack_one(ibv_cq* cq) noexcept { ibv_ack_cq_events(cq,1); return 0; }
} // namespace detail

using device_list = detail::owner<ibv_device*,detail::free_devices>;
using context = detail::owner<ibv_context,ibv_close_device>;
using protection_domain = detail::owner<ibv_pd,ibv_dealloc_pd>;
using memory_region = detail::owner<ibv_mr,ibv_dereg_mr>;
using completion_channel = detail::owner<ibv_comp_channel,ibv_destroy_comp_channel>;
using completion_queue = detail::owner<ibv_cq,ibv_destroy_cq>;
using shared_receive_queue = detail::owner<ibv_srq,ibv_destroy_srq>;
using queue_pair = detail::owner<ibv_qp,ibv_destroy_qp>;
using completion_event = detail::owner<ibv_cq,detail::ack_one>;

[[nodiscard]] inline device_list devices(int* count = nullptr) noexcept {
    return device_list(ibv_get_device_list(count));
}
[[nodiscard]] inline context open(ibv_device* dev) noexcept {
    return context(ibv_open_device(dev));
}
[[nodiscard]] inline context open(const sv_transport& transport) noexcept {
    return context(sv_ibv_open_transport(&transport));
}
[[nodiscard]] inline protection_domain allocate(const context& ctx) noexcept {
    return protection_domain(ibv_alloc_pd(ctx.get()));
}
[[nodiscard]] inline memory_region register_memory(const protection_domain& pd,
                                                   void* data, size_t bytes, int flags) noexcept {
    return memory_region(ibv_reg_mr(pd.get(),data,bytes,flags));
}
[[nodiscard]] inline completion_channel create_channel(const context& ctx) noexcept {
    return completion_channel(ibv_create_comp_channel(ctx.get()));
}
[[nodiscard]] inline completion_queue create_cq(const context& ctx, int depth,
                                                void* cookie = nullptr,
                                                const completion_channel* ch = nullptr) noexcept {
    return completion_queue(ibv_create_cq(ctx.get(),depth,cookie,ch ? ch->get() : nullptr,0));
}
[[nodiscard]] inline shared_receive_queue create_srq(const protection_domain& pd,
                                                     ibv_srq_init_attr& init) noexcept {
    return shared_receive_queue(ibv_create_srq(pd.get(),&init));
}
[[nodiscard]] inline queue_pair create_qp(const protection_domain& pd,
                                          ibv_qp_init_attr& init) noexcept {
    return queue_pair(ibv_create_qp(pd.get(),&init));
}
[[nodiscard]] inline int arm(const completion_queue& cq, bool solicited = false) noexcept {
    return ibv_req_notify_cq(cq.get(),solicited ? 1 : 0);
}

// One event owner acknowledges exactly one delivered event. A default or
// moved-from owner does nothing. The CQ's context remains available as
// ev->cq_context until the acknowledgement. Check errno on an empty result.
[[nodiscard]] inline completion_event wait(const completion_channel& channel,
                                          uint32_t timeout_ms = UINT32_MAX) noexcept {
    ibv_cq* cq = nullptr;
    void* cookie = nullptr;
    const int rc = sv_ibv_get_cq_event_ms(channel.get(),&cq,&cookie,timeout_ms);
    return completion_event(rc ? nullptr : cq);
}

// The numeric sv_* interface owns every child at session scope. Destroying
// the session joins the submission worker and releases all its resources.
class session {
    sv_context value_ = 0;
public:
    session() noexcept = default;
    explicit session(sv_context handle) noexcept : value_(handle) {}
    session(const session&) = delete;
    session& operator=(const session&) = delete;
    session(session&& src) noexcept : value_(src.release()) {}
    session& operator=(session&& src) noexcept {
        if (this != &src) {
            static_cast<void>(close());
            value_ = src.release();
        }
        return *this;
    }
    ~session() noexcept { static_cast<void>(close()); }
    [[nodiscard]] int open(const sv_transport* transport = nullptr) noexcept {
        if (value_) return SV_INVALID_STATE;
        return transport ? sv_open_transport(transport,&value_) : sv_open(&value_);
    }
    [[nodiscard]] sv_context get() const noexcept { return value_; }
    explicit operator bool() const noexcept { return value_ != 0; }
    [[nodiscard]] sv_context release() noexcept { return std::exchange(value_,0); }
    [[nodiscard]] int close() noexcept { return value_ ? sv_close(release()) : SV_OK; }
};

static_assert(sizeof(context)==sizeof(ibv_context*));
static_assert(sizeof(session)==sizeof(sv_context));
static_assert(sizeof(completion_event)==sizeof(ibv_cq*));
} // namespace softverbs

#endif
