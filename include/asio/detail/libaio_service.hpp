//
// detail/libaio_service.hpp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Copyright (c) 2026 gycherish (gy_mydream@163.com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef ASIO_DETAIL_LIBAIO_SERVICE_HPP
#define ASIO_DETAIL_LIBAIO_SERVICE_HPP

#if defined(_MSC_VER) && (_MSC_VER >= 1200)
# pragma once
#endif // defined(_MSC_VER) && (_MSC_VER >= 1200)

#include "asio/detail/config.hpp"

#if defined(ASIO_HAS_AIO) && defined(ASIO_HAS_EVENTFD)

#include "asio/execution_context.hpp"
#include "asio/detail/atomic_count.hpp"
#include "asio/detail/conditionally_enabled_mutex.hpp"
#include "asio/detail/libaio_operation.hpp"
#include "asio/detail/object_pool.hpp"
#include "asio/detail/reactor.hpp"
#include "asio/detail/slim_mutex.hpp"

#include "asio/detail/push_options.hpp"

namespace asio {
namespace detail {

class libaio_service : public execution_context_service_base<libaio_service> {
private:
    using mutex = conditionally_enabled_mutex<slim_mutex>;
public:
    struct io_object;
    // Tracks one operation from submission to completion. The iocb's data
    // points here, so the completion event leads back to the operation.
    class io_slot : operation {
        friend class libaio_service;
        friend class object_pool<io_slot, execution_context::allocator<void>>;
        // used by object_pool
        io_slot* next_{nullptr};
        io_slot* prev_{nullptr};

        io_object* io_object_{nullptr};
        libaio_operation* op_{nullptr};
        bool cancel_requested_{false};

    public:
        ASIO_DECL io_slot();

    private:
        ASIO_DECL void set_result(int r) { task_result_ = static_cast<unsigned>(r); }
        ASIO_DECL operation* perform_io(int result);
        ASIO_DECL static void do_complete(void* owner, operation* base, int error_value, std::size_t bytes_transferred);
    };

    struct io_object {
        // used by object_pool
        io_object* next_;
        io_object* prev_;

        mutex mutex_;
        libaio_service* service_;
        // Every operation carries its own offset, so none waits for another:
        // each is submitted at once and holds a slot until it completes.
        object_pool<io_slot, execution_context::allocator<void>> slots_;
        bool shutdown_;

        ASIO_DECL io_object(const execution_context::allocator<void>& a, bool locking, int spin_count)
            : mutex_(locking, spin_count), slots_(a, 0) {}
    };
    using per_io_object_data = io_object*;

    ASIO_DECL libaio_service(asio::execution_context& ctx);
    ASIO_DECL ~libaio_service();

    // api for execution_context::service
    ASIO_DECL virtual void shutdown() override;
    ASIO_DECL virtual void notify_fork(execution_context::fork_event event) override;

    ASIO_DECL void init_task();

    ASIO_DECL void register_io_object(per_io_object_data& io_obj);
    ASIO_DECL void deregister_io_object(per_io_object_data& io_obj);
    ASIO_DECL void cleanup_io_object(per_io_object_data& io_obj);

    ASIO_DECL void post_immediate_completion(operation* op, bool is_continuation);

    ASIO_DECL void start_op(per_io_object_data& io_obj, libaio_operation* op, bool is_continuation);
    ASIO_DECL void cancel_ops(per_io_object_data& io_obj);
    ASIO_DECL void cancel_op(per_io_object_data& io_obj, void* cancel_key);

    ASIO_DECL void reap_io(op_queue<operation>& ops);

private:
    ASIO_DECL void submit_ops();
    ASIO_DECL void post_submit_op(mutex::scoped_lock& lock);
    ASIO_DECL bool do_cancel_ops(per_io_object_data& io_obj);
    ASIO_DECL void cancel_slot(io_slot* slot);
    ASIO_DECL void do_cancel(libaio_operation* op);

    ASIO_DECL void init_libaio();
    ASIO_DECL void register_with_reactor();
    
    ASIO_DECL io_object* allocate_io_object();
    ASIO_DECL void free_io_object(io_object* io_obj);

private:
    class event_fd_read_op;
    enum {
        aio_batch_submit_size = 128,
        aio_queue_size = 1024 
    };

    class submit_batch_op : operation {
        friend class libaio_service;
        libaio_service* service_;
        ASIO_DECL submit_batch_op(libaio_service* s);
        ASIO_DECL static void do_complete(void* owner, operation* base, int error_value, std::size_t bytes_transferred);
    };

    scheduler& scheduler_;
    ::io_context_t aio_{nullptr};
    
    mutex mutex_;
    bool shutdown_;
    const bool io_locking_;
    const int io_locking_spin_count_;
    std::vector<::iocb*> pending_submit_ops_;
    atomic_count outstanding_op_cnt_{0};
    submit_batch_op submit_batch_op_;
    bool is_pending_submit_batch_op_{false};

    struct perform_io_cleanup_on_block_exit;
    friend struct perform_io_cleanup_on_block_exit;

    mutex registration_mutex_;
    object_pool<io_object, execution_context::allocator<void>> registered_io_objects_;

    reactor& reactor_;
    reactor::per_descriptor_data reactor_data_{nullptr};
    int event_fd_{-1};
};

} // namespace detail
} // namespace asio


#include "asio/detail/pop_options.hpp"

#if defined(ASIO_HEADER_ONLY)
#include "asio/detail/impl/libaio_service.ipp"
#endif // ASIO_HEADER_ONLY

#endif // defined(ASIO_HAS_AIO) && defined(ASIO_HAS_EVENTFD)

#endif // ASIO_DETAIL_LIBAIO_SERVICE_HPP
