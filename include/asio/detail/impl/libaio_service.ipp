//
// detail/libaio_service.ipp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Copyright (c) 2026 gycherish (gy_mydream@163.com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef ASIO_DETAIL_LIBAIO_SERVICE_IPP
#define ASIO_DETAIL_LIBAIO_SERVICE_IPP

#if defined(_MSC_VER) && (_MSC_VER >= 1200)
# pragma once
#endif // defined(_MSC_VER) && (_MSC_VER >= 1200)

#include "asio/detail/config.hpp"

#if defined(ASIO_HAS_AIO) && defined(ASIO_HAS_EVENTFD)

#include "asio/detail/libaio_service.hpp"

#include "asio/detail/push_options.hpp"

namespace asio {
namespace detail {

class libaio_service::event_fd_read_op : public reactor_op {
public:
    event_fd_read_op(libaio_service *s) 
        : reactor_op(asio::error_code(), &event_fd_read_op::do_perform,
        event_fd_read_op::do_complete),
        service_(s) {}

    static status do_perform(reactor_op *base) {
        event_fd_read_op *o(static_cast<event_fd_read_op *>(base));
        for (;;) {
            // Only perform one read. The kernel maintains an atomic counter.
            uint64_t counter(0);
            errno = 0;
            int bytes_read = ::read(o->service_->event_fd_, &counter, sizeof(uint64_t));
            if (bytes_read < 0 && errno == EINTR)
                continue;
            break;
        }
        op_queue<operation> ops;
        o->service_->reap_io(ops);
        o->service_->scheduler_.post_deferred_completions(ops);
        return not_done;
    }

    static void do_complete(void *, operation *base, int, std::size_t) {
        event_fd_read_op *o(static_cast<event_fd_read_op *>(base));
        delete o;
    }

private:
    libaio_service *service_;
};

libaio_service::libaio_service(asio::execution_context &ctx)
    : execution_context_service_base<libaio_service>(ctx),
      scheduler_(use_service<scheduler>(ctx)),
      mutex_(config(ctx).get("reactor", "registration_locking", true),
             config(ctx).get("reactor", "registration_locking_spin_count", 0)),
      shutdown_(false),
      io_locking_(config(ctx).get("reactor", "io_locking", true)),
      io_locking_spin_count_(config(ctx).get("reator", "io_locking_spin_count", 0)),
      submit_batch_op_(this),
      registration_mutex_(mutex_.enabled()),
      registered_io_objects_(execution_context::allocator<void>(ctx),
            config(ctx).get("reactor", "preallocated_io_objects", 0),
            io_locking_, io_locking_spin_count_),
      reactor_(use_service<reactor>(ctx)) 
{
    reactor_.init_task();
    init_libaio();
    register_with_reactor();
}

libaio_service::~libaio_service() {
    if (aio_) {
        ::io_queue_release(aio_);
    }
    if (event_fd_ != -1) {
        ::close(event_fd_);
    }
}

// only call this function in execution's destructor?
void libaio_service::shutdown() {
    mutex::scoped_lock lock(mutex_);
    shutdown_ = true;
    lock.unlock();

    op_queue<operation> ops;
    while (io_object *io_obj = registered_io_objects_.first()) {
        for (int i = 0; i < max_ops; ++i) {
            if (io_obj->queues_[i].op_queue_.empty()) {
                continue;
            }
            do_cancel(io_obj->queues_[i].op_queue_.front());
            ops.push(io_obj->queues_[i].op_queue_);
        }
        io_obj->shutdown_ = true;
        registered_io_objects_.free(io_obj);
    }

    // wait for all operations to be cancelled
    while (outstanding_op_cnt_ > 0) {
        ::io_event evs[8];
        auto res = ::io_getevents(aio_, 0, 8, evs, nullptr);
        if (res > 0) {
            decrement(outstanding_op_cnt_, res);
        }
        if (res == -EINTR) {
            continue;
        }
        break;
    }

    // discard all operations
    scheduler_.abandon_operations(ops);
}

void libaio_service::notify_fork(execution_context::fork_event event) {
    switch (event) {
    case execution_context::fork_prepare: {
        mutex::scoped_lock registration_lock(registration_mutex_);
        while (io_object *io_obj = registered_io_objects_.first()) {
            mutex::scoped_lock io_object_lock(io_obj->mutex_);
            for (int i = 0; i < max_ops; ++i) {
                if (io_obj->queues_[i].op_queue_.empty() || io_obj->queues_[i].cancel_requested_) {
                    continue;
                }
                // cancel op
                do_cancel(io_obj->queues_[i].op_queue_.front());
            }
        }
        op_queue<operation> ops;
        // wait for all operations to be cancelled
        while (outstanding_op_cnt_ > 0) {
            ::io_event evs[8];
            auto res = ::io_getevents(aio_, 0, 8, evs, nullptr);
            if (res > 0) {
                decrement(outstanding_op_cnt_, res);
                for (int i = 0; i < res; ++i) {
                    io_queue* io_q = static_cast<io_queue*>(evs[i].data);
                    io_q->set_result(evs[i].res);
                    ops.push(io_q);
                }
                continue;
            }
            if (res == -EINTR) {
                continue;
            }
            break;
        }
        scheduler_.post_deferred_completions(ops);
        register_with_reactor();
        break;
    }
    case execution_context::fork_child: {
        ::io_destroy(aio_);
        init_libaio();
        register_with_reactor();
        break;
    }
    case execution_context::fork_parent: {
        register_with_reactor();
        break;
    }
    }
}

void libaio_service::register_io_object(per_io_object_data& io_obj) {
    io_obj = allocate_io_object();
    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    io_obj->service_ = this;
    io_obj->shutdown_ = false;
    for (int i = 0; i < max_ops; ++i) {
        io_obj->queues_[i].io_object_ = io_obj;
        io_obj->queues_[i].cancel_requested_ = false;
    }
}

void libaio_service::deregister_io_object(per_io_object_data& io_obj) {
    if (!io_obj) {
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    if (!io_obj->shutdown_) {
        op_queue<operation> ops;
        bool need_cancel = do_cancel_ops(io_obj, ops);
        io_obj->shutdown_ = true;
        io_object_lock.unlock();
        scheduler_.post_deferred_completions(ops);
        // avoid free by user
        if (need_cancel) {
            io_obj = nullptr;
        }
    }
    else {
        io_obj = nullptr;
    }
}

void libaio_service::cleanup_io_object(per_io_object_data& io_obj) {
    if (io_obj) {
        free_io_object(io_obj);
        io_obj = nullptr;
    }
}

void libaio_service::post_immediate_completion(operation* op, bool is_continuation) {
    scheduler_.post_immediate_completion(op, is_continuation);
}

void libaio_service::start_op(int op_type, per_io_object_data& io_obj, libaio_operation* op, bool is_continuation) {
    if (!io_obj) {
        op->ec_ = asio::error::bad_descriptor;
        post_immediate_completion(op, is_continuation);
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    if (io_obj->shutdown_) {
        io_object_lock.unlock();
        post_immediate_completion(op, is_continuation);
        return;
    }

    if (io_obj->queues_[op_type].op_queue_.empty()) {
        io_obj->queues_[op_type].op_queue_.push(op);
        io_object_lock.unlock();
        mutex::scoped_lock lock(mutex_);
        if (outstanding_op_cnt_ < aio_queue_size) {
            increment(outstanding_op_cnt_, 1);
            op->prepare(&io_obj->queues_[op_type]);
            ::io_set_eventfd(&op->iocb_, event_fd_);
            scheduler_.work_started();
            pending_submit_ops_.push_back(&op->iocb_);
            post_submit_op(lock);
        }
        else {
            lock.unlock();
            // try submit later
            io_obj->queues_[op_type].set_result(-ENOBUFS);
            post_immediate_completion(&io_obj->queues_[op_type], is_continuation);
        }
    }
    else {
        io_obj->queues_[op_type].op_queue_.push(op);
        scheduler_.work_started();
    }
}

void libaio_service::cancel_ops(per_io_object_data& io_obj) {
    if (!io_obj) {
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    op_queue<operation> ops;
    do_cancel_ops(io_obj, ops);
    io_object_lock.unlock();
    scheduler_.post_deferred_completions(ops);
}

void libaio_service::cancel_op(per_io_object_data& io_obj, int op_type, void* cancel_key) {
    if (!io_obj) {
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    bool first = true;
    op_queue<operation> ops;
    op_queue<libaio_operation> other_ops;
    while (libaio_operation* op = io_obj->queues_[op_type].op_queue_.front()) {
        io_obj->queues_[op_type].op_queue_.pop();
        if (&op->iocb_ == cancel_key) {
            if (first) {
                other_ops.push(op);
                if (!io_obj->queues_[op_type].cancel_requested_) {
                    io_obj->queues_[op_type].cancel_requested_ = true;
                    do_cancel(op);
                }
            }
            else {
                op->ec_ = asio::error::operation_aborted;
                ops.push(op);
            }
        }
        else {
            other_ops.push(op);
        }
        first = false;
    }
    io_obj->queues_[op_type].op_queue_.push(other_ops);
    io_object_lock.unlock();
    scheduler_.post_deferred_completions(ops);
}

void libaio_service::reap_io(op_queue<operation>& ops) {
    timespec timeout;
    timeout.tv_sec = 0;
    timeout.tv_nsec = 0;
    ::io_event evs[8];
    while (true) {
        auto res = ::io_getevents(aio_, 0, 8, evs, &timeout);
        if (res > 0) {
            decrement(outstanding_op_cnt_, res);
            for (int i = 0; i < res; ++i) {
                io_queue* io_q = static_cast<io_queue*>(evs[i].data);
                io_q->set_result(evs[i].res);
                ops.push(io_q);
            }
            continue;
        }
        if (res == -EINTR) {
            continue;
        }
        break;
    }
}

void libaio_service::submit_ops() {
    if (!pending_submit_ops_.empty()) {
        auto res = ::io_submit(aio_, pending_submit_ops_.size(), pending_submit_ops_.data());
        // may not submit all ops
        if (res > 0) {
            pending_submit_ops_.erase(pending_submit_ops_.begin(), pending_submit_ops_.begin() + res);
        }
    }
}

void libaio_service::post_submit_op(mutex::scoped_lock& lock) {
    if (pending_submit_ops_.size() >= aio_batch_submit_size) {
        submit_ops();
    }
    else if (!pending_submit_ops_.empty() && !is_pending_submit_batch_op_) {
        is_pending_submit_batch_op_ = true;
        lock.unlock();
        scheduler_.post_immediate_completion(&submit_batch_op_, false);
    }
}

bool libaio_service::do_cancel_ops(per_io_object_data& io_obj, op_queue<operation>& ops) {
    bool need_cancel = false;
    for (int i = 0; i < max_ops; ++i) {
        if (libaio_operation* first_op = io_obj->queues_[i].op_queue_.front(); first_op) {
            need_cancel = true;
            io_obj->queues_[i].op_queue_.pop();
            while (libaio_operation* op = io_obj->queues_[i].op_queue_.front()) {
                op->ec_ = asio::error::operation_aborted;
                io_obj->queues_[i].op_queue_.pop();
                ops.push(op);
            }
            io_obj->queues_[i].op_queue_.push(first_op);
        }
    }

    if (need_cancel) {
        for (int i = 0; i < max_ops; ++i) {
            if (!io_obj->queues_[i].op_queue_.empty() && !io_obj->queues_[i].cancel_requested_) {
                io_obj->queues_[i].cancel_requested_ = true;
                do_cancel(io_obj->queues_[i].op_queue_.front());
            }
        }
    }
    return need_cancel;
}

void libaio_service::do_cancel(libaio_operation* op) {
    while (true) {
        ::io_event ev;
        auto res = ::io_cancel(aio_, &op->iocb_, &ev);
        if (res == -EINTR) {
            continue;
        }
        break;
    }
}

void libaio_service::init_task() { 
    scheduler_.init_task();
}

void libaio_service::init_libaio() {
    int res = ::io_setup(aio_queue_size, &aio_);
    if (res < 0) {
        asio::error_code ec(-res, asio::error::get_system_category());
        asio::detail::throw_error(ec, "io_setup");
    }
    event_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (event_fd_ < 0) {
        asio::error_code ec(errno, asio::error::get_system_category());
        ::io_destroy(aio_);
        asio::detail::throw_error(ec, "eventfd");
    }
    pending_submit_ops_.reserve(aio_batch_submit_size);
}

void libaio_service::register_with_reactor() {
    reactor_.register_internal_descriptor(reactor::read_op, event_fd_, reactor_data_, new event_fd_read_op(this));
}

libaio_service::io_object* libaio_service::allocate_io_object() {
    mutex::scoped_lock registration_lock(registration_mutex_);
    return registered_io_objects_.alloc(io_locking_, io_locking_spin_count_);
}

void libaio_service::free_io_object(io_object* io_obj) {
    mutex::scoped_lock registration_lock(registration_mutex_);
    registered_io_objects_.free(io_obj);
}

struct libaio_service::perform_io_cleanup_on_block_exit {
    explicit perform_io_cleanup_on_block_exit(libaio_service* s)
        : service_(s), io_object_to_free_(0), first_op_(nullptr) {}

    ~perform_io_cleanup_on_block_exit() {
        if (io_object_to_free_) {
            mutex::scoped_lock lock(service_->mutex_);
            service_->free_io_object(io_object_to_free_);
        }

        if (first_op_) {
            if (!ops_.empty()) {
                service_->scheduler_.post_deferred_completions(ops_);
            }
        }
        else {
            service_->scheduler_.compensating_work_started();
        }
    }

    libaio_service* service_;
    io_object* io_object_to_free_;
    op_queue<operation> ops_;
    operation* first_op_;
};

libaio_service::io_queue::io_queue() 
    : operation(&libaio_service::io_queue::do_complete) {}

operation* libaio_service::io_queue::perform_io(int result) {
    perform_io_cleanup_on_block_exit io_cleanup(io_object_->service_);
    mutex::scoped_lock io_object_lock(io_object_->mutex_);
    if (result != -ECANCELED || cancel_requested_) {
        if (auto op = op_queue_.front(); op) {
            if (result < 0) {
                op->ec_.assign(-result, asio::error::get_system_category());
                op->bytes_transferred_ = 0;
            }
            else {
                op->ec_.assign(0, op->ec_.category());
                op->bytes_transferred_ = static_cast<std::size_t>(result);
            }
            op_queue_.pop();
            io_cleanup.ops_.push(op);
        }
    }

    cancel_requested_ = false;

    // submit next op
    if (!op_queue_.empty()) {
        libaio_service* service = io_object_->service_;
        mutex::scoped_lock lock(service->mutex_);
        auto op = op_queue_.front();
        if (service->outstanding_op_cnt_ < aio_queue_size) {
            op->prepare(&op_queue_);
            ::io_set_eventfd(&op->iocb_, service->event_fd_);
            service->pending_submit_ops_.push_back(&op->iocb_);
            service->post_submit_op(lock);
        }
        else {
            lock.unlock();
            while (auto op = op_queue_.front()) {
                op->ec_ = asio::error::no_buffer_space;
                op_queue_.pop();
                io_cleanup.ops_.push(op);
            }
        }
    }

    // io object has been shutdown and must be freed after the last op is completed
    if (io_object_->shutdown_) {
        io_cleanup.io_object_to_free_ = io_object_;
        for (int i = 0; i < max_ops; ++i) {
            // has pending op, can't be freed
            if (!io_object_->queues_[i].op_queue_.empty()) {
                io_cleanup.io_object_to_free_ = nullptr;
            }
        }
    }

    io_cleanup.first_op_ = io_cleanup.ops_.front();
    io_cleanup.ops_.pop();
    return io_cleanup.first_op_;
}

void libaio_service::io_queue::do_complete(void* owner, operation* base, int, std::size_t bytes_transferred) {
    if (owner) {
        io_queue* io_q = static_cast<io_queue*>(base);
        int result = static_cast<int>(bytes_transferred);
        if (auto op = io_q->perform_io(result); op) {
            op->complete(owner, 0, 0);
        }
    }
}

libaio_service::submit_batch_op::submit_batch_op(libaio_service* s)
  : operation(&libaio_service::submit_batch_op::do_complete),
    service_(s) {}

void libaio_service::submit_batch_op::do_complete(void* owner, operation* base, int, std::size_t) {
    if (owner) {
        submit_batch_op* o = static_cast<submit_batch_op*>(base);
        mutex::scoped_lock lock(o->service_->mutex_);
        o->service_->submit_ops();
        if (!o->service_->pending_submit_ops_.empty()) {
            // continue to submit batch op
            o->service_->scheduler_.post_immediate_completion(o, true);
        }
        else {
            o->service_->is_pending_submit_batch_op_ = false;
        }
    }
}

} // namespace detail
} // namespace asio

#include "asio/detail/pop_options.hpp"

#endif // defined(ASIO_HAS_AIO) && defined(ASIO_HAS_EVENTFD)

#endif // ASIO_DETAIL_LIBAIO_SERVICE_IPP
