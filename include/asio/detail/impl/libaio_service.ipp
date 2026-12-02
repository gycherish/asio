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

#include <algorithm>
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
            execution_context::allocator<void>(ctx), io_locking_, io_locking_spin_count_),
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
    // operations not yet submitted are abandoned with the others below
    pending_submit_ops_.clear();
    lock.unlock();

    op_queue<operation> ops;
    while (io_object *io_obj = registered_io_objects_.first()) {
        while (io_slot* slot = io_obj->slots_.first()) {
            do_cancel(slot->op_);
            ops.push(slot->op_);
            io_obj->slots_.free(slot);
        }
        io_obj->shutdown_ = true;
        registered_io_objects_.free(io_obj);
    }

    // the kernel may still be writing to the buffers of submitted operations
    while (outstanding_op_cnt_ > 0) {
        ::io_event evs[8];
        auto res = ::io_getevents(aio_, 1, 8, evs, nullptr);
        if (res > 0) {
            decrement(outstanding_op_cnt_, res);
        }
        else if (res != -EINTR) {
            break;
        }
    }

    // discard all operations
    scheduler_.abandon_operations(ops);
}

void libaio_service::notify_fork(execution_context::fork_event event) {
    switch (event) {
    case execution_context::fork_prepare: {
        mutex::scoped_lock registration_lock(registration_mutex_);
        for (io_object* io_obj = registered_io_objects_.first(); io_obj; io_obj = io_obj->next_) {
            mutex::scoped_lock io_object_lock(io_obj->mutex_);
            for (io_slot* slot = io_obj->slots_.first(); slot; slot = slot->next_) {
                if (!slot->cancel_requested_) {
                    do_cancel(slot->op_);
                }
            }
        }
        registration_lock.unlock();
        op_queue<operation> ops;
        // wait for every submitted operation, those not yet submitted are
        // submitted after the fork
        while (outstanding_op_cnt_ > 0) {
            ::io_event evs[8];
            auto res = ::io_getevents(aio_, 1, 8, evs, nullptr);
            if (res > 0) {
                decrement(outstanding_op_cnt_, res);
                for (int i = 0; i < res; ++i) {
                    io_slot* slot = static_cast<io_slot*>(evs[i].data);
                    slot->set_result(evs[i].res);
                    ops.push(slot);
                }
            }
            else if (res != -EINTR) {
                break;
            }
        }
        scheduler_.post_deferred_completions(ops);
        register_with_reactor();
        break;
    }
    case execution_context::fork_child: {
        // the child does not inherit the aio context, and io_setup needs a
        // null handle
        aio_ = nullptr;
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
}

void libaio_service::deregister_io_object(per_io_object_data& io_obj) {
    if (!io_obj) {
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    if (!io_obj->shutdown_) {
        bool need_cancel = do_cancel_ops(io_obj);
        io_obj->shutdown_ = true;
        io_object_lock.unlock();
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

void libaio_service::start_op(per_io_object_data& io_obj, libaio_operation* op, bool is_continuation) {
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

    io_slot* slot = io_obj->slots_.alloc();
    slot->io_object_ = io_obj;
    slot->op_ = op;
    slot->cancel_requested_ = false;
    io_object_lock.unlock();

    mutex::scoped_lock lock(mutex_);
    op->prepare(slot);
    ::io_set_eventfd(&op->iocb_, event_fd_);
    scheduler_.work_started();
    pending_submit_ops_.push_back(&op->iocb_);
    post_submit_op(lock);
}

void libaio_service::cancel_ops(per_io_object_data& io_obj) {
    if (!io_obj) {
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    do_cancel_ops(io_obj);
}

void libaio_service::cancel_op(per_io_object_data& io_obj, void* cancel_key) {
    if (!io_obj) {
        return;
    }

    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    for (io_slot* slot = io_obj->slots_.first(); slot; slot = slot->next_) {
        if (&slot->op_->iocb_ == cancel_key && !slot->cancel_requested_) {
            cancel_slot(slot);
        }
    }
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
                io_slot* slot = static_cast<io_slot*>(evs[i].data);
                slot->set_result(evs[i].res);
                ops.push(slot);
            }
            continue;
        }
        if (res == -EINTR) {
            continue;
        }
        break;
    }

    // the completions make room for operations waiting to be submitted
    mutex::scoped_lock lock(mutex_);
    submit_ops();
}

void libaio_service::submit_ops() {
    while (!pending_submit_ops_.empty()) {
        long room = aio_queue_size - outstanding_op_cnt_;
        if (room <= 0) {
            // submitted by reap_io once operations complete
            break;
        }
        long n = static_cast<long>(pending_submit_ops_.size());
        if (n > room) {
            n = room;
        }
        auto res = ::io_submit(aio_, n, pending_submit_ops_.data());
        if (res > 0) {
            increment(outstanding_op_cnt_, res);
            pending_submit_ops_.erase(pending_submit_ops_.begin(), pending_submit_ops_.begin() + res);
        }
        else if (res == 0 || res == -EAGAIN) {
            break;
        }
        else {
            // the first operation was rejected
            io_slot* slot = static_cast<io_slot*>(pending_submit_ops_.front()->data);
            pending_submit_ops_.erase(pending_submit_ops_.begin());
            slot->set_result(res);
            scheduler_.post_deferred_completion(slot);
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

bool libaio_service::do_cancel_ops(per_io_object_data& io_obj) {
    bool need_cancel = false;
    for (io_slot* slot = io_obj->slots_.first(); slot; slot = slot->next_) {
        need_cancel = true;
        if (!slot->cancel_requested_) {
            cancel_slot(slot);
        }
    }
    return need_cancel;
}

void libaio_service::cancel_slot(io_slot* slot) {
    slot->cancel_requested_ = true;
    mutex::scoped_lock lock(mutex_);
    auto it = std::find(pending_submit_ops_.begin(), pending_submit_ops_.end(), &slot->op_->iocb_);
    if (it != pending_submit_ops_.end()) {
        // not submitted yet, so it is aborted here
        pending_submit_ops_.erase(it);
        slot->set_result(-ECANCELED);
        scheduler_.post_deferred_completion(slot);
        return;
    }
    lock.unlock();
    do_cancel(slot->op_);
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
    return registered_io_objects_.alloc(execution_context::allocator<void>(context()), io_locking_, io_locking_spin_count_);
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

libaio_service::io_slot::io_slot()
    : operation(&libaio_service::io_slot::do_complete) {}

operation* libaio_service::io_slot::perform_io(int result) {
    io_object* io_obj = io_object_;
    perform_io_cleanup_on_block_exit io_cleanup(io_obj->service_);
    mutex::scoped_lock io_object_lock(io_obj->mutex_);
    if (result != -ECANCELED || cancel_requested_) {
        if (result < 0) {
            op_->ec_.assign(-result, asio::error::get_system_category());
            op_->bytes_transferred_ = 0;
        }
        else {
            op_->ec_.assign(0, op_->ec_.category());
            op_->bytes_transferred_ = static_cast<std::size_t>(result);
        }
        io_cleanup.ops_.push(op_);
        io_obj->slots_.free(this);
    }
    else {
        // cancelled by notify_fork, so submit it again
        libaio_service* service = io_obj->service_;
        mutex::scoped_lock lock(service->mutex_);
        op_->prepare(this);
        ::io_set_eventfd(&op_->iocb_, service->event_fd_);
        service->pending_submit_ops_.push_back(&op_->iocb_);
        service->post_submit_op(lock);
    }

    // io object has been shutdown and must be freed after the last op is completed
    if (io_obj->shutdown_ && !io_obj->slots_.first()) {
        io_cleanup.io_object_to_free_ = io_obj;
    }

    io_cleanup.first_op_ = io_cleanup.ops_.front();
    io_cleanup.ops_.pop();
    return io_cleanup.first_op_;
}

void libaio_service::io_slot::do_complete(void* owner, operation* base, int, std::size_t bytes_transferred) {
    if (owner) {
        io_slot* slot = static_cast<io_slot*>(base);
        int result = static_cast<int>(bytes_transferred);
        if (auto op = slot->perform_io(result); op) {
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
        // with no room left, reap_io submits the rest
        if (!o->service_->pending_submit_ops_.empty() && o->service_->outstanding_op_cnt_ < aio_queue_size) {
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
