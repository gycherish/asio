//
// detail/libaio_file_service.hpp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Copyright (c) 2026 gycherish (gy_mydream@163.com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef ASIO_DETAIL_LIBAIO_FILE_SERVICE_HPP
#define ASIO_DETAIL_LIBAIO_FILE_SERVICE_HPP

#if defined(_MSC_VER) && (_MSC_VER >= 1200)
# pragma once
#endif // defined(_MSC_VER) && (_MSC_VER >= 1200)

#include "asio/detail/config.hpp"

#if defined(ASIO_HAS_FILE) && defined(ASIO_HAS_AIO)

#include "asio/associated_cancellation_slot.hpp"
#include "asio/cancellation_type.hpp"
#include "asio/execution_context.hpp"
#include "asio/detail/descriptor_ops.hpp"
#include "asio/detail/buffer_sequence_adapter.hpp"
#include "asio/detail/handler_cont_helpers.hpp"
#include "asio/file_base.hpp"
#include "asio/detail/libaio_service.hpp"
#include "asio/detail/libaio_file_read_at_op.hpp"
#include "asio/detail/libaio_file_write_at_op.hpp"

#include <asio/detail/push_options.hpp>

namespace asio {
namespace detail {

class libaio_file_service : public execution_context_service_base<libaio_file_service> {
public:
    typedef int native_handle_type;
    class implementation_type : private asio::detail::noncopyable {
    private:
        friend class libaio_file_service;
        int descriptor_{-1};
        descriptor_ops::state_type state_{0};
        libaio_service::per_io_object_data io_object_data_{nullptr};
        int align_{-1};
        bool is_stream_{false};
        uint64_t offset_{0};
    };

    ASIO_DECL libaio_file_service(execution_context& context);

    ASIO_DECL void shutdown() {}
    
    ASIO_DECL void construct(implementation_type& impl);
    ASIO_DECL void move_construct(implementation_type& impl, implementation_type& other_impl) noexcept;
    ASIO_DECL void move_assign(implementation_type& impl, libaio_file_service& other_service, implementation_type& other_impl);
    ASIO_DECL void destroy(implementation_type& impl);
    ASIO_DECL asio::error_code assign(implementation_type& impl, const native_handle_type& native_descriptor, asio::error_code& ec);

    ASIO_DECL void set_is_stream(implementation_type& impl, bool is_stream) {
        impl.is_stream_ = is_stream;
    }

    ASIO_DECL asio::error_code open(implementation_type& impl, const char* path, file_base::flags open_flags, asio::error_code& ec);
    ASIO_DECL bool is_open(const implementation_type& impl) const { 
        return impl.descriptor_ != -1; 
    }
    ASIO_DECL asio::error_code close(implementation_type& impl, asio::error_code& ec);

    ASIO_DECL native_handle_type native_handle(const implementation_type& impl) const { 
        return impl.descriptor_; 
    }

    ASIO_DECL native_handle_type release(implementation_type& impl);
    ASIO_DECL native_handle_type release(implementation_type& impl, asio::error_code& ec) {
        ec = success_ec_;
        return release(impl);
    }

    ASIO_DECL asio::error_code cancel(implementation_type& impl, asio::error_code& ec);

    ASIO_DECL uint64_t size(const implementation_type& impl, asio::error_code& ec) const;

    ASIO_DECL asio::error_code resize(implementation_type& impl, uint64_t n, asio::error_code& ec);

    ASIO_DECL int align(implementation_type& impl);

    ASIO_DECL asio::error_code sync_all(implementation_type& impl, asio::error_code& ec);

    ASIO_DECL asio::error_code sync_data(implementation_type& impl, asio::error_code& ec);

    ASIO_DECL uint64_t seek(implementation_type& impl, int64_t offset, file_base::seek_basis whence, asio::error_code& ec);

    template <typename ConstBufferSequence>
    size_t write_some(implementation_type& impl, const ConstBufferSequence& buffers, asio::error_code& ec) {
        uint64_t offset = impl.offset_;
        impl.offset_ += asio::buffer_size(buffers);
        return write_some_at(impl, offset, buffers, ec);
    }

    template <typename ConstBufferSequence, typename Handler, typename IoExecutor>
    void async_write_some(implementation_type& impl, const ConstBufferSequence& buffers, Handler& handler, const IoExecutor& io_ex) {
        uint64_t offset = impl.offset_;
        impl.offset_ += asio::buffer_size(buffers);
        async_write_some_at(impl, offset, buffers, handler, io_ex);
    }

    template <typename ConstBufferSequence>
    size_t write_some_at(implementation_type& impl, uint64_t offset, const ConstBufferSequence& buffers, asio::error_code& ec) {
        typedef buffer_sequence_adapter<asio::const_buffer, ConstBufferSequence> bufs_type;
        if (bufs_type::is_single_buffer) {
            return descriptor_ops::sync_write_at1(impl.descriptor_, impl.state_, offset, 
                    bufs_type::first(buffers).data(), bufs_type::first(buffers).size(), ec);
        }
        else {
            bufs_type bufs(buffers);
            return descriptor_ops::sync_write_at(impl.descriptor_, impl.state_, offset, 
                    bufs.buffers(), bufs.count(), bufs.all_empty(), ec);
        }
    }

    template <typename ConstBufferSequence, typename Handler, typename IoExecutor>
    void async_write_some_at(implementation_type& impl, uint64_t offset, const ConstBufferSequence& buffers, Handler& handler, const IoExecutor& io_ex) {
        bool is_continuation = asio_handler_cont_helpers::is_continuation(handler);
        associated_cancellation_slot_t<Handler> slot = asio::get_associated_cancellation_slot(handler);
        typedef libaio_file_write_at_op<ConstBufferSequence, Handler, IoExecutor> op;
        typename op::ptr p = { asio::detail::addressof(handler), op::ptr::allocate(handler), 0 };
        p.p = new (p.v) op(success_ec_, impl.descriptor_, impl.state_, offset, buffers, handler, io_ex);
        if (slot.is_connected()) {
            slot.template emplace<libaio_op_cancellation>(&libaio_service_, &impl.io_object_data_, libaio_service::write_op, &p.p->iocb_);
        }
        start_op(impl, libaio_service::write_op, p.p, is_continuation,
            buffer_sequence_adapter<asio::const_buffer, ConstBufferSequence>::all_empty(buffers));
        p.v = p.p = 0;
    }

    template <typename MutableBufferSequence>
    size_t read_some(implementation_type& impl, const MutableBufferSequence& buffers, asio::error_code& ec) {
        uint64_t offset = impl.offset_;
        impl.offset_ += asio::buffer_size(buffers);
        return read_some_at(impl, offset, buffers, ec);
    }

    template <typename MutableBufferSequence>
    size_t read_some_at(implementation_type& impl, uint64_t offset, const MutableBufferSequence& buffers, asio::error_code& ec) {
        typedef buffer_sequence_adapter<asio::mutable_buffer, MutableBufferSequence> bufs_type;
        if (bufs_type::is_single_buffer) {
            return descriptor_ops::sync_read_at1(impl.descriptor_, impl.state_, offset,
                    bufs_type::first(buffers).data(), bufs_type::first(buffers).size(), ec);
        }
        else {
            bufs_type bufs(buffers);
            return descriptor_ops::sync_read_at(impl.descriptor_, impl.state_, offset,
                    bufs.buffers(), bufs.count(), bufs.all_empty(), ec);
        }
    }

    template <typename MutableBufferSequence, typename Handler, typename IoExecutor>
    void async_read_some(implementation_type& impl, const MutableBufferSequence& buffers, Handler& handler, const IoExecutor& io_ex) {
        uint64_t offset = impl.offset_;
        impl.offset_ += asio::buffer_size(buffers);
        async_read_some_at(impl, offset, buffers, handler, io_ex);
    }

    template <typename MutableBufferSequence, typename Handler, typename IoExecutor>
    void async_read_some_at(implementation_type& impl, uint64_t offset, const MutableBufferSequence& buffers, Handler& handler, const IoExecutor& io_ex) {
        bool is_continuation = asio_handler_cont_helpers::is_continuation(handler);
        associated_cancellation_slot_t<Handler> slot = asio::get_associated_cancellation_slot(handler);
        typedef libaio_file_read_at_op<MutableBufferSequence, Handler, IoExecutor> op;
        typename op::ptr p = { asio::detail::addressof(handler), op::ptr::allocate(handler), 0 };
        p.p = new (p.v) op(success_ec_, impl.descriptor_, impl.state_, offset, buffers, handler, io_ex);
        if (slot.is_connected()) {
            slot.template emplace<libaio_op_cancellation>(&libaio_service_, &impl.io_object_data_, libaio_service::read_op, &p.p->iocb_);
        }
        start_op(impl, libaio_service::read_op, p.p, is_continuation,
            buffer_sequence_adapter<asio::mutable_buffer, MutableBufferSequence>::all_empty(buffers));
        p.v = p.p = 0;
    }

private:
    ASIO_DECL void start_op(implementation_type& impl, int op_type, libaio_operation* op, bool is_continuation, bool noop);

    class libaio_op_cancellation {
    public:
        libaio_op_cancellation(libaio_service* s, libaio_service::per_io_object_data* io_object_data, int op_type, void* key)
            : libaio_service_(s), io_object_data_(io_object_data), op_type_(op_type), key_(key)
        {
        }

        void operator()(cancellation_type_t type) {
            if (!!(type &
                    (cancellation_type::terminal
                    | cancellation_type::partial
                    | cancellation_type::total))) {
                libaio_service_->cancel_op(*io_object_data_, op_type_, key_);
            }
        }

    private:
        libaio_service* libaio_service_;
        libaio_service::per_io_object_data* io_object_data_;
        int op_type_;
        void* key_;
    };

private:
    libaio_service& libaio_service_;
    const asio::error_code success_ec_{};
};

} // namespace detail
} // namespace asio

#include "asio/detail/pop_options.hpp"

#if defined(ASIO_HEADER_ONLY)
# include "asio/detail/impl/libaio_file_service.ipp"
#endif // defined(ASIO_HEADER_ONLY)

#endif //defined(ASIO_HAS_FILE) && defined(ASIO_HAS_AIO)

#endif // ASIO_DETAIL_LIBAIO_FILE_SERVICE_HPP
