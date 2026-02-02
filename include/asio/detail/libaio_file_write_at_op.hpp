//
// detail/libaio_file_write_at_op.hpp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Copyright (c) 2026 gycherish (gy_mydream@163.com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef ASIO_DETAIL_LIBAIO_FILE_WRITE_AT_OP_HPP
#define ASIO_DETAIL_LIBAIO_FILE_WRITE_AT_OP_HPP

#if defined(_MSC_VER) && (_MSC_VER >= 1200)
# pragma once
#endif // defined(_MSC_VER) && (_MSC_VER >= 1200)

#include "asio/detail/config.hpp"

#if defined(ASIO_HAS_FILE) && defined(ASIO_HAS_AIO)

#include "asio/detail/descriptor_ops.hpp"
#include "asio/detail/buffer_sequence_adapter.hpp"
#include "asio/detail/handler_alloc_helpers.hpp"
#include "asio/detail/handler_work.hpp"
#include "asio/detail/libaio_operation.hpp"

#include "asio/detail/push_options.hpp"

namespace asio {
namespace detail {

template <typename ConstBufferSequence>
class libaio_file_write_at_op_base : public libaio_operation {
public:
    libaio_file_write_at_op_base(const asio::error_code& success_ec,
        int descriptor, descriptor_ops::state_type state,
        long long offset, const ConstBufferSequence& buffers,
        func_type complete_func)
        : libaio_operation(success_ec, &libaio_file_write_at_op_base::do_prepare, complete_func),
          descriptor_(descriptor),
          state_(state),
          offset_(offset),
          buffers_(buffers),
          bufs_(buffers)
    {}

    static void do_prepare(libaio_operation* base, void* data) {
        ASIO_ASSUME(base != 0);
        libaio_file_write_at_op_base* o(static_cast<libaio_file_write_at_op_base*>(base));
        if (o->bufs_.is_single_buffer) {
            ::io_prep_pwrite(&o->iocb_, o->descriptor_, o->bufs_.buffers()->iov_base, o->bufs_.buffers()->iov_len, o->offset_);
        }
        else {
            ::io_prep_pwritev(&o->iocb_, o->descriptor_, o->bufs_.buffers(), o->bufs_.count(), o->offset_);
        }
        o->iocb_.data = data;
    }

private:
    int descriptor_{-1};
    descriptor_ops::state_type state_;
    long long offset_{0};
    ConstBufferSequence buffers_;
    buffer_sequence_adapter<asio::const_buffer, ConstBufferSequence> bufs_;
};

template <typename ConstBufferSequence, typename Handler, typename IoExecutor>
class libaio_file_write_at_op : public libaio_file_write_at_op_base<ConstBufferSequence> {
public:
    ASIO_DEFINE_HANDLER_PTR(libaio_file_write_at_op);
    libaio_file_write_at_op(const asio::error_code& success_ec,
        int descriptor, descriptor_ops::state_type state,
        long long offset, const ConstBufferSequence& buffers,
        Handler& handler, const IoExecutor& io_ex)
        : libaio_file_write_at_op_base<ConstBufferSequence>(success_ec,
            descriptor, state, offset, buffers, &libaio_file_write_at_op::do_complete),
          handler_(static_cast<Handler&&>(handler)),
          work_(handler_, io_ex)
    {}

    static void do_complete(void* owner, operation* base, int, std::size_t) {
        ASIO_ASSUME(base != 0);
        libaio_file_write_at_op* o(static_cast<libaio_file_write_at_op*>(base));
        ptr p = { asio::detail::addressof(o->handler_), o, o };
        handler_work<Handler, IoExecutor> w(static_cast<handler_work<Handler, IoExecutor>&&>(o->work_));
        detail::binder2<Handler, asio::error_code, std::size_t> handler(o->handler_, o->ec_, o->bytes_transferred_);
        p.h = asio::detail::addressof(handler.handler_);
        p.reset();
        if (owner) {
            fenced_block b(fenced_block::half);
            ASIO_HANDLER_INVOCATION_BEGIN((handler.arg1_, handler.arg2_));
            w.complete(handler, handler.handler_);
            ASIO_HANDLER_INVOCATION_END;
        }
    }

private:
    Handler handler_;
    handler_work<Handler, IoExecutor> work_;
};

} // namespace detail
} // namespace asio

#include "asio/detail/pop_options.hpp"

#endif // defined(ASIO_HAS_FILE) && defined(ASIO_HAS_AIO)

#endif // ASIO_DETAIL_LIBAIO_FILE_WRITE_AT_OP_HPP
