//
// detail/libaio_file_service.ipp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Copyright (c) 2026 gycherish (gy_mydream@163.com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef ASIO_DETAIL_LIBAIO_FILE_SERVICE_IPP
#define ASIO_DETAIL_LIBAIO_FILE_SERVICE_IPP

#if defined(_MSC_VER) && (_MSC_VER >= 1200)
# pragma once
#endif // defined(_MSC_VER) && (_MSC_VER >= 1200)

#include "asio/detail/config.hpp"

#if defined(ASIO_HAS_FILE) && defined(ASIO_HAS_AIO)

#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <stdio.h>
#include <utility>
#include "asio/detail/libaio_file_service.hpp"

#include "asio/detail/push_options.hpp"

namespace asio {
namespace detail {

libaio_file_service::libaio_file_service(execution_context& context)
    : execution_context_service_base<libaio_file_service>(context),
    libaio_service_(use_service<libaio_service>(context)) {
}

void libaio_file_service::construct(implementation_type& impl) {
    impl.descriptor_ = -1;
    impl.state_ = 0;
    impl.io_object_data_ = 0;
    impl.align_ = -1;
    impl.is_stream_ = false;
    impl.offset_ = 0;
}

void libaio_file_service::move_construct(implementation_type& impl, implementation_type& other_impl) noexcept {
    impl.descriptor_ = std::exchange(other_impl.descriptor_, -1);
    impl.state_ = std::exchange(other_impl.state_, 0);
    impl.io_object_data_ = std::exchange(other_impl.io_object_data_, nullptr);
    impl.align_ = std::exchange(other_impl.align_, -1);
    impl.is_stream_ = std::exchange(other_impl.is_stream_, false);
    impl.offset_ = std::exchange(other_impl.offset_, 0);
}

void libaio_file_service::move_assign(implementation_type& impl, libaio_file_service& other_service, implementation_type& other_impl) {
    destroy(impl);
    impl.descriptor_ = std::exchange(other_impl.descriptor_, -1);
    impl.state_ = std::exchange(other_impl.state_, 0);
    impl.io_object_data_ = std::exchange(other_impl.io_object_data_, nullptr);
    impl.align_ = std::exchange(other_impl.align_, -1);
    impl.is_stream_ = std::exchange(other_impl.is_stream_, false);
    impl.offset_ = std::exchange(other_impl.offset_, 0);
}

void libaio_file_service::destroy(implementation_type& impl) {
    if (is_open(impl)) {
        ASIO_HANDLER_OPERATION((libaio_service_.context(), "libaio_file", &impl, impl.descriptor_, "close"));
        libaio_service_.deregister_io_object(impl.io_object_data_);
        asio::error_code ignored_ec;
        descriptor_ops::close(impl.descriptor_, impl.state_, ignored_ec);
        libaio_service_.cleanup_io_object(impl.io_object_data_);
    }
}

asio::error_code libaio_file_service::assign(implementation_type& impl, const native_handle_type& native_descriptor, asio::error_code& ec) {
    if (is_open(impl)) {
        return asio::error::already_open;
    }

    libaio_service_.register_io_object(impl.io_object_data_);
    impl.descriptor_ = native_descriptor;
    impl.state_ = descriptor_ops::possible_dup;
    ec = success_ec_;
    return ec;
}

asio::error_code libaio_file_service::open(implementation_type& impl, const char* path, file_base::flags open_flags, asio::error_code& ec) {
    if (is_open(impl)) {
        ec = asio::error::already_open;
        return ec;
    }

    // must use direct io for libaio
    open_flags |= file_base::direct;
    descriptor_ops::state_type state = 0;
    int fd = descriptor_ops::open(path, static_cast<int>(open_flags), 0777, ec);
    if (fd < 0) {
        return ec;
    }

    if (assign(impl, fd, ec)) {
        asio::error_code ignored_ec;
        descriptor_ops::close(fd, state, ignored_ec);
    }

    ::posix_fadvise(native_handle(impl), 0, 0, impl.is_stream_ ? POSIX_FADV_SEQUENTIAL : POSIX_FADV_RANDOM);
    return ec;
}

asio::error_code libaio_file_service::close(implementation_type& impl, asio::error_code& ec) {
    if (is_open(impl)) {
        libaio_service_.deregister_io_object(impl.io_object_data_);
        descriptor_ops::close(impl.descriptor_, impl.state_, ec);
        libaio_service_.cleanup_io_object(impl.io_object_data_);
    }
    else {
        ec = success_ec_;
    }
    construct(impl);
    return ec;
}

libaio_file_service::native_handle_type libaio_file_service::release(implementation_type& impl) {
    native_handle_type descriptor = impl.descriptor_;
    if (is_open(impl)) {
        libaio_service_.deregister_io_object(impl.io_object_data_);
        libaio_service_.cleanup_io_object(impl.io_object_data_);
        construct(impl);
    }
    return descriptor;
}

asio::error_code libaio_file_service::cancel(implementation_type& impl, asio::error_code& ec) {
    if (!is_open(impl)) {
        return asio::error::bad_descriptor;
    }
    libaio_service_.cancel_ops(impl.io_object_data_);
    ec = success_ec_;
    return ec;
}

uint64_t libaio_file_service::size(const implementation_type& impl, asio::error_code& ec) const {
    struct stat s;
    int result = ::fstat(native_handle(impl), &s);
    descriptor_ops::get_last_error(ec, result != 0);
    return !ec ? s.st_size : 0;
}

asio::error_code libaio_file_service::resize(implementation_type& impl, uint64_t n, asio::error_code& ec) {
    int result = ::ftruncate(native_handle(impl), n);
    descriptor_ops::get_last_error(ec, result != 0);
    return ec;
}

int libaio_file_service::align(implementation_type& impl) {
    // return cached align
    if (impl.align_ > -1) {
        return impl.align_;
    }

    impl.align_ = 512;
    struct stat st;
    int result = ::fstat(native_handle(impl), &st);
    if (result == 0) {
        char path[128];
        snprintf(path, sizeof(path), "/sys/dev/block/%d:%d/queue/logical_block_size", major(st.st_dev), minor(st.st_dev));
        FILE* f = ::fopen(path, "r");
        if (f) {
            int align = 0;
            if (::fscanf(f, "%d", &align) == 1) {
                impl.align_ = align;
            }
            ::fclose(f);
        }
    }
    return impl.align_;
}

asio::error_code libaio_file_service::sync_all(implementation_type& impl, asio::error_code& ec) {
    int result = ::fsync(native_handle(impl));
    descriptor_ops::get_last_error(ec, result != 0);
    return ec;
}

asio::error_code libaio_file_service::sync_data(implementation_type& impl, asio::error_code& ec) {
#if defined(_POSIX_SYNCHRONIZED_IO)
    int result = ::fdatasync(native_handle(impl));
#else // defined(_POSIX_SYNCHRONIZED_IO)
    int result = ::fsync(native_handle(impl));
#endif // defined(_POSIX_SYNCHRONIZED_IO)
    descriptor_ops::get_last_error(ec, result != 0);
    return ec;
}

uint64_t libaio_file_service::seek(implementation_type& impl, int64_t offset, file_base::seek_basis whence, asio::error_code& ec) {
    int64_t result = ::lseek(native_handle(impl), offset, whence);
    descriptor_ops::get_last_error(ec, result < 0);
    if (!ec) {
        impl.offset_ = static_cast<uint64_t>(result);
        return impl.offset_;
    }
    return 0;
}

void libaio_file_service::start_op(implementation_type& impl, int op_type, libaio_operation* op, bool is_continuation, bool noop) {
    if (!noop) {
        libaio_service_.start_op(op_type, impl.io_object_data_, op, is_continuation);
    }
    else {
        libaio_service_.post_immediate_completion(op, is_continuation);
    }
}

} // namespace detail
} // namespace asio

#include <asio/detail/pop_options.hpp>

#endif //defined(ASIO_HAS_FILE) && defined(ASIO_HAS_AIO)

#endif // ASIO_DETAIL_LIBAIO_FILE_SERVICE_IPP
