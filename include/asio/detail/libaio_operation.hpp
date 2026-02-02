//
// detail/libaio_operation.hpp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Copyright (c) 2026 gycherish (gy_mydream@163.com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef ASIO_DETAIL_LIBAIO_OPERATION_HPP
#define ASIO_DETAIL_LIBAIO_OPERATION_HPP

#if defined(_MSC_VER) && (_MSC_VER >= 1200)
# pragma once
#endif // defined(_MSC_VER) && (_MSC_VER >= 1200)

#include "asio/detail/config.hpp"

#if defined(ASIO_HAS_AIO)

#include <libaio.h>
#include "asio/detail/operation.hpp"

#include "asio/detail/push_options.hpp"

namespace asio {
namespace detail {

class libaio_operation : public operation {
public:
    asio::error_code ec_;
    std::size_t bytes_transferred_{0};
    ::iocb iocb_;

    void prepare(void* data) {
        prepare_func_(this, data);
    }

protected:
    typedef void (*prepare_func_type)(libaio_operation*, void*);

    libaio_operation(const asio::error_code& success_ec,
        prepare_func_type prepare_func,
        func_type complete_func)
        : operation(complete_func),
          ec_(success_ec),
          bytes_transferred_(0),
          prepare_func_(prepare_func)
    {}

private:
    prepare_func_type prepare_func_;
};

} // namespace detail
} // namespace asio

#include "asio/detail/pop_options.hpp"

#endif // defined(ASIO_HAS_AIO)

#endif // ASIO_DETAIL_LIBAIO_OPERATION_HPP
