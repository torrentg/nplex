#pragma once

#include <fmt/format.h>
#include <stdexcept>

namespace nplex {

/**
 * @brief Exception thrown by nplex routines.
 * @details Inherits std::exception (use e.what() to retrieve message).
 * @details Supports placeholders '{}' in messages (fmt library).
 */
class nplex_exception : public std::runtime_error
{
  public:

    using std::runtime_error::runtime_error;

    template <typename... Args>
    nplex_exception(fmt::format_string<Args...> fmt_string, Args&&... args) :
        runtime_error(fmt::format(fmt_string, std::forward<Args>(args)...)) {}

    virtual ~nplex_exception() noexcept = default;
};

} // namespace nplex
