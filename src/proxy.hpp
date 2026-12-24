#pragma once

#include "addr.hpp"
#include <string_view>
#include <cstddef>
#include <cstdint>

/**
 * @file
 * @brief Proxy protocol utilities for nplex.
 */

namespace nplex {

/**
 * Returns the complete proxy header length, or 0 if incomplete.
 * 
 * @param[in] data Input data containing the proxy header.
 * 
 * @return Negative number if this is not a valid proxy header, 
 *         0 if the header is incomplete (insufficient data), or
 *         positive number indicating the complete header length.
 */
std::ptrdiff_t get_proxy_header_length(std::string_view data) noexcept;

/**
 * Parse the proxy header from the given data.
 * 
 * @param[in] data Input data containing the proxy message.
 * 
 * @return Client address parsed from the proxy message.
 * @exception std::runtime_error If the proxy header is invalid or cannot be parsed.
 */
addr_t parse_proxy_header(std::string_view data);

} // namespace nplex
