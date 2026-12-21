#include "proxy.hpp"
#include "logger.hpp"
#include "exception.hpp"
#include "proxy_protocol.h"
#include <algorithm>
#include <cstring>
#include <cassert>

std::ptrdiff_t nplex::get_proxy_header_length(std::string_view data) noexcept
{
    constexpr std::string_view v1 = "PROXY ";
    constexpr std::string_view v2("\r\n\r\n\0\r\nQUIT\n", 12);

    const auto matches_prefix = [&](std::string_view sig) {
        const auto n = std::min(data.size(), sig.size());
        return data.substr(0, n) == sig.substr(0, n);
    };

    if (matches_prefix(v1))
    {
        LOG_TRACE("Detected PROXY protocol v1 header");

        if (data.size() < v1.size())
            return 0;

        const auto end = data.find("\r\n");

        if (end != std::string_view::npos)
            return end + 2 <= 107
                ? static_cast<std::ptrdiff_t>(end + 2)
                : -1;

        return data.size() >= 107 ? -1 : 0;
    }

    if (matches_prefix(v2))
    {
        LOG_TRACE("Detected PROXY protocol v2 header");

        if (data.size() < 16)
            return 0;

        const auto length =
            (static_cast<std::uint8_t>(data[14]) << 8) |
             static_cast<std::uint8_t>(data[15]);

        const std::ptrdiff_t total = static_cast<std::ptrdiff_t>(16 + length);

        return (data.size() >= static_cast<std::size_t>(total) ? total : 0);
    }

    return -1;
}

nplex::addr_t nplex::parse_proxy_header(std::string_view str)
{
    pp_info_t pp_info_out;
    int32_t rc = 0;
    
    rc = ::pp_parse_hdr(reinterpret_cast<const std::uint8_t *>(str.data()), str.size(), &pp_info_out);

    if (!rc) {
        ::pp_info_clear(&pp_info_out);
        throw nplex_exception("not a PROXY protocol header");
    }

    if (rc < 0) {
        ::pp_info_clear(&pp_info_out);
        throw nplex_exception("error parsing PROXY protocol header:{}", pp_strerror(rc));
    }

    LOG_TRACE("PROXY protocol header: src={}:{}, dst={}:{}", 
        pp_info_out.src_addr, pp_info_out.src_port, pp_info_out.dst_addr, pp_info_out.dst_port);

    assert(static_cast<std::size_t>(rc) == str.length());

    char buf[128] = {0};

    if (std::strchr(pp_info_out.src_addr, ':') != nullptr)
        snprintf(buf, sizeof(buf), "[%s]:%hu", pp_info_out.src_addr, pp_info_out.src_port);
    else
        snprintf(buf, sizeof(buf), "%s:%hu", pp_info_out.src_addr, pp_info_out.src_port);

    ::pp_info_clear(&pp_info_out);

    return nplex::addr_t{buf};
}
