#include "addr.hpp"
#include <fmt/core.h>
#include <algorithm>
#include <exception>
#include <charconv>
#include <regex>

// IPv4 address (see https://digitalfortress.tech/tricks/top-15-commonly-used-regex/)
#define IPV4_PATTERN "^(([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\\.){3}([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])$"
// IPv6 address (see https://ihateregex.io/expr/ipv6/)
#define IPV6_PATTERN "^(([0-9a-fA-F]{1,4}:){7,7}[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,7}:|([0-9a-fA-F]{1,4}:){1,6}:[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,5}(:[0-9a-fA-F]{1,4}){1,2}|([0-9a-fA-F]{1,4}:){1,4}(:[0-9a-fA-F]{1,4}){1,3}|([0-9a-fA-F]{1,4}:){1,3}(:[0-9a-fA-F]{1,4}){1,4}|([0-9a-fA-F]{1,4}:){1,2}(:[0-9a-fA-F]{1,4}){1,5}|[0-9a-fA-F]{1,4}:((:[0-9a-fA-F]{1,4}){1,6})|:((:[0-9a-fA-F]{1,4}){1,7}|:)|fe80:(:[0-9a-fA-F]{0,4}){0,4}%[0-9a-zA-Z]{1,}|::(ffff(:0{1,4}){0,1}:){0,1}((25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])\\.){3,3}(25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])|([0-9a-fA-F]{1,4}:){1,4}:((25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])\\.){3,3}(25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9]))$"
// Hostname pattern (according to rfc-1123).
#define HOSTNAME_PATTERN "^(([a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9\\-]{0,61}[a-zA-Z0-9])\\.)*([A-Za-z0-9]|[A-Za-z0-9][A-Za-z0-9\\-]{0,61}[A-Za-z0-9])$"

namespace {
    const std::regex &ipv4_regex()
    {
        static const std::regex regex{IPV4_PATTERN, std::regex::extended | std::regex::nosubs};
        return regex;
    }

    const std::regex &ipv6_regex()
    {
        static const std::regex regex{IPV6_PATTERN, std::regex::extended | std::regex::nosubs};
        return regex;
    }

    const std::regex &hostname_regex()
    {
        static const std::regex regex{HOSTNAME_PATTERN, std::regex::extended | std::regex::nosubs};
        return regex;
    }
}

void nplex::addr_t::parse_address(std::string_view str)
{
    auto pos = str.find_last_of(':');

    if (pos == std::string::npos)
        throw std::invalid_argument(fmt::format("'{}' is an invalid address (port not found)", str));

    const auto port_len = str.size() - pos - 1;

    if (port_len > 5)
        throw std::invalid_argument(fmt::format("'{}' is an invalid address (port too long)", str));

    if (!std::all_of(str.begin() + pos + 1, str.end(), [](unsigned char c) { return std::isdigit(c); }))
        throw std::invalid_argument(fmt::format("'{}' is an invalid address (invalid port)", str));

    int num = 0;
    auto [ptr, ec] = std::from_chars(str.begin() + pos + 1, str.end(), num);

    if (ec != std::errc() || ptr != str.end() || num <= 0 || num > 65535)
        throw std::invalid_argument(fmt::format("'{}' is an invalid address (invalid port)", str));

    m_port = static_cast<std::uint16_t>(num);

    auto host = std::string_view(str).substr(0, pos);

    if (host.starts_with('[') && host.ends_with(']'))
    {
        host = host.substr(1, host.size() - 2);

        if (!std::regex_match(host.begin(), host.end(), ipv6_regex()))
            throw std::invalid_argument(fmt::format("'{}' is an invalid IP6 address", str));

        m_family = AF_INET6;
    }
    else if (std::regex_match(host.begin(), host.end(), ipv4_regex()))
    {
        m_family = AF_INET;
    }
    else if (std::regex_match(host.begin(), host.end(), hostname_regex()))
    {
        m_family = AF_UNSPEC;
    }
    else
    {
        throw std::invalid_argument(fmt::format("'{}' is an invalid address (invalid host)", str));
    }

    if (host.size() > UINT8_MAX)
        throw std::invalid_argument(fmt::format("'{}' is an invalid address (host too long)", str));

    m_str = str;
    m_host_offset = static_cast<std::uint8_t>(host.data() - str.data());
    m_host_length = static_cast<std::uint8_t>(host.size());
}

nplex::addr_t nplex::addr_t::create(std::string_view host, std::uint16_t port)
{
    std::string str;

    if (host.starts_with('[') && host.ends_with(']'))
        throw std::invalid_argument(fmt::format("unexpected brackets in host"));

    if (host.find_first_of(':') != std::string_view::npos)
        str = fmt::format("[{}]:{}", host, port);
    else
        str = fmt::format("{}:{}", host, port);

    return addr_t(std::move(str));
}
