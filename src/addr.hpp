#pragma once

#include <string>
#include <cstdint>
#include <string_view>
#include <sys/socket.h>

namespace nplex {

/**
 * Server address (host:port).
 * Supports IPv4, IPv6, and hostnames.
 * Validate the address format.
 * This is an immutable class.
 */
class addr_t
{
  public:

    /**
     * Default constructor.
     * Localhost address with port 0.
     */
    addr_t() : m_str("localhost:0"), m_host_offset(0), m_host_length(9), m_port(0), m_family(AF_UNSPEC) {}

    /**
     * Server address constructor with host:port string.
     * 
     * Format is host:port, where:
     *   - host is an ip4 addres, or ip6 address with brackets, or a hostname.
     *   - port is a number in range [1, 65535].
     * 
     * Examples:
     *   - ip4: 127.0.0.1:1234, 79.153.75.78:25888
     *   - ip6: [2001:db8:85a3:8d3:1319:8a2e:370:7348]:1234, [fe80::1ff:fe23:4567:890a%eth2]:5542, [::1]:25888
     *   - hostname: localhost:1234, leviatan-1:25888, nplex.generacio.com:25888
     * 
     * @param[in] str Server address (host:port).
     * 
     * @exception std::invalid_argument Invalid address.
     */
    addr_t(std::string_view str) { parse_address(str); }
    addr_t(const char *str) : addr_t{} { if (str) parse_address(str); }
    explicit addr_t(std::string &&str) : m_str(std::move(str)) { parse_address(m_str); }

    /**
     * Server address constructor with explicit host and port.
     *
     * @param[in] str Server host (ip4, ip6 without brackets, or hostname).
     * @param[in] port Server port.
     *
     * @exception std::invalid_argument Invalid host or resulting address.
     */
    static addr_t create(std::string_view host, std::uint16_t port);

    // Accessors for address components.
    std::string_view host() const { return std::string_view(m_str).substr(m_host_offset, m_host_length); }
    std::uint16_t port() const { return m_port; }
    std::uint8_t family() const { return m_family; }
    const std::string & str() const { return m_str; }

  private:
    std::string m_str;              // Full address string (host:port).
    std::uint8_t m_host_offset;     // Offset of the host part in m_str.
    std::uint8_t m_host_length;     // Length of the host part in m_str.
    std::uint16_t m_port;           // Port number.
    std::uint8_t m_family;          // AF_INET, AF_INET6, AF_UNSPEC (hostname).

    /**
     * Parse the address string and populate the member variables.
     *
     * @param[in] str Server address (host:port).
     *
     * @exception std::invalid_argument Invalid address.
     */
    void parse_address(std::string_view str);
};

} // namespace nplex
