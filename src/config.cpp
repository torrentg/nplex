#include "config.hpp"
#include "exception.hpp"
#include "params.hpp"
#include "utils.hpp"
#include "user.hpp"
#include "ini.h"
#include "croncpp.h"
#include <fmt/core.h>
#include <arpa/inet.h>
#include <algorithm>
#include <charconv>
#include <fstream>
#include <limits>

using namespace std::literals;

// INI keys
static constexpr const char *SECTION_USER_DEFAULTS                      = "user-defaults";
static constexpr const char *LOG_LEVEL                                  = "log-level";
static constexpr const char *FSYNC                                      = "fsync";
static constexpr const char *NETWORK_ADDR                               = "addr";
static constexpr const char *MAX_SESSIONS                               = "max-sessions";
static constexpr const char *MSG_MAX_BYTES                              = "msg-max-bytes";
static constexpr const char *WRITE_QUEUE_MAX_ENTRIES                    = "write-queue-max-entries";
static constexpr const char *WRITE_QUEUE_MAX_BYTES                      = "write-queue-max-bytes";
static constexpr const char *WRITE_FLUSH_MAX_ENTRIES                    = "write-flush-max-entries";
static constexpr const char *WRITE_FLUSH_MAX_BYTES                      = "write-flush-max-bytes";
static constexpr const char *TOMBSTONE_MAX_ENTRIES                      = "tombstone-max-entries";
static constexpr const char *TOMBSTONE_MAX_AGE                          = "tombstone-max-age";
static constexpr const char *TOMBSTONE_MIN_AGE                          = "tombstone-min-age";
static constexpr const char *CACHE_MAX_ENTRIES                          = "cache-max-entries";
static constexpr const char *CACHE_MAX_BYTES                            = "cache-max-bytes";
static constexpr const char *JOURNAL_MAX_ENTRIES                        = "journal-max-entries";
static constexpr const char *JOURNAL_MAX_BYTES                          = "journal-max-bytes";
static constexpr const char *JOURNAL_CRON                               = "journal-cron";
static constexpr const char *JOURNAL_PATTERN                            = "journal-pattern";
static constexpr const char *SNAPSHOT_MAX_ENTRIES                       = "snapshot-max-entries";
static constexpr const char *SNAPSHOT_MAX_BYTES                         = "snapshot-max-bytes";
static constexpr const char *SNAPSHOT_CRON                              = "snapshot-cron";
static constexpr const char *SNAPSHOT_PATTERN                           = "snapshot-pattern";
static constexpr const char *PROXY_PROTOCOL                             = "proxy_protocol";
static constexpr const char *PROXY_TRUSTED_HOSTS                        = "proxy_trusted_hosts";
static constexpr const char *USER_PASSWORD                              = "password";
static constexpr const char *USER_ACTIVE                                = "active";
static constexpr const char *USER_CAN_FORCE                             = "can-force";
static constexpr const char *USER_CAN_MONITOR                           = "can-monitor";
static constexpr const char *USER_MAX_CONNECTIONS                       = "max-connections";
static constexpr const char *USER_KEEPALIVE_MILLIS                      = "keepalive-millis";
static constexpr const char *USER_OUTPUT_QUEUE_MAX_BYTES                = "output-queue-max-bytes";
static constexpr const char *USER_INPUT_QUEUE_MAX_BYTES                 = "input-queue-max-bytes";
static constexpr const char *USER_MAX_LAG_MILLIS                        = "max-lag-millis";
static constexpr const char *USER_LAG_POLICY                            = "lag-policy";
static constexpr const char *USER_ACL                                   = "acl";

// Defaults
static constexpr nplex::log_level_e DEFAULT_LOG_LEVEL                   = nplex::log_level_e::INFO;
static constexpr bool        DEFAULT_FSYNC                              = false;
static constexpr const char *DEFAULT_NETWORK_ADDR                       = "localhost:14022";
static constexpr std::size_t DEFAULT_MAX_SESSIONS                       = 64;
static constexpr std::size_t DEFAULT_MSG_MAX_BYTES                      = 2 * 1024 * 1024;
static constexpr std::size_t DEFAULT_WRITE_QUEUE_MAX_ENTRIES            = 1000;
static constexpr std::size_t DEFAULT_WRITE_QUEUE_MAX_BYTES              = 350 * 1024 * 1024;
static constexpr std::size_t DEFAULT_WRITE_FLUSH_MAX_ENTRIES            = 50;
static constexpr std::size_t DEFAULT_WRITE_FLUSH_MAX_BYTES              = 25 * 1024 * 1024;
static constexpr std::size_t DEFAULT_TOMBSTONE_MAX_ENTRIES              = 1500;
static constexpr std::size_t DEFAULT_TOMBSTONE_MAX_AGE                  = 20000;
static constexpr std::size_t DEFAULT_TOMBSTONE_MIN_AGE                  = 5;
static constexpr std::size_t DEFAULT_CACHE_MAX_ENTRIES                  = 50000;
static constexpr std::size_t DEFAULT_CACHE_MAX_BYTES                    = 500 * 1024 * 1024;
static constexpr std::size_t DEFAULT_JOURNAL_MAX_ENTRIES                = 100000;
static constexpr std::size_t DEFAULT_JOURNAL_MAX_BYTES                  = 100 * 1024 * 1024;
static constexpr const char *DEFAULT_JOURNAL_CRON                       = "";
static constexpr const char *DEFAULT_JOURNAL_PATTERN                    = "%Y%m%d-%q-%Q";
static constexpr std::size_t DEFAULT_SNAPSHOT_MAX_ENTRIES               = 50000;
static constexpr std::size_t DEFAULT_SNAPSHOT_MAX_BYTES                 = 50 * 1024 * 1024;
static constexpr const char *DEFAULT_SNAPSHOT_CRON                      = "";
static constexpr const char *DEFAULT_SNAPSHOT_PATTERN                   = "%Q";
static constexpr nplex::proxy_protocol_e DEFAULT_PROXY_PROTOCOL         = nplex::proxy_protocol_e::OPTIONAL;
static constexpr const char *DEFAULT_PROXY_TRUSTED_HOSTS                = "127.0.0.1, ::1";
static constexpr bool        DEFAULT_USER_ACTIVE                        = true;
static constexpr bool        DEFAULT_USER_CAN_FORCE                     = false;
static constexpr bool        DEFAULT_USER_CAN_MONITOR                   = false;
static constexpr std::size_t DEFAULT_USER_MAX_CONNECTIONS               = 5;
static constexpr std::uint64_t DEFAULT_USER_KEEPALIVE_MILLIS            = 3000;
static constexpr std::size_t DEFAULT_USER_OUTPUT_QUEUE_MAX_BYTES        = 50 * 1024 * 1024;
static constexpr std::size_t DEFAULT_USER_INPUT_QUEUE_MAX_BYTES         = 450 * 1024 * 1024;
static constexpr std::uint64_t DEFAULT_USER_MAX_LAG_MILLIS              = 30000;
static constexpr nplex::lag_policy_e  DEFAULT_USER_LAG_POLICY           = nplex::lag_policy_e::RESYNC;

// Output queue policies
static constexpr std::string LAG_POLICY_RESYNC                          = "resync";
static constexpr std::string LAG_POLICY_DISCONNECT                      = "disconnect";

// Proxy protocol policies
static constexpr std::string PROXY_PROTOCOL_NONE                        = "none";
static constexpr std::string PROXY_PROTOCOL_OPTIONAL                    = "optional";
static constexpr std::string PROXY_PROTOCOL_REQUIRED                    = "required";

// ==========================================================
// Internal (static) functions
// ==========================================================

static std::string to_str(nplex::lag_policy_e policy)
{
    switch (policy) {
        case nplex::lag_policy_e::RESYNC:
            return LAG_POLICY_RESYNC;
        case nplex::lag_policy_e::DISCONNECT:
            return LAG_POLICY_DISCONNECT;
        default:
            assert(false);
            return LAG_POLICY_DISCONNECT;
    }
}

static std::string to_str(nplex::proxy_protocol_e protocol)
{
    switch (protocol) {
        case nplex::proxy_protocol_e::NONE:
            return PROXY_PROTOCOL_NONE;
        case nplex::proxy_protocol_e::OPTIONAL:
            return PROXY_PROTOCOL_OPTIONAL;
        case nplex::proxy_protocol_e::REQUIRED:
            return PROXY_PROTOCOL_REQUIRED;
        default:
            assert(false);
            return "optional";
    }
}

static bool is_blank(std::string_view s)
{
    return s.find_first_not_of(" \t\n\r\f\v") == std::string_view::npos;
}

static bool parse_bool(std::string_view str)
{
    if (str == "true")
        return true;

    if (str == "false")
        return false;

    throw nplex::nplex_exception("invalid bool value ({})", str);
}

static std::string parse_string(std::string_view str)
{
    // Remove matching quotes.
    if (str.size() >= 2 && str.front() == '"' && str.back() == '"')
        str = str.substr(1, str.size() - 2);

    std::string out;
    out.reserve(str.size());

    for (std::size_t i = 0; i < str.size(); ++i)
    {
        if (str[i] != '\\')
        {
            out += str[i];
            continue;
        }

        // Trailing backslash.
        if (++i >= str.size())
        {
            out += '\\';
            break;
        }

        switch (str[i])
        {
        case 'n':  out += '\n'; break;
        case 'r':  out += '\r'; break;
        case 't':  out += '\t'; break;
        case '\\': out += '\\'; break;
        case '"':  out += '"';  break;
        case '\'': out += '\''; break;

        // Unknown escape: preserve char, remove '\'.
        default:
            out += str[i];
            break;
        }
    }

    return out;
}

static std::string_view trim(std::string_view str)
{
    std::size_t start = 0;
    std::size_t end = str.size();

    while (start < end && isspace(str[start])) start++;
    while (end > start && isspace(str[end - 1])) end--;

    return str.substr(start, end - start);
}

static std::string parse_multi_string(std::string_view str, char delimiter = ',')
{
    std::string out;
    std::size_t start = 0;
    std::size_t end = 0;

    auto in = parse_string(str);

    while ((end = in.find(delimiter, start)) != std::string::npos)
    {
        auto entry = in.substr(start, end - start);
        auto trimmed_entry = trim(entry);
        
        if (trimmed_entry.empty())
            throw nplex::nplex_exception("empty entry in multi-string ({})", str);

        out += trimmed_entry;
        out += '\0';
        start = end + 1;
    }

    auto entry = in.substr(start);
    auto trimmed_entry = trim(entry);

    if (trimmed_entry.empty())
        throw nplex::nplex_exception("empty entry in multi-string ({})", str);

    out += trimmed_entry;
    out += '\0';

    return out;
}

template<typename T = float>
static T parse_float(std::string_view str)
{
    static_assert(std::is_floating_point_v<T>);

    if (str.empty() || !isdigit(str[0]))
        throw nplex::nplex_exception("invalid float value ({})", str);

    T num = 0;

    auto [ptr, ec] = std::from_chars(str.begin(), str.end(), num, std::chars_format::fixed);

    if (ec != std::errc())
        throw nplex::nplex_exception("invalid float value ({})", str);

    while (ptr != str.end() && isspace(*ptr)) ptr++;

    if (ptr != str.end())
        throw nplex::nplex_exception("invalid float value ({})", str);

    return num;
}

template<typename T = std::uint64_t>
static T parse_uint(std::string_view str)
{
    static_assert(std::is_unsigned_v<T>);

    if (str.empty() || !isdigit(str[0]))
        throw nplex::nplex_exception("invalid uint value ({})", str);

    T num = 0;

    auto [ptr, ec] = std::from_chars(str.begin(), str.end(), num);

    if (ec != std::errc())
        throw nplex::nplex_exception("invalid uint value ({})", str);

    while (ptr != str.end() && isspace(*ptr)) ptr++;

    if (ptr != str.end())
        throw nplex::nplex_exception("invalid uint value ({})", str);

    return num;
}

template<typename T = std::uint64_t>
static T parse_bytes(std::string_view str)
{
    static_assert(std::is_integral_v<T>);

    if (str.empty() || !isdigit(str[0]))
        throw nplex::nplex_exception("invalid bytes value({})", str);

    double num = 0.0;

    auto [ptr, ec] = std::from_chars(str.begin(), str.end(), num);
    if (ec != std::errc())
        throw nplex::nplex_exception("invalid bytes value ({})", str);

    if (ptr != str.end() && isspace(*ptr)) ptr++;
    std::string_view unit{ptr};

    if (unit.empty() || unit == "B")
        num *= 1;
    else if (unit == "KB")
        num *= 1024;
    else if (unit == "MB")
        num *= 1024 * 1024;
    else if (unit == "GB")
        num *= 1024 * 1024 * 1024;
    else
        throw nplex::nplex_exception("invalid bytes value ({})", str);

    if (num > static_cast<double>(std::numeric_limits<T>::max()))
        throw nplex::nplex_exception("bytes value out of range ({})", str);

    return static_cast<T>(num);
}

static nplex::lag_policy_e parse_lag_policy(std::string_view str)
{
    if (str == LAG_POLICY_RESYNC)
        return nplex::lag_policy_e::RESYNC;
    if (str == LAG_POLICY_DISCONNECT)
        return nplex::lag_policy_e::DISCONNECT;
    throw nplex::nplex_exception("invalid lag policy ({}), try '{}', or '{}'", 
        str, LAG_POLICY_RESYNC, LAG_POLICY_DISCONNECT);
}

static nplex::acl_t parse_acl(std::string_view str)
{
    if (str.size() < 6 || str[4] != ':')
        throw nplex::nplex_exception("invalid acl ({})", str);

    auto mode = nplex::parse_crud(str.substr(0, 4));
    std::string pattern{str.substr(5)};

    return nplex::acl_t{mode, pattern};
}

static std::string parse_pattern(std::string_view str)
{
    auto pattern = parse_string(str);

    if (is_blank(pattern))
        throw nplex::nplex_exception("empty pattern", str);

    auto resolved_pattern = nplex::resolve_pattern(pattern, 1);

    if (resolved_pattern.empty())
        throw nplex::nplex_exception("invalid pattern ({})", str);

    return std::string{str};
}

static std::string parse_cron_expression(std::string_view str)
{
    try
    {
        auto expr = parse_string(str);

        if (is_blank(expr))
            return "";

        cron::make_cron(expr);

        return expr;
    }
    catch (const cron::bad_cronexpr &e)
    {
        throw nplex::nplex_exception("invalid cron expression ({}): {}", str, e.what());
    }
}

static nplex::proxy_protocol_e parse_proxy_protocol(std::string_view str)
{
    if (str == PROXY_PROTOCOL_NONE)
        return nplex::proxy_protocol_e::NONE;
    if (str == PROXY_PROTOCOL_OPTIONAL)
        return nplex::proxy_protocol_e::OPTIONAL;
    if (str == PROXY_PROTOCOL_REQUIRED)
        return nplex::proxy_protocol_e::REQUIRED;
    throw nplex::nplex_exception("invalid proxy protocol ({}), try '{}', '{}', or '{}'", 
        str, PROXY_PROTOCOL_NONE, PROXY_PROTOCOL_OPTIONAL, PROXY_PROTOCOL_REQUIRED);
}

static bool is_valid_ip(std::string_view ip)
{
    assert(ip.data() && ip.size());

    in_addr ipv4;
    if (inet_pton(AF_INET, ip.data(), &ipv4) == 1)
        return true;

    in6_addr ipv6;
    return (inet_pton(AF_INET6, ip.data(), &ipv6) == 1);
}

static std::string parse_trusted_hosts(std::string_view str)
{
    auto ret = parse_multi_string(str);
    const char *p = ret.c_str();

    while (*p)
    {
        std::string_view item(p);

        if (!is_valid_ip(item))
            throw nplex::nplex_exception("invalid proxy trusted host ({})", item);

        p += item.size() + 1;
    }

    return ret;
}

static void parse_section_main(nplex::config_t *cfg, const char *name, const char *value)
{
    if (strcmp(name, NETWORK_ADDR) == 0) {
        cfg->context.addr = nplex::addr_t{parse_string(value)};
    } else if (strcmp(name, LOG_LEVEL) == 0) {
        cfg->log_level = nplex::parse_log_level(value);
    } else if (strcmp(name, MAX_SESSIONS) == 0) {
        cfg->context.max_sessions = parse_uint(value);
    } else if (strcmp(name, FSYNC) == 0) {
        cfg->storage.fsync = parse_bool(value);
    } else if (strcmp(name, MSG_MAX_BYTES) == 0) {
        cfg->context.msg_max_bytes = parse_bytes(value);
    } else if (strcmp(name, WRITE_QUEUE_MAX_ENTRIES) == 0) {
        cfg->storage.queue_max_entries = parse_uint(value);
    } else if (strcmp(name, WRITE_QUEUE_MAX_BYTES) == 0) {
        cfg->storage.queue_max_bytes = parse_bytes(value);
    } else if (strcmp(name, WRITE_FLUSH_MAX_ENTRIES) == 0) {
        cfg->storage.flush_max_entries = parse_uint(value);
    } else if (strcmp(name, WRITE_FLUSH_MAX_BYTES) == 0) {
        cfg->storage.flush_max_bytes = parse_bytes(value);
    } else if (strcmp(name, JOURNAL_MAX_ENTRIES) == 0) {
        cfg->storage.journal_max_entries = parse_uint(value);
    } else if (strcmp(name, JOURNAL_MAX_BYTES) == 0) {
        cfg->storage.journal_max_bytes = parse_bytes(value);
    } else if (strcmp(name, JOURNAL_CRON) == 0) {
        cfg->context.journal_cron = parse_cron_expression(value);
    } else if (strcmp(name, JOURNAL_PATTERN) == 0) {
        cfg->storage.journal_pattern = parse_pattern(value);
    } else if (strcmp(name, SNAPSHOT_MAX_ENTRIES) == 0) {
        cfg->context.snapshot_max_entries = parse_uint(value);
    } else if (strcmp(name, SNAPSHOT_MAX_BYTES) == 0) {
        cfg->context.snapshot_max_bytes = parse_bytes(value);
    } else if (strcmp(name, SNAPSHOT_CRON) == 0) {
        cfg->context.snapshot_cron = parse_cron_expression(value);
    } else if (strcmp(name, SNAPSHOT_PATTERN) == 0) {
        cfg->storage.snapshot_pattern = parse_pattern(value);
    } else if (strcmp(name, TOMBSTONE_MAX_ENTRIES) == 0) {
        cfg->store.tombstone_max_entries = parse_uint(value);
    } else if (strcmp(name, TOMBSTONE_MAX_AGE) == 0) {
        cfg->store.tombstone_max_age = parse_uint(value);
    } else if (strcmp(name, TOMBSTONE_MIN_AGE) == 0) {
        cfg->store.tombstone_min_age = parse_uint(value);
    } else if (strcmp(name, CACHE_MAX_ENTRIES) == 0) {
        cfg->context.cache_max_entries = parse_uint(value);
    } else if (strcmp(name, CACHE_MAX_BYTES) == 0) {
        cfg->context.cache_max_bytes = parse_bytes(value);
    } else if (strcmp(name, PROXY_PROTOCOL) == 0) {
        cfg->context.proxy_protocol = parse_proxy_protocol(value);
    } else if (strcmp(name, PROXY_TRUSTED_HOSTS) == 0) {
        cfg->context.proxy_trusted_hosts = parse_trusted_hosts(value);
    } else {
        throw nplex::nplex_exception("unrecognized entry '{}'", name);
    }
}

static void parse_section_user(nplex::user_t &user, const char *name, const char *value)
{
    if (strcmp(name, USER_PASSWORD) == 0) {
        user.password = value;
    } else if (strcmp(name, USER_ACTIVE) == 0) {
        user.params.active = parse_bool(value);
    } else if (strcmp(name, USER_CAN_FORCE) == 0) {
        user.params.can_force = parse_bool(value);
    } else if (strcmp(name, USER_CAN_MONITOR) == 0) {
        user.params.can_monitor = parse_bool(value);
    } else if (strcmp(name, USER_MAX_CONNECTIONS) == 0) {
        user.params.max_connections = parse_uint(value);
    } else if (strcmp(name, USER_KEEPALIVE_MILLIS) == 0) {
        user.params.session.keepalive_millis = parse_uint(value);
    } else if (strcmp(name, USER_OUTPUT_QUEUE_MAX_BYTES) == 0) {
        user.params.session.output_queue_max_bytes = parse_bytes(value);
    } else if (strcmp(name, USER_INPUT_QUEUE_MAX_BYTES) == 0) {
        user.params.session.input_queue_max_bytes = parse_bytes(value);
    } else if (strcmp(name, USER_MAX_LAG_MILLIS) == 0) {
        user.params.session.max_lag_millis = parse_uint(value);
    } else if (strcmp(name, USER_LAG_POLICY) == 0) {
        user.params.session.lag_policy = parse_lag_policy(value);
    } else if (strcmp(name, USER_ACL) == 0) {
        user.permissions.push_back(parse_acl(value));
    } else {
        throw nplex::nplex_exception("unrecognized entry '{}'", name);
    }
}

static int cb_inih_inner(void *obj, const char *section, const char *name, const char *value)
{
    auto cfg = static_cast<nplex::config_t *>(obj);

    // Case for global section (empty section name)
    if (strcmp(section, "") == 0) {
        parse_section_main(cfg, name, value);
        return true;
    }

    // Case for 'default user' section
    if (strcmp(section, SECTION_USER_DEFAULTS) == 0)
    {
        if (strcmp(name, USER_PASSWORD) == 0 || strcmp(name, USER_ACL) == 0)
            throw nplex::nplex_exception("unrecognized entry '{}'", name);

        parse_section_user(cfg->default_user, name, value);

        return true;
    }

    // Other sections are treated as user sections
    auto it = std::find_if(cfg->users.begin(), cfg->users.end(), [section](const nplex::user_t &usr) {
        return (usr.name == section);
    });

    if (it == cfg->users.end()) {
        cfg->users.push_back(cfg->default_user);
        it = std::prev(cfg->users.end());
        it->name = section;
    }

    parse_section_user(*it, name, value);

    return true;
}

static int cb_inih(void *obj, const char *section, const char *name, const char *value)
{
    try {
        return cb_inih_inner(obj, section, name, value);
    }
    catch (std::exception &e) {
        throw nplex::nplex_exception("{} in section '{}'", e.what(), (*section ? section : "global"));
    }
}

static void set_defaults(nplex::config_t &cfg)
{
    // Global/general defaults
    cfg.log_level = DEFAULT_LOG_LEVEL;

    // Network defaults
    cfg.context.addr = nplex::addr_t{DEFAULT_NETWORK_ADDR};
    cfg.context.max_sessions = DEFAULT_MAX_SESSIONS;
    cfg.context.msg_max_bytes = DEFAULT_MSG_MAX_BYTES;
    cfg.context.proxy_protocol = DEFAULT_PROXY_PROTOCOL;
    cfg.context.proxy_trusted_hosts = DEFAULT_PROXY_TRUSTED_HOSTS;

    // Storage defaults
    cfg.storage.fsync = DEFAULT_FSYNC;
    cfg.storage.queue_max_entries = DEFAULT_WRITE_QUEUE_MAX_ENTRIES;
    cfg.storage.queue_max_bytes = DEFAULT_WRITE_QUEUE_MAX_BYTES;
    cfg.storage.flush_max_entries = DEFAULT_WRITE_FLUSH_MAX_ENTRIES;
    cfg.storage.flush_max_bytes = DEFAULT_WRITE_FLUSH_MAX_BYTES;
    cfg.storage.journal_max_entries = DEFAULT_JOURNAL_MAX_ENTRIES;
    cfg.storage.journal_max_bytes = DEFAULT_JOURNAL_MAX_BYTES;
    cfg.context.journal_cron = DEFAULT_JOURNAL_CRON;
    cfg.storage.journal_pattern = DEFAULT_JOURNAL_PATTERN;

    // Snapshot defaults
    cfg.context.snapshot_max_entries = DEFAULT_SNAPSHOT_MAX_ENTRIES;
    cfg.context.snapshot_max_bytes = DEFAULT_SNAPSHOT_MAX_BYTES;
    cfg.context.snapshot_cron = DEFAULT_SNAPSHOT_CRON;
    cfg.storage.snapshot_pattern = DEFAULT_SNAPSHOT_PATTERN;

    // Tombstone defaults
    cfg.store.tombstone_max_entries = DEFAULT_TOMBSTONE_MAX_ENTRIES;
    cfg.store.tombstone_max_age = DEFAULT_TOMBSTONE_MAX_AGE;
    cfg.store.tombstone_min_age = DEFAULT_TOMBSTONE_MIN_AGE;

    // Cache defaults
    cfg.context.cache_max_entries = DEFAULT_CACHE_MAX_ENTRIES;
    cfg.context.cache_max_bytes = DEFAULT_CACHE_MAX_BYTES;

    // User defaults
    cfg.default_user.params.active = DEFAULT_USER_ACTIVE;
    cfg.default_user.params.can_force = DEFAULT_USER_CAN_FORCE;
    cfg.default_user.params.can_monitor = DEFAULT_USER_CAN_MONITOR;
    cfg.default_user.params.max_connections = DEFAULT_USER_MAX_CONNECTIONS;
    cfg.default_user.params.session.keepalive_millis = DEFAULT_USER_KEEPALIVE_MILLIS;
    cfg.default_user.params.session.output_queue_max_bytes = DEFAULT_USER_OUTPUT_QUEUE_MAX_BYTES;
    cfg.default_user.params.session.input_queue_max_bytes = DEFAULT_USER_INPUT_QUEUE_MAX_BYTES;
    cfg.default_user.params.session.max_lag_millis = DEFAULT_USER_MAX_LAG_MILLIS;
    cfg.default_user.params.session.lag_policy = DEFAULT_USER_LAG_POLICY;

    // Sanity: ensure tombstone_min_age does not exceed tombstone_max_age when both are set.
    if (cfg.store.tombstone_max_age > 0 && cfg.store.tombstone_min_age > cfg.store.tombstone_max_age)
        cfg.store.tombstone_min_age = cfg.store.tombstone_max_age;
}

template <typename T>
static void normalize_unlimited(T &value)
{
    if (value == static_cast<T>(0))
        value = std::numeric_limits<T>::max();
}

static void normalize(nplex::config_t &cfg)
{
    normalize_unlimited(cfg.context.max_sessions);
    normalize_unlimited(cfg.context.msg_max_bytes);
    normalize_unlimited(cfg.context.snapshot_max_entries);
    normalize_unlimited(cfg.context.snapshot_max_bytes);
    normalize_unlimited(cfg.context.cache_max_entries);
    normalize_unlimited(cfg.context.cache_max_bytes);
    normalize_unlimited(cfg.storage.queue_max_entries);
    normalize_unlimited(cfg.storage.queue_max_bytes);
    normalize_unlimited(cfg.storage.flush_max_entries);
    normalize_unlimited(cfg.storage.flush_max_bytes);
    normalize_unlimited(cfg.store.tombstone_max_entries);

    for (auto &user : cfg.users)
    {
        normalize_unlimited(user.params.max_connections);
        normalize_unlimited(user.params.session.input_queue_max_bytes);
        normalize_unlimited(user.params.session.output_queue_max_bytes);
        normalize_unlimited(user.params.session.max_lag_millis);
    }
}

// ==========================================================
// config_t methods
// ==========================================================

nplex::config_t::config_t(const fs::path &filepath)
{
    set_defaults(*this);

    if (!filepath.empty())
        load(filepath);
}

void nplex::config_t::load(const fs::path &filepath)
{
    int rc = ini_parse(filepath.c_str(), cb_inih, this);

    if (rc < 0)
        throw nplex_exception("Unable to read file");
    else if (rc > 0)
        throw nplex_exception("Syntax error at line {}", rc);

    if (store.tombstone_min_age > store.tombstone_max_age)
        throw nplex_exception("{} cannot exceed {}", TOMBSTONE_MIN_AGE, TOMBSTONE_MAX_AGE);

    normalize(*this);
}

void nplex::config_t::save(const fs::path &filepath) const
{
    std::ofstream ofs(filepath, std::ios::trunc);

    ofs << "# " << PROJECT_NAME << " configuration file." << std::endl;
    ofs << "# see " PROJECT_URL << std::endl;
    ofs << std::endl;

    ofs << NETWORK_ADDR << " = " << context.addr.str() << std::endl;
    ofs << LOG_LEVEL << " = " << to_string(log_level) << std::endl;
    ofs << FSYNC << " = " << fmt::format("{}", storage.fsync) << std::endl;
    ofs << PROXY_PROTOCOL << " = " << to_str(context.proxy_protocol) << std::endl;
    ofs << PROXY_TRUSTED_HOSTS << " = " << context.proxy_trusted_hosts << std::endl;
    ofs << std::endl;

    ofs << MAX_SESSIONS << " = " << context.max_sessions << std::endl;
    ofs << MSG_MAX_BYTES << " = " << bytes_to_string(context.msg_max_bytes) << std::endl;
    ofs << WRITE_QUEUE_MAX_ENTRIES << " = " << storage.queue_max_entries << std::endl;
    ofs << WRITE_QUEUE_MAX_BYTES << " = " << bytes_to_string(storage.queue_max_bytes) << std::endl;
    ofs << WRITE_FLUSH_MAX_ENTRIES << " = " << storage.flush_max_entries << std::endl;
    ofs << WRITE_FLUSH_MAX_BYTES << " = " << bytes_to_string(storage.flush_max_bytes) << std::endl;
    ofs << TOMBSTONE_MAX_ENTRIES << " = " << store.tombstone_max_entries << std::endl;
    ofs << TOMBSTONE_MAX_AGE << " = " << store.tombstone_max_age << std::endl;
    ofs << TOMBSTONE_MIN_AGE << " = " << store.tombstone_min_age << std::endl;
    ofs << CACHE_MAX_BYTES << " = " << bytes_to_string(context.cache_max_bytes) << std::endl;
    ofs << CACHE_MAX_ENTRIES << " = " << context.cache_max_entries << std::endl;
    ofs << JOURNAL_MAX_ENTRIES << " = " << storage.journal_max_entries << std::endl;
    ofs << JOURNAL_MAX_BYTES << " = " << bytes_to_string(storage.journal_max_bytes) << std::endl;
    ofs << JOURNAL_PATTERN << " = " << storage.journal_pattern << std::endl;
    ofs << JOURNAL_CRON << " = " << context.journal_cron << std::endl;
    ofs << SNAPSHOT_MAX_ENTRIES << " = " << context.snapshot_max_entries << std::endl;
    ofs << SNAPSHOT_MAX_BYTES << " = " << bytes_to_string(context.snapshot_max_bytes) << std::endl;
    ofs << SNAPSHOT_PATTERN << " = " << storage.snapshot_pattern << std::endl;
    ofs << SNAPSHOT_CRON << " = " << context.snapshot_cron << std::endl;
    ofs << std::endl;

    ofs << "[" << SECTION_USER_DEFAULTS << "]" << std::endl;
    ofs << USER_ACTIVE << " = " << fmt::format("{}", default_user.params.active) << std::endl;
    ofs << USER_CAN_FORCE << " = " << fmt::format("{}", default_user.params.can_force) << std::endl;
    ofs << USER_CAN_MONITOR << " = " << fmt::format("{}", default_user.params.can_monitor) << std::endl;
    ofs << USER_MAX_CONNECTIONS << " = " << default_user.params.max_connections << std::endl;
    ofs << USER_KEEPALIVE_MILLIS << " = " << default_user.params.session.keepalive_millis << std::endl;
    ofs << USER_OUTPUT_QUEUE_MAX_BYTES << " = " << bytes_to_string(default_user.params.session.output_queue_max_bytes) << std::endl;
    //ofs << USER_INPUT_QUEUE_MAX_BYTES << " = " << bytes_to_string(default_user.params.session.input_queue_max_bytes) << std::endl;
    ofs << USER_MAX_LAG_MILLIS << " = " << default_user.params.session.max_lag_millis << std::endl;
    ofs << USER_LAG_POLICY << " = " << to_str(default_user.params.session.lag_policy) << std::endl;
    ofs << std::endl;

    for (const auto &user : users)
    {
        if (user.name.empty())
            continue;

        ofs << "[" << user.name << "]" << std::endl;
        ofs << USER_PASSWORD << " = " << user.password << std::endl;
        if (user.params.active != default_user.params.active)
            ofs << USER_ACTIVE << " = " << fmt::format("{}", user.params.active) << std::endl;
        if (user.params.can_force != default_user.params.can_force)
            ofs << USER_CAN_FORCE << " = " << fmt::format("{}", user.params.can_force) << std::endl;
        if (user.params.can_monitor != default_user.params.can_monitor)
            ofs << USER_CAN_MONITOR << " = " << fmt::format("{}", user.params.can_monitor) << std::endl;
        if (user.params.max_connections != default_user.params.max_connections)
            ofs << USER_MAX_CONNECTIONS << " = " << user.params.max_connections << std::endl;
        if (user.params.session.keepalive_millis != default_user.params.session.keepalive_millis)
            ofs << USER_KEEPALIVE_MILLIS << " = " << user.params.session.keepalive_millis << std::endl;
        if (user.params.session.output_queue_max_bytes != default_user.params.session.output_queue_max_bytes)
            ofs << USER_OUTPUT_QUEUE_MAX_BYTES << " = " << bytes_to_string(user.params.session.output_queue_max_bytes) << std::endl;
        //if (user.params.session.input_queue_max_bytes != default_user.params.session.input_queue_max_bytes)
        //    ofs << USER_INPUT_QUEUE_MAX_BYTES << " = " << bytes_to_string(user.params.session.input_queue_max_bytes) << std::endl;
        if (user.params.session.max_lag_millis != default_user.params.session.max_lag_millis)
            ofs << USER_MAX_LAG_MILLIS << " = " << user.params.session.max_lag_millis << std::endl;
        if (user.params.session.lag_policy != default_user.params.session.lag_policy)
            ofs << USER_LAG_POLICY << " = " << to_str(user.params.session.lag_policy) << std::endl;

        for (const auto &acl : user.permissions)
            if (!acl.pattern.empty())
                ofs << USER_ACL << " = " << crud_to_string(acl.mode) << ":" << acl.pattern << std::endl;

        ofs << std::endl;
    }

    if (users.empty())
    {
        ofs << "[admin]" << std::endl;
        ofs << USER_ACTIVE << " = true" << std::endl;
        ofs << USER_PASSWORD << " = s3cr3t" << std::endl;
        ofs << USER_CAN_FORCE << " = true" << std::endl;
        ofs << USER_CAN_MONITOR << " = true" << std::endl;
        ofs << USER_ACL << " = crud:**" << std::endl;
        ofs << std::endl;
    }

    if (!ofs)
        throw nplex_exception("Error writing file {}", filepath.filename().string());

    ofs.close();
}
