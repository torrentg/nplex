#pragma once

#include "addr.hpp"
#include <cstdint>
#include <string>
#include <vector>

namespace nplex {

enum class lag_policy_e : std::uint8_t
{
    RESYNC,
    DISCONNECT
};

enum class proxy_protocol_e : std::uint8_t
{
    NONE,
    OPTIONAL,
    REQUIRED
};

struct context_params_t
{
    addr_t addr;                                    // Address (host:port) to listen on.
    std::size_t max_sessions = 0;                   // Maximum number of simultaneous active sessions (0 = unlimited).
    std::size_t msg_max_bytes = 0;                  // Maximum output message size (0 = unlimited).
    std::size_t cache_max_entries = 0;              // Maximum number of entries in the cache (0 = unlimited).
    std::size_t cache_max_bytes = 0;                // Maximum bytes in the cache (0 = unlimited).
    std::size_t snapshot_max_entries = 0;           // Maximum number of updates between two snapshots (0 = unlimited).
    std::size_t snapshot_max_bytes = 0;             // Maximum bytes between two snapshots (0 = unlimited).
    std::string journal_cron = "";                  // Cron expression for journal rotation (empty = disabled).
    std::string snapshot_cron = "";                 // Cron expression for snapshot creation (empty = disabled).
    std::string proxy_trusted_hosts;                // Multi-string of trusted proxy hosts (empty means all hosts are trusted).
    proxy_protocol_e proxy_protocol{};              // Proxy protocol configuration.
};

struct session_params_t
{
    std::uint64_t keepalive_millis = 0;             // Delay between keepalive messages (0 = disabled).
    std::size_t input_queue_max_bytes = 0;          // Maximum bytes in the input queue (0 = unlimited).
    std::size_t output_queue_max_bytes = 0;         // Maximum bytes in the output queue (0 = unlimited).
    std::uint64_t max_lag_millis = 0;               // Maximum millis between last_persisted_rev and last_processed_rev (0 = unlimited).
    lag_policy_e lag_policy{};                      // Policy applied when a LIVE session exceeds the configured maximum lag
};

struct user_params_t
{
    bool active = false;                            // User is active or disabled.
    bool can_force = false;                         // Can force to accept dirty transactions.
    bool can_monitor = false;                       // Can monitor active sessions.
    std::size_t max_connections = 0;                // Maximum number of simultaneous connections (0 = unlimited).
    session_params_t session;                       // Session parameters.
};

struct storage_params_t
{
    bool fsync = true;                              // Enable/disable fsync for write updates.
    std::size_t queue_max_entries = 0;              // Maximum entries pending to be written (0 = unlimited).
    std::size_t queue_max_bytes = 0;                // Maximum bytes pending to be written (0 = unlimited).
    std::size_t flush_max_entries = 0;              // Maximum entries per batch write (0 = unlimited).
    std::size_t flush_max_bytes = 0;                // Maximum bytes per batch write (0 = unlimited).
    std::size_t journal_max_entries = 0;            // Maximum entries in a journal before rotating (0 = unlimited).
    std::size_t journal_max_bytes = 0;              // Maximum bytes in a journal before rotating (0 = unlimited).
    std::string journal_pattern = "%Y%m%d-%q-%Q";   // Pattern for journal file names.
    std::string snapshot_pattern = "%Q";            // Pattern for snapshot file names.
};

struct store_params_t
{
    std::size_t tombstone_max_entries = 0;          // Maximum number of tombstones (0 = unlimited).
    std::size_t tombstone_max_age = 0;              // Maximum tombstone age in revisions before eligible for purging (0 = unlimited).
    std::size_t tombstone_min_age = 0;              // Minimum tombstone age in revisions before eligible for purging.
};

} // namespace nplex
