#pragma once

#include "addr.hpp"
#include <cstdint>

namespace nplex {

enum class lag_policy_e : std::uint8_t
{
    RESYNC,
    DISCONNECT
};

struct context_params_t
{
    addr_t addr;                                    // Address (host:port) to listen on.
    std::uint32_t max_sessions = 0;                 // Maximum number of simultaneous active sessions (0 = unlimited).
    std::uint32_t msg_max_bytes = 0;                // Maximum output message size (0 = unlimited).
    std::uint32_t cache_max_entries = 0;            // Maximum number of entries in the cache (0 = unlimited).
    std::uint32_t cache_max_bytes = 0;              // Maximum bytes in the cache (0 = unlimited).
    std::uint32_t snapshot_max_entries = 0;         // Maximum number of updates between two snapshots (0 = unlimited).
    std::uint32_t snapshot_max_bytes = 0;           // Maximum bytes between two snapshots (0 = unlimited).
};

struct connection_params_t
{
    std::uint64_t keepalive_millis = 0;             // Delay between keepalive messages (0 = disabled).
    float timeout_factor = 3.0f;                    // Timeout factor (> 1.0).
    std::size_t input_queue_max_bytes = 0;          // Maximum bytes in the input queue (0 = unlimited).
    std::size_t output_queue_max_bytes = 0;         // Maximum bytes in the output queue (0 = unlimited).
    std::uint64_t lag_millis = 0;                   // Maximum millis a msg can spend in the output queue (0 = unlimited).
    lag_policy_e lag_policy = lag_policy_e::RESYNC; // Output queue policy.
};

struct user_params_t
{
    bool active = false;                            // User is active or disabled.
    bool can_force = false;                         // Can force to accept dirty transactions.
    bool can_monitor = false;                       // Can monitor active sessions.
    std::uint32_t max_connections = 0;              // Maximum number of simultaneous connections (0 = unlimited).
    connection_params_t connection;                 // Connection parameters.
};

struct storage_params_t
{
    bool fsync = true;                              // Enable/disable fsync for write updates.
    std::uint32_t queue_max_entries = 0;            // Maximum entries pending to be written (0 = unlimited).
    std::uint32_t queue_max_bytes = 0;              // Maximum bytes pending to be written (0 = unlimited).
    std::uint32_t flush_max_entries = 0;            // Maximum entries per batch write (0 = unlimited).
    std::uint32_t flush_max_bytes = 0;              // Maximum bytes per batch write (0 = unlimited).
    std::uint32_t journal_max_entries = 0;          // Maximum entries in a journal before rotating (0 = unlimited).
    std::uint32_t journal_max_bytes = 0;            // Maximum bytes in a journal before rotating (0 = unlimited).
};

struct store_params_t
{
    std::uint32_t tombstone_max_entries = 0;        // Maximum number of tombstones (0 = unlimited).
    std::uint32_t tombstone_max_age = 0;            // Maximum tombstone age in revisions before eligible for purging (0 = unlimited).
    std::uint32_t tombstone_min_age = 0;            // Minimum tombstone age in revisions before eligible for purging.
};

} // namespace nplex
