#pragma once

#include "common.hpp"
#include "addr.hpp"
#include <flatbuffers/flatbuffers.h>
#include <uv.h>
#include <array>
#include <span>

namespace nplex {

// Forward declarations
namespace msgs {
    struct Message;
}

// Forward declarations
class session_t;

/**
 * Network frame:
 * 
 *  +--------------+--------------+-------------------+
 *  | length       | checksum     | content           |
 *  +--------------+--------------+-------------------+
 *  | 4 bytes      | 4 bytes      | N bytes           |
 *  | big-endian   | big-endian   | flatbuffer        |
 *  +--------------+--------------+-------------------+
 * 
 * - length: Content length in bytes
 * - checksum: CRC32 of content
 * - content: FlatBuffer Message
 */

/**
 * This class is designed to minimize the number of memory allocations 
 * and copies when sending messages to the network. A single allocation covers:
 *   - uv_write_t object
 *   - data used to detect slow consumption (creation_at and next)
 *   - multiple uv_buf_t (required to pass multiple buffers to uv_write)
 *   - multiple DetachedBuffer
 *   - multiple lengths and checksums
 */
class outgoing_network_frames_t
{
  public:

    // Factory methods
    static outgoing_network_frames_t * create(std::span<DetachedBuffer> msgs, uv_loop_t *loop);
    static outgoing_network_frames_t * create(DetachedBuffer &&msg, uv_loop_t *loop){
        DetachedBuffer arr[1] = { std::move(msg) };
        return create(arr, loop);
    };
    static void destroy(outgoing_network_frames_t *obj);

    // Non-copiable
    outgoing_network_frames_t(const outgoing_network_frames_t&) = delete;
    outgoing_network_frames_t& operator=(const outgoing_network_frames_t&) = delete;

    // Destructor
    ~outgoing_network_frames_t();

    constexpr static std::size_t max_num_msgs = 128;     // Max iovec supported by kernel is 1024, each msg is 2 iovecs
    uv_write_t *get_req() { return &write_req; }
    const uv_buf_t * get_bufs_ptr() const { return reinterpret_cast<const uv_buf_t *>(this + 1); }
    std::size_t get_bufs_len() const { return (num_msgs * 2); }
    std::size_t get_total_length() const { return total_length; }
    std::size_t get_num_msgs() const { return num_msgs; }
    const msgs::Message * get_msg(std::size_t idx) const { return fb::GetRoot<nplex::msgs::Message>(get_bufs_ptr()[idx * 2 + 1].base); }
    std::uint64_t get_created_at() const { return created_at; }
    void set_created_at(std::uint64_t ts) { created_at = ts; }
    outgoing_network_frames_t * get_next() const { return next; }
    void set_next(outgoing_network_frames_t *n) { next = n; }

  private:

    struct values_t {
        std::uint32_t len = 0;                      // FlatBuffer payload length in bytes (big-endian)
        std::uint32_t checksum = 0;                 // CRC32 of payload bytes (big-endian)
        DetachedBuffer content;                     // Message content (flatbuffer serialized data)
    };

    uv_write_t write_req;                           // Write request object
    std::size_t num_msgs = 0;                       // Number of messages in the batch
    std::size_t total_length = 0;                   // Total length (sum of serialized data)
    std::uint64_t created_at = 0;                   // Creation timestamp (millis)
    outgoing_network_frames_t *next = nullptr;      // Pointer to next frame in the linked list
    // uv_buf_t[2 * num_msgs]                       // Memory allocated by create()
    // values_t[num_msgs]                           // Memory allocated by create()

    outgoing_network_frames_t() = default;
};

/**
 * Parse a network frame.
 * 
 * Checks the frame integrity and returns the flatbuffer message.
 * 
 * @param[in] ptr Pointer to received data.
 * @param[in] len Length of received data.
 * 
 * @return The message or 
 *         nullptr on error.
 */
const msgs::Message * parse_network_frame(const char *ptr, std::size_t len);

struct connection_params_t
{
    std::size_t input_queue_max_bytes = 0;          // Maximum bytes in the input queue (0 = unlimited).
    std::uint64_t keepalive_millis = 0;             // Delay between keepalive messages (0 = disabled).
    std::uint64_t max_lag_millis = 0;               // Maximum millis between last_persisted_rev and last_processed_rev (0 = unlimited).
};

struct connection_stats_t
{
    millis_t since{0};                              // Timestamp connection was established (UTC millis since epoch)
    std::size_t recv_msgs = 0;                      // Total received messages
    std::size_t recv_bytes = 0;                     // Total received bytes
    std::size_t sent_msgs = 0;                      // Total sent messages
    std::size_t sent_bytes = 0;                     // Total sent bytes
};

/**
 * Connection memory layout.
 * 
 * These are the connection_t private members of connection_t that are 
 * accessed by public libuv callbacks.
 *
 * m_tcp.data points to 'this'.
 * m_tcp.loop->data points to the context.
 */
struct connection_s
{
  public:

    connection_s(session_t *session, uv_stream_t *stream);
    ~connection_s();
    connection_s(const connection_s &) = delete;
    connection_s(connection_s &&) = delete;
    connection_s & operator=(const connection_s &) = delete;
    connection_s & operator=(connection_s &&) = delete;

    bool is_closed() const;
    std::size_t write_queue_bytes() const;

    // Methods called by libuv callbacks
    void on_lag_timeout();
    void on_keepalive_timeout();
    void on_tcp_alloc(uv_buf_t *buf);
    void on_tcp_read(ssize_t nread, const uv_buf_t *buf);
    void on_tcp_write(outgoing_network_frames_t *chunk, int status);
    void on_tcp_shutdown(int status);
    void on_close();

  protected:

    uv_tcp_t m_tcp = {};                                // Libuv tcp handle (must be first)
    addr_t m_addr;                                      // Peer address
    session_t *m_session = nullptr;                     // Associated session
    uv_timer_t *m_timer_keepalive = nullptr;            // Next keepalive timer
    uv_timer_t *m_timer_lag = nullptr;                  // Message delivery timer
    std::array<char, UINT16_MAX> m_input_buffer = {0};  // Input buffer used by read()
    std::string m_input_msg;                            // Current incoming message/s
    std::vector<const msgs::Message *> m_input_batch;   // Parsed msgs waiting to be processed
    outgoing_network_frames_t *m_head = nullptr;        // Oldest write command in the queue
    outgoing_network_frames_t *m_tail = nullptr;        // Newest write command in the queue
    connection_params_t m_params;                       // Connection parameters
    connection_stats_t m_stats;                         // Connection statistics
    int m_error = 0;                                    // Disconnection cause

    void shutdown(int rc);
    void disconnect(int rc);
    void send(DetachedBuffer &&buf);
    void send(std::span<DetachedBuffer> msgs);
    void create_timer(uv_timer_t *&timer);
    void remove_timer(uv_timer_t *&timer);
    void start_timer_lag();
    void enable_keepalive();
    void enable_lag_detection();
    bool process_proxy_header();
};

/**
 * Class representing a network connection.
 * 
 * This class knows nothing about bussiness logic.
 * Deals with the event loop, messages, timers, etc.
 * 
 * @note This class is not thread-safe.
 * 
 * Main dutties are:
 * - Manage libuv resources
 * - Keep the connection alive (keepalive)
 * - Notifying about delivery lag (if any)
 * - Send messages
 * - Receive messages
 * - Handle disconnections
 * 
 * Callbacks to the session:
 * - session()->process_requests()
 * - session()->process_delivered_msg()
 * - session()->process_delivery_lag()
 * - session()->send_keepalive()
 * - session()->release()
 */
class connection_t : private connection_s
{
  public:

    connection_t(session_t *session, uv_stream_t *stream) : connection_s(session, stream) {}
    ~connection_t() = default;

    connection_t(const connection_t&) = delete;
    connection_t& operator=(const connection_t&) = delete;

    /**
     * Get the remote addr object (peer address).
     * 
     * @return The peer address.
     */
    const addr_t & addr() const { return m_addr; }

    /**
     * Get the connection parameters.
     * 
     * @return The connection parameters.
     */
    const auto & params() const { return m_params; }

    /**
     * Get the connection statistics.
     * 
     * @return The connection statistics.
     */
    const auto & stats() const { return m_stats; }

    /**
     * Get the disconnection cause.
     * 
     * @see ERR_* defines.
     * @see uv_strerror().
     * 
     * @return The last error code.
     */
    int error() const { return m_error; }

    /**
     * Configure the connection parameters.
     * 
     * @param[in] params_ Connection parameters.
     */
    void config(const connection_params_t &params_);

    /**
     * Get the current write queue size in bytes.
     * 
     * @return The number of bytes in the write queue.
     */
    using connection_s::write_queue_bytes;

    /**
     * Check if the connection is closed.
     * 
     * @return true if closed, false otherwise.
     */
    using connection_s::is_closed;

    /**
     * Disconnect the connection cancelling all pending operations.
     * 
     * @param[in] rc Disconnection cause (error code).
     */
    using connection_s::disconnect;

    /**
     * Shutdown the connection gracefully (send pending messages).
     * 
     * @param[in] rc Disconnection cause (error code).
     */
    using connection_s::shutdown;

    /**
     * Send a message to the peer.
     * 
     * @param[in] buf Message to send.
     */
    using connection_s::send;

};

} // namespace nplex
