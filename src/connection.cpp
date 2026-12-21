#include "connection.hpp"
#include "context.hpp"
#include "session.hpp"
#include "logger.hpp"
#include "proxy.hpp"
#include "utils.hpp"
#include <arpa/inet.h>
#include <cassert>

// ==========================================================
// Internal (static) functions
// ==========================================================

template <typename T>
static auto get_handle(T* obj) -> decltype(reinterpret_cast<std::conditional_t<std::is_const<T>::value, const uv_handle_t*, uv_handle_t*>>(obj)) {
    return reinterpret_cast<std::conditional_t<std::is_const<T>::value, const uv_handle_t*, uv_handle_t*>>(obj);
}

template <typename T>
static auto get_stream(T* obj) -> decltype(reinterpret_cast<std::conditional_t<std::is_const<T>::value, const uv_stream_t*, uv_stream_t*>>(obj)) {
    return reinterpret_cast<std::conditional_t<std::is_const<T>::value, const uv_stream_t*, uv_stream_t*>>(obj);
}

struct outgoing_network_frames_deleter
{
    nplex::outgoing_network_frames_t *chunk;

    explicit outgoing_network_frames_deleter(nplex::outgoing_network_frames_t* c) : chunk(c) {}
    ~outgoing_network_frames_deleter() { nplex::outgoing_network_frames_t::destroy(chunk); }
    outgoing_network_frames_deleter(const outgoing_network_frames_deleter &) = delete;
    outgoing_network_frames_deleter & operator=(const outgoing_network_frames_deleter &) = delete;
};

static int get_peeraddr(const uv_tcp_t *con, char *str, std::size_t len)
{
    int rc = 0;
    sockaddr_storage sa = {};
    int sa_len = sizeof(sa);

    if ((rc = uv_tcp_getpeername(con, reinterpret_cast<sockaddr *>(&sa), &sa_len)) != 0)
        return rc;

    char ip[INET6_ADDRSTRLEN] = {0};
    if ((rc = uv_ip_name(reinterpret_cast<sockaddr *>(&sa), ip, sizeof(ip))) != 0)
        return rc;

    const int family = sa.ss_family;

    if (family == AF_INET) {
        auto *addr_in = reinterpret_cast<const sockaddr_in *>(&sa);
        auto port = ntohs(addr_in->sin_port);
        std::snprintf(str, len, "%s:%hu", ip, port);
        return 0;
    }

    if (family == AF_INET6) {
        auto *addr_in6 = reinterpret_cast<const sockaddr_in6 *>(&sa);
        auto port = ntohs(addr_in6->sin6_port);
        std::snprintf(str, len, "[%s]:%hu", ip, port);
        return 0;
    }

    return UV_EAI_FAMILY;
}

static bool is_trusted_host(const nplex::addr_t &addr, const std::string &trusted_hosts)
{
    if (trusted_hosts.empty())
        return true;

    const char *p = trusted_hosts.c_str();

    while (*p)
    {
        std::string_view item(p);

        if (item == addr.host())
            return true;

        p += item.size() + 1;
    }

    return false;
}

static void cb_tcp_alloc(uv_handle_t *handle, std::size_t suggested_size, uv_buf_t *buf)
{
    UNUSED(suggested_size);
    auto obj = reinterpret_cast<nplex::connection_s *>(handle->data);
    assert(obj);
    obj->on_tcp_alloc(buf);
}

static void cb_tcp_read(uv_stream_t *stream, ssize_t nread, const uv_buf_t *buf)
{
    auto obj = reinterpret_cast<nplex::connection_s *>(stream->data);
    assert(obj);
    obj->on_tcp_read(nread, buf);
}

static void cb_tcp_write(uv_write_t *req, int status)
{
    auto chunk = static_cast<nplex::outgoing_network_frames_t *>(req->data);
    assert(chunk);
    auto obj = reinterpret_cast<nplex::connection_s *>(req->handle->data);
    assert(obj);
    obj->on_tcp_write(chunk, status);
}

static void cb_tcp_shutdown(uv_shutdown_t *req, int status)
{
    auto obj = reinterpret_cast<nplex::connection_s *>(req->data);
    assert(obj);
    delete req;
    obj->on_tcp_shutdown(status);
}

static void cb_close_connection(uv_handle_t *handle)
{
    auto obj = reinterpret_cast<nplex::connection_s *>(handle);
    obj->on_close();
}

static void cb_keepalive_timeout(uv_timer_t* timer)
{
    auto obj = static_cast<nplex::connection_s *>(timer->data);
    assert(obj);
    obj->on_keepalive_timeout();
}

static void cb_lag_timeout(uv_timer_t* timer)
{
    auto obj = static_cast<nplex::connection_s *>(timer->data);
    assert(obj);
    obj->on_lag_timeout();
}

static void cb_close_timer(uv_handle_t *handle)
{
    delete reinterpret_cast<uv_timer_t *>(handle);
}

// ==========================================================
// outgoing_network_frames_t methods
// ==========================================================

nplex::outgoing_network_frames_t * nplex::outgoing_network_frames_t::create(std::span<DetachedBuffer> msgs, uv_loop_t *loop)
{
    if (msgs.empty() || msgs.size() > max_num_msgs)
        throw std::invalid_argument("invalid number of messages");

    std::size_t total_length = 0;
    std::size_t num_msgs = msgs.size();
    std::size_t allocation_size = sizeof(outgoing_network_frames_t) + num_msgs * (2 * sizeof(uv_buf_t) + sizeof(values_t));

    char *ptr = static_cast<char *>(::operator new(allocation_size));

    outgoing_network_frames_t *ret = new (ptr) outgoing_network_frames_t();
    uv_buf_t *buf_ptr = reinterpret_cast<uv_buf_t *>(ptr + sizeof(outgoing_network_frames_t));
    values_t *values_ptr = reinterpret_cast<values_t *>(ptr + sizeof(outgoing_network_frames_t) + num_msgs * 2 * sizeof(uv_buf_t));

    for (std::size_t i = 0; i < num_msgs; ++i)
    {
        auto &content = msgs[i];
        if (content.size() > UINT32_MAX) {
            destroy(ret);
            throw std::overflow_error("Message content exceeds maximum allowed size");
        }

        // Writes the content length
        std::uint32_t content_len = static_cast<std::uint32_t>(content.size());
        values_ptr[i].len = htonl(content_len);
        total_length += content_len + 2 * sizeof(std::uint32_t);

        // Moves the content
        new (&values_ptr[i].content) DetachedBuffer();
        values_ptr[i].content = std::move(content);

        // Computes the checksum
        std::uint32_t checksum = 0;
        checksum = crc32(reinterpret_cast<const char *>(values_ptr[i].content.data()), content_len);
        values_ptr[i].checksum = htonl(checksum);

        // Fills the buffers
        buf_ptr[2 * i + 0] = uv_buf_t{.base = reinterpret_cast<char *>(&values_ptr[i].len), .len = 2 * sizeof(std::uint32_t)};
        buf_ptr[2 * i + 1] = uv_buf_t{.base = reinterpret_cast<char *>(values_ptr[i].content.data()), .len = content_len};
    }

    ret->num_msgs = num_msgs;

    if (total_length > UINT32_MAX) {
        destroy(ret);
        throw std::overflow_error("Total message length exceeds maximum allowed size");
    }

    ret->total_length = total_length;
    ret->created_at = uv_now(loop);
    ret->next = nullptr;

    return ret;
}

void nplex::outgoing_network_frames_t::destroy(outgoing_network_frames_t *obj)
{
    if (obj == nullptr)
        return;

    auto ptr = static_cast<void *>(obj);
    obj->~outgoing_network_frames_t();
    ::operator delete(ptr);
}

nplex::outgoing_network_frames_t::~outgoing_network_frames_t()
{
    if (num_msgs == 0)
        return;

    char *ptr = reinterpret_cast<char *>(this);
    uv_buf_t *buf_ptr = reinterpret_cast<uv_buf_t *>(ptr + sizeof(outgoing_network_frames_t));
    values_t *values_ptr = reinterpret_cast<values_t *>(ptr + sizeof(outgoing_network_frames_t) + num_msgs * 2 * sizeof(uv_buf_t));

    for (std::size_t i = 0; i < 2 * num_msgs; ++i)
        buf_ptr[i].~uv_buf_t();

    for (std::size_t i = 0; i < num_msgs; ++i)
        values_ptr[i].~values_t();
}

// ==========================================================
// nplex functions
// ==========================================================

const nplex::msgs::Message * nplex::parse_network_frame(const char *ptr, std::size_t len)
{
    if (len <= 2 * sizeof(std::uint32_t))
        return nullptr;

    std::uint32_t content_len = ntohl_ptr(ptr);

    if (len != (2 * sizeof(std::uint32_t) + content_len))
        return nullptr;

    std::uint32_t checksum = ntohl_ptr(ptr + sizeof(std::uint32_t));

    ptr += 2 * sizeof(std::uint32_t);
    len -= 2 * sizeof(std::uint32_t);

    if (checksum != crc32(ptr, len))
        return nullptr;

    auto verifier = fb::Verifier(reinterpret_cast<const std::uint8_t *>(ptr), len);

    if (!verifier.VerifyBuffer<msgs::Message>(nullptr))
        return nullptr;

    return fb::GetRoot<msgs::Message>(ptr);
}

// ==========================================================
// connection_s methods
// ==========================================================

nplex::connection_s::connection_s(session_t *session, uv_stream_t *stream)
{
    assert(stream);
    assert(stream->loop);
    assert(stream->loop->data);

    // We cannot throw an exception in this constructor because we need 
    // to close it properly (in the event loop) due to the uv_tcp_t object.

    int rc = 0;
    char addr_str[256] = {0};

    if ((rc = uv_tcp_init(stream->loop, &m_tcp)) != 0)
        goto CTOR_ERR;

    m_tcp.data = this;

    if ((rc = uv_accept(stream, ::get_stream(&m_tcp))) != 0)
        goto CTOR_ERR;

    if ((rc = uv_tcp_nodelay(&m_tcp, 1)) != 0) // disable nagle
        goto CTOR_ERR;

    if ((rc = uv_read_start(::get_stream(&m_tcp), ::cb_tcp_alloc, ::cb_tcp_read)) != 0)
        goto CTOR_ERR;

    if ((rc = ::get_peeraddr(&m_tcp, addr_str, sizeof(addr_str))) != 0)
        goto CTOR_ERR;

    m_addr = addr_t(addr_str);
    m_session = session;
    m_stats.since = now();

    return;

CTOR_ERR:
    m_error = rc;
    uv_close(::get_handle(this), ::cb_close_connection);
}

nplex::connection_s::~connection_s()
{
    assert(is_closed());
    assert(m_timer_keepalive == nullptr);
    assert(m_timer_lag == nullptr);
}

bool nplex::connection_s::is_closed() const
{
    return uv_is_closing(::get_handle(&m_tcp));
}

std::size_t nplex::connection_s::write_queue_bytes() const
{
    return uv_stream_get_write_queue_size(::get_stream(&m_tcp));
}

void nplex::connection_s::disconnect(int rc)
{
    if (!m_error)
        m_error = rc;

    remove_timer(m_timer_keepalive);
    remove_timer(m_timer_lag);

    if (!uv_is_closing(::get_handle(&m_tcp)))
        uv_close(::get_handle(&m_tcp), ::cb_close_connection);
}

void nplex::connection_s::shutdown(int rc)
{
    if (!m_error)
        m_error = rc;

    if (uv_is_closing(::get_handle(&m_tcp)))
        return;

    uv_read_stop(::get_stream(&m_tcp));

    auto req = new uv_shutdown_t{};
    req->data = this;

    rc = uv_shutdown(req, ::get_stream(&m_tcp), ::cb_tcp_shutdown);

    if (rc != 0)
    {
        delete req;

        if (rc == UV_EALREADY)
            return;

        disconnect(rc);
    }
}

void nplex::connection_s::create_timer(uv_timer_t *&timer)
{
    int rc = 0;

    if (timer != nullptr)
        return;

    timer = new uv_timer_t{};

    if ((rc = uv_timer_init(m_tcp.loop, timer)) != 0)
    {
        delete timer;
        timer = nullptr;
        disconnect(rc);
        return;
    }

    timer->data = this;
}

void nplex::connection_s::remove_timer(uv_timer_t *&timer)
{
    if (timer && !uv_is_closing(::get_handle(timer)))
    {
        uv_timer_stop(timer);
        uv_close(::get_handle(timer), ::cb_close_timer);
    }

    timer = nullptr;
}

void nplex::connection_s::send(DetachedBuffer &&buf)
{
    DetachedBuffer arr[1] = { std::move(buf) };
    send(arr);
}

void nplex::connection_s::send(std::span<DetachedBuffer> msgs)
{
    int rc = 0;

    auto chunk = outgoing_network_frames_t::create(msgs, m_tcp.loop);

    auto req = chunk->get_req();
    req->data = chunk;

    if (!m_tail)
    {
        m_head = chunk;
        m_tail = chunk;
        start_timer_lag();
    }
    else
    {
        m_tail->set_next(chunk);
        m_tail = chunk;
        assert(!m_timer_lag || uv_is_active(::get_handle(m_timer_lag)));
    }

    if ((rc = uv_write(req, ::get_stream(&m_tcp), chunk->get_bufs_ptr(), chunk->get_bufs_len(), ::cb_tcp_write)) != 0) {
        outgoing_network_frames_t::destroy(chunk);
        disconnect(rc);
        return;
    }

    if (m_timer_keepalive && uv_is_active(::get_handle(m_timer_keepalive)))
        uv_timer_again(m_timer_keepalive);
}

void nplex::connection_s::start_timer_lag()
{
    if (!m_timer_lag || uv_is_closing(::get_handle(m_timer_lag)))
        return;

    uv_timer_stop(m_timer_lag);

    if (!m_head)
        return;

    auto now = uv_now(m_tcp.loop);
    assert(now >= m_head->get_created_at());
    auto elapsed = now - m_head->get_created_at();
    auto max_lag = m_params.max_lag_millis;

    if (elapsed >= max_lag) {
        on_lag_timeout();
        return;
    }

    auto millis = max_lag - elapsed;
    int rc = uv_timer_start(m_timer_lag, cb_lag_timeout, millis, 0);

    if (rc != 0)
        disconnect(rc);
}

void nplex::connection_s::on_keepalive_timeout()
{
    m_session->send_keepalive();
}

void nplex::connection_s::on_lag_timeout()
{
    m_session->process_delivery_lag();
}

void nplex::connection_s::on_tcp_write(outgoing_network_frames_t *chunk, int status)
{
    outgoing_network_frames_deleter guard(chunk);

    m_stats.sent_msgs += chunk->get_num_msgs();
    m_stats.sent_bytes += chunk->get_total_length();

    m_head = chunk->get_next();
    if (!m_head)
        m_tail = nullptr;

    if (status < 0) {
        disconnect(status);
        return;
    }

    start_timer_lag();

    auto now = uv_now(m_tcp.loop);
    auto millis = now - chunk->get_created_at();

    for (std::size_t i = 0; i < chunk->get_num_msgs(); ++i)
        m_session->process_delivered_msg(chunk->get_msg(i), millis);
}

void nplex::connection_s::on_tcp_alloc(uv_buf_t *buf)
{
    buf->base = m_input_buffer.data();
    buf->len = m_input_buffer.size();
}

bool nplex::connection_s::process_proxy_header()
{
    auto &params = static_cast<context_t *>(m_tcp.loop->data)->params();

    auto rc = get_proxy_header_length(m_input_msg);

    // Case: proxy header not present or invalid proxy header
    if (rc < 0)
    {
        if (params.proxy_protocol == nplex::proxy_protocol_e::REQUIRED) {
            disconnect(ERR_PROXY_HEADER);
            return false;
        }

        return true;
    }

    std::size_t len = static_cast<std::size_t>(rc);

    // Case: incomplete proxy header, wait for more data
    if (len == 0)
        return false;

    // Case: proxy header available
    if (params.proxy_protocol == nplex::proxy_protocol_e::NONE) {
        disconnect(ERR_PROXY_HEADER);
        return false;
    }

    // At this point m_addr contains the peer (proxy) ip address
    if (!is_trusted_host(m_addr, params.proxy_trusted_hosts)) {
        disconnect(ERR_PROXY_HEADER);
        return false;
    }

    try
    {
        m_addr = parse_proxy_header(m_input_msg.substr(0, len));
        m_input_msg.erase(0, len);
        m_stats.recv_bytes += len;
        return true;
    }
    catch (const std::runtime_error &e)
    {
        LOG_WARN("Proxy header error from {}: {}", m_addr.str(), e.what());
        disconnect(ERR_PROXY_HEADER);
        return false;
    }
}

void nplex::connection_s::on_tcp_read(ssize_t nread, const uv_buf_t *buf)
{
    if (nread == 0)
        return;

    if (nread == UV_EOF || buf->base == nullptr) {
        disconnect(ERR_CLOSED_BY_PEER);
        return;
    }

    if (nread < 0) {
        disconnect((int) nread);
        return;
    }

    m_input_msg.append(buf->base, static_cast<std::size_t>(nread));

    if (m_params.input_queue_max_bytes && m_input_msg.size() > m_params.input_queue_max_bytes) {
        disconnect(ERR_INPUT_OVERFLOW);
        return;
    }

    if (m_stats.recv_bytes == 0 && !process_proxy_header())
        return; 

    while (true)
    {
        std::size_t consumed = 0;
        const auto bytes_available = m_input_msg.size();

        m_input_batch.clear();

        while (consumed + sizeof(std::uint32_t) <= bytes_available)
        {
            const char *ptr = m_input_msg.data() + consumed;
            std::uint32_t content_len = ntohl_ptr(ptr);
            std::size_t frame_len = content_len + 2 * sizeof(std::uint32_t);

            if ((bytes_available - consumed) < frame_len)
                break;

            auto msg = parse_network_frame(ptr, frame_len);

            if (!msg) {
                disconnect(ERR_MSG_ERROR);
                return;
            }

            m_stats.recv_msgs++;
            m_stats.recv_bytes += frame_len;
            m_input_batch.push_back(msg);
            consumed += frame_len;

            if (m_input_batch.size() >= outgoing_network_frames_t::max_num_msgs)
                break;
        }

        if (consumed == 0)
            break;

        assert(!m_input_batch.empty());
        m_session->process_requests(m_input_batch);
        m_input_batch.clear();

        m_input_msg.erase(0, consumed);
    }
}

void nplex::connection_s::on_tcp_shutdown(int status)
{
    LOG_TRACE("Shutdown connection");

    if (status <= 0)
        disconnect(status);
}

void nplex::connection_s::on_close()
{
    LOG_TRACE("Closing connection");

    // There is no guarantee on timer destruction order
    // In fact, they are destroyed after the session removal

    m_timer_keepalive = nullptr;
    m_timer_lag = nullptr;

    m_session->release();
}

void nplex::connection_s::enable_keepalive()
{
    int rc = 0;
    auto millis = m_params.keepalive_millis;

    if (!millis) {
        remove_timer(m_timer_keepalive);
        return;
    }

    create_timer(m_timer_keepalive);

    if ((rc = uv_timer_start(m_timer_keepalive, cb_keepalive_timeout, millis, millis)) != 0)
        disconnect(rc);
}

void nplex::connection_s::enable_lag_detection()
{
    auto millis = m_params.max_lag_millis;

    if (!millis) {
        remove_timer(m_timer_lag);
        return;
    }

    create_timer(m_timer_lag);
    start_timer_lag();
}

// ==========================================================
// connection_t methods
// ==========================================================

void nplex::connection_t::config(const connection_params_t &params_)
{
    m_params = params_;

    enable_keepalive();
    enable_lag_detection();
}
