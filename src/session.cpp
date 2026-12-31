#include "session.hpp"
#include "serialization.hpp"
#include "utils.hpp"
#include "user.hpp"
#include "context.hpp"
#include "tasks.hpp"
#include "logger.hpp"
#include <algorithm>
#include <cassert>

// Maximum time (in millis) for a not logged user
static constexpr std::uint64_t DEFAULT_KEEPALIVE = 5000;
// Maximum number of incoming bytes for a not logged user
static constexpr std::size_t DEFAULT_INPUT_MAX_BYTES = 3 * 1024;
// Maximum % occupancy in output queue to restart a sync
static constexpr std::size_t MAX_PCT_OCCUPANCY_OUTPUT_QUEUE = 50;
// Maximum time (in millis) for an update task
static constexpr std::uint64_t UPDATE_TASK_MAX_MILLIS = 250;
// Special value representing an undefined lag
static constexpr std::uint32_t NAN_LAG = UINT32_MAX;
// Maximum number of pending acknowledgements
static constexpr std::size_t MAX_PENDING_ACKS = 2048;

// ==========================================================
// Internal (static) functions
// ==========================================================

static void trace_input_msg(const std::string &session_id, const nplex::msgs::Message *msg)
{
    using namespace nplex::msgs;

    if (msg->content_type() == MsgContent::UPDATES_ACK)
        LOG_TRACE("Received {} from {}", EnumNameMsgContent(msg->content_type()), session_id);
    else
        LOG_DEBUG("Received {} from {}", EnumNameMsgContent(msg->content_type()), session_id);
}

static void trace_output_msg(const std::string &session_id, const DetachedBuffer &buf)
{
    using namespace nplex;
    using namespace nplex::msgs;

    auto bytes = buf.size();

    if (bytes == 0)
        return;

    auto msg = fb::GetRoot<Message>(buf.data());
    auto type = msg->content_type();

    if (type == MsgContent::KEEPALIVE)
        LOG_TRACE("Sent {} to {} ({})", EnumNameMsgContent(type), session_id, bytes_to_string(bytes));
    else
        LOG_DEBUG("Sent {} to {} ({})", EnumNameMsgContent(type), session_id, bytes_to_string(bytes));
}

const char * to_string(const nplex::session_t::status_e &status)
{
    switch (status)
    {
        case nplex::session_t::status_e::INITIALIZING:  return "INITIALIZING";
        case nplex::session_t::status_e::CATCHING_UP:   return "CATCHING_UP";
        case nplex::session_t::status_e::LIVE:          return "LIVE";
        case nplex::session_t::status_e::DISCONNECTED:  return "DISCONNECTED";
        default:                                        return "UNKNOWN";
    }
}

[[nodiscard]]
static std::uint64_t millis() noexcept
{
    static_assert(std::ratio_less_equal_v<std::chrono::steady_clock::period, std::milli>);
    auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

// ==========================================================
// session_t methods
// ==========================================================

nplex::session_t::session_t(const context_ptr &context, uv_stream_t *stream) : m_context{context}, m_con{this, stream}
{
    assert(stream);
    assert(stream->loop);
    assert(stream->loop->data);

    m_id = m_con.addr().str();

    m_con.config({
        .input_queue_max_bytes = DEFAULT_INPUT_MAX_BYTES,
        .keepalive_millis = DEFAULT_KEEPALIVE,
        .max_lag_millis = 0
    });
}

std::uint32_t nplex::session_t::lag() const
{
    // Case: session not yet LIVE
    if (m_status != status_e::LIVE)
        return NAN_LAG;

    // Case: out-of-sync (not enough space in the output queue)
    if (m_last_processed_rev != m_context->last_persisted_rev())
        return NAN_LAG;

    // Case: no pending acks (up-to-date)
    if (m_pending_acks.empty())
        return 0;

    // Case: session is lagging
    return static_cast<std::uint32_t>(::millis() - m_pending_acks.front().millis());
}

void nplex::session_t::release()
{
    assert(is_closed());
    set_status(status_e::DISCONNECTED);
    m_context->release_session(this);
}

void nplex::session_t::disconnect(int rc)
{
    if (is_closed())
        return;

    m_con.disconnect(rc);
}

void nplex::session_t::shutdown(int rc)
{
    if (is_closed())
        return;

    flush_buffered_msgs();

    m_con.shutdown(rc);
}

void nplex::session_t::enqueue_pending_ack()
{
    // Sanity check
    if (m_pending_acks.size() >= MAX_PENDING_ACKS)
    {
        LOG_WARN("Session {} is not acking", m_id);

        while (m_pending_acks.size() >= MAX_PENDING_ACKS)
            m_pending_acks.pop();
    }

    auto urev = m_last_processed_rev;

    assert(m_pending_acks.empty() || m_pending_acks.back().rev() < urev);

    if (urev == 0)
        return;

    m_pending_acks.push({urev, ::millis()});
}

void nplex::session_t::dequeue_pending_ack(rev_t urev)
{
    auto crev = m_context->last_persisted_rev();

    if (crev < urev) {
        disconnect(ERR_OUT_OF_SYNC);
        return;
    }

    while (!m_pending_acks.empty() && m_pending_acks.front().rev() <= urev)
        m_pending_acks.pop();

    m_last_acked_rev = urev;

    // Session becomes LIVE once the update representing the last_persisted_rev at send
    // time is acknowledged. Client side uses the same criterion (crev == urev).
    if (m_status == status_e::CATCHING_UP)
        set_status(status_e::LIVE);
}

void nplex::session_t::handle_max_lag_exceeded()
{
    if (m_status != status_e::LIVE)
        return;

    if (m_params.lag_policy == lag_policy_e::DISCONNECT) {
        disconnect(ERR_MAX_LAG_EXCEEDED);
        return;
    }
}

void nplex::session_t::handle_sync_loss()
{
    LOG_DEBUG("Session {} is out-of-sync (consider to increase the output queue size)", m_id);
}

void nplex::session_t::send(DetachedBuffer &&buf)
{
    if (is_closed())
        return;

    flush_buffered_msgs();

    ::trace_output_msg(m_id, buf);

    m_con.send(std::move(buf));
}

void nplex::session_t::send_buffered_msg(DetachedBuffer &&buf)
{
    if (is_closed())
        return;

    m_buffered_bytes += buf.size();
    m_buffered_msgs.emplace_back(std::move(buf));

    if (m_buffered_msgs.size() >= outgoing_network_frames_t::max_num_msgs)
        flush_buffered_msgs();
}

void nplex::session_t::flush_buffered_msgs()
{
    if (is_closed() || m_buffered_msgs.empty())
        return;

    for (const auto &buf : m_buffered_msgs)
        ::trace_output_msg(m_id, buf);

    m_con.send(m_buffered_msgs);

    m_buffered_msgs.clear();
    m_buffered_bytes = 0;
}

void nplex::session_t::process_delivered_msg([[maybe_unused]] const msgs::Message *msg, [[maybe_unused]] std::uint64_t millis)
{
    if (m_status == status_e::CATCHING_UP || m_status == status_e::LIVE)
        do_sync(m_updates_cid);
}

void nplex::session_t::process_requests(std::span<const msgs::Message *> msgs)
{
    for (const auto *msg : msgs)
        process_request(msg);

    flush_buffered_msgs();
}

void nplex::session_t::process_request(const msgs::Message *msg)
{
    if (is_closed())
        return;

    if (!msg || !msg->content()) {
        disconnect(ERR_MSG_ERROR);
        return;
    }

    trace_input_msg(m_id, msg);

    switch (msg->content_type())
    {
        case msgs::MsgContent::UPDATES_ACK:
            process_updates_ack(msg->content_as_UPDATES_ACK());
            break;

        case msgs::MsgContent::PING_REQUEST:
            process_ping_request(msg->content_as_PING_REQUEST());
            break;

        case msgs::MsgContent::LOGIN_REQUEST:
            process_login_request(msg->content_as_LOGIN_REQUEST());
            break;

        case msgs::MsgContent::SNAPSHOT_REQUEST:
            process_snapshot_request(msg->content_as_SNAPSHOT_REQUEST());
            break;

        case msgs::MsgContent::UPDATES_REQUEST:
            process_updates_request(msg->content_as_UPDATES_REQUEST());
            break;

        case msgs::MsgContent::SESSIONS_REQUEST:
            process_sessions_request(msg->content_as_SESSIONS_REQUEST());
            break;

        case msgs::MsgContent::SUBMIT_REQUEST:
            process_submit_request(msg->content_as_SUBMIT_REQUEST());
            break;

        default:
            disconnect(ERR_MSG_ERROR);
    }
}

void nplex::session_t::process_login_request(const msgs::LoginRequest *req)
{
    if (is_logged()) {
        disconnect(ERR_MSG_UNEXPECTED);
        return;
    }

    if (req->schema() != SCHEMA3_HASH) {
        send(
            create_login_response(
                req->cid(), 
                msgs::LoginCode::UNSUPPORTED_API
            ) 
        );
        shutdown(ERR_UNSUPPORTED_API);
        return;
    }

    if (!req->username() || !req->password()) {
        send(
            create_login_response(
                req->cid(), 
                msgs::LoginCode::INVALID_CREDENTIALS
            ) 
        );
        shutdown(ERR_MSG_ERROR);
        return;
    }

    auto usr = m_context->get_user(req->username()->str());
    if (!usr) {
        send(
            create_login_response(
                req->cid(), 
                msgs::LoginCode::INVALID_CREDENTIALS
            ) 
        );
        shutdown(ERR_USR_NOT_FOUND);
        return;
    }

    if (usr->password != req->password()->str()) {
        send(
            create_login_response(
                req->cid(), 
                msgs::LoginCode::INVALID_CREDENTIALS
            ) 
        );
        shutdown(ERR_USR_INVL_PWD);
        return;
    }

    if (usr->params.max_connections && usr->num_connections >= usr->params.max_connections) {
        send(
            create_login_response(
                req->cid(), 
                msgs::LoginCode::TOO_MANY_CONNECTIONS
            ) 
        );
        shutdown(ERR_USR_MAX_CONN);
        return;
    }

    m_user = usr;
    m_user->num_connections++;
    m_id = fmt::format("{}@{}", m_user->name, m_con.addr().str());
    m_params = m_user->params.session;
    m_con.config({
        .input_queue_max_bytes = m_params.input_queue_max_bytes,
        .keepalive_millis = m_params.keepalive_millis,
        .max_lag_millis = m_params.max_lag_millis
    });

    LOG_INFO("New session: {}", m_id);

    send(
        create_login_response(
            req->cid(), 
            msgs::LoginCode::AUTHORIZED,
            m_context->minimum_rev(),
            m_context->last_persisted_rev(),
            m_user
        ) 
    );

    set_status(status_e::CONNECTED);
}

void nplex::session_t::process_snapshot_request(const msgs::SnapshotRequest *req)
{
    if (!is_logged()) {
        disconnect(ERR_MSG_UNEXPECTED);
        return;
    }

    std::uint64_t cid = req->cid();
    rev_t rev = req->rev();

    if (rev == 0)
        rev = m_context->last_persisted_rev();

    LOG_INFO("{} requested snapshot at r{}", m_id, rev);

    // Case: requested snapshot out of range
    if (rev < m_context->minimum_rev() || rev > m_context->last_persisted_rev())
    {
        send_buffered_msg(
            create_snapshot_response_reject(
                cid,
                m_context->last_persisted_rev(),
                m_context->minimum_rev()
            )
        );

        return;
    }

    // Case: requested current snapshot
    if (rev == m_context->last_persisted_rev() && rev == m_context->store().rev())
    {
        auto snapshot = m_context->store().snapshot(m_user);
        snapshot_response_builder_t builder;
        builder.set_snapshot(snapshot);
        auto buf = builder.finish(cid, m_context->last_persisted_rev(), m_context->minimum_rev());
        send(std::move(buf));
        return;
    }

    // Case: requested snapshot need to be retrieved from storage
    m_context->submit_task(
        new build_snapshot_task_t(
            rev,
            m_user,
            m_context->storage()
        ),
        [self = shared_from_this(), cid](task_t *task) {
            auto result = dynamic_cast<build_snapshot_task_t *>(task);
            self->process_build_snapshot_task_result(cid, result);
        }
    );
}

void nplex::session_t::process_updates_request(const msgs::UpdatesRequest *req)
{
    if (!is_logged()) {
        disconnect(ERR_MSG_UNEXPECTED);
        return;
    }

    std::uint64_t cid = req->cid();
    rev_t rev = req->rev();

    if (rev == 0)
        rev = m_context->last_persisted_rev();

    LOG_DEBUG("{} requested updates from r{}", m_id, rev);

    // Case: requested updates out of range (reject)
    if (rev < m_context->minimum_rev() || rev > m_context->last_persisted_rev())
    {
        send_buffered_msg(
            create_updates_response(
                cid,
                m_context->last_persisted_rev(),
                m_context->minimum_rev(),
                false
            )
        );

        return;
    }

    // Case: request accepted
    m_updates_cid = cid;
    m_last_processed_rev = rev;

    send_buffered_msg(
        create_updates_response(
            cid,
            m_context->last_persisted_rev(),
            m_context->minimum_rev(),
            true
        )
    );

    enqueue_pending_ack();
    set_status(status_e::CATCHING_UP);
    do_sync(m_updates_cid);
}

void nplex::session_t::process_sessions_request(const msgs::SessionsRequest *req)
{
    if (!is_logged()) {
        disconnect(ERR_MSG_UNEXPECTED);
        return;
    }

    rev_t crev = m_context->last_persisted_rev();
    std::uint64_t cid = req->cid();
    sessions_response_builder_t builder;

    // Case: user is not allowed to monitor sessions
    if (!m_user->params.can_monitor)
    {
        m_sessions_cid = 0;
        send_buffered_msg(builder.finish(cid, crev));
        return;
    }

    // Case: user is allowed to monitor sessions
    m_sessions_cid = (req->stream() ? cid : 0);

    for (const auto &session : m_context->sessions())
        builder.append(session);

    send_buffered_msg(builder.finish(cid, crev));
}

void nplex::session_t::process_submit_request(const nplex::msgs::SubmitRequest *req)
{
    if (!is_logged()) {
        disconnect(ERR_MSG_UNEXPECTED);
        return;
    }

    if (m_status != status_e::LIVE) {
        disconnect(ERR_MSG_UNEXPECTED);
        return;
    }

    dequeue_pending_ack(req->urev());

    auto [rc, erev] = m_context->try_commit(req, m_user);

    send_buffered_msg(
        create_submit_response(
            req->cid(), 
            m_context->last_persisted_rev(),
            rc,
            erev
        )
    );
}

void nplex::session_t::process_updates_ack(const nplex::msgs::UpdatesAck *resp)
{
    dequeue_pending_ack(resp->urev());
}

void nplex::session_t::process_ping_request(const nplex::msgs::PingRequest *req)
{
    send_buffered_msg(
        create_ping_response(
            req->cid(), 
            (req->payload() ? req->payload()->str() : "")
        )
    );
}

void nplex::session_t::do_sync(std::size_t cid)
{
    if (is_closed() || !m_updates_cid || cid != m_updates_cid)
        return;

    if (m_status != status_e::CATCHING_UP && m_status != status_e::LIVE)
        return;

    if (m_sync_task_in_progress)
        return;

    auto max_bytes = m_params.output_queue_max_bytes;
    auto cur_bytes = m_con.write_queue_bytes();

    // Do nothing above 50% queue utilization to avoid sending many small messages
    if (max_bytes && (cur_bytes * 100) / max_bytes > MAX_PCT_OCCUPANCY_OUTPUT_QUEUE)
        return;

    max_bytes = (max_bytes > cur_bytes ? max_bytes - cur_bytes : 0);
    rev_t from_rev = m_last_processed_rev + 1;

    if (from_rev > m_context->last_persisted_rev())
        return;

    // First, try to serve updates from the in-memory cache.
    auto updates = m_context->get_cached_updates(from_rev, max_bytes);

    if (!updates.empty()) {
        push_updates(updates);
        return;
    }

    // Fallback: launch async task to read updates from storage
    m_sync_task_in_progress = true;

    m_context->submit_task(
        new read_updates_task_t(
            m_last_processed_rev + 1,
            m_user,
            m_context->storage(),
            m_context->params().msg_max_bytes,
            max_bytes,
            UPDATE_TASK_MAX_MILLIS
        ),
        [self = shared_from_this(), cid = m_updates_cid](task_t *task) {
            auto result = dynamic_cast<read_updates_task_t *>(task);
            self->process_read_updates_task_result(cid, result);
        }
    );
}

const char * nplex::session_t::strerror() const
{
    auto errnum = m_con.error();

    if (errnum < 0)
        return uv_strerror(errnum);

    switch (errnum)
    {
        case ERR_CLOSED_BY_LOCAL:   return "closed by server";
        case ERR_CLOSED_BY_PEER:    return "closed by peer";
        case ERR_LOGIN_TIMEOUT:     return "login timeout";
        case ERR_MSG_ERROR:         return "invalid message";
        case ERR_MSG_UNEXPECTED:    return "unexpected message";
        case ERR_INPUT_OVERFLOW:    return "input buffer exceeded";
        case ERR_USR_NOT_FOUND:     return "user not found";
        case ERR_USR_INVL_PWD:      return "invalid password";
        case ERR_USR_MAX_CONN:      return "maximum usr connections reached";
        case ERR_MAX_CONN:          return "maximum total connections reached";
        case ERR_UNSUPPORTED_API:   return "unsupported API version";
        case ERR_MAX_LAG_EXCEEDED:  return "max lag exceeded";
        case ERR_OUT_OF_SYNC:       return "out of sync";
        case ERR_DATA_RETRIEVAL:    return "data retrieval error";
        case ERR_PROXY_HEADER:      return "invalid proxy header";
        default:                    return "unknown error";
    }
}

void nplex::session_t::send_keepalive()
{
    if (is_closed())
        return;

    if (!is_logged()) {
        disconnect(ERR_LOGIN_TIMEOUT);
        return;
    }

    // Don't send keepalive if there are pending writes in the queue
    if (m_con.write_queue_bytes())
        return;

    // Send keepalive message
    rev_t crev = m_context->last_persisted_rev();
    send(create_keepalive_msg(crev, lag()));
}

void nplex::session_t::process_build_snapshot_task_result(std::size_t cid, build_snapshot_task_t *task)
{
    assert(task);

    if (is_closed())
        return;

    if (task->excpt) {
        disconnect(ERR_DATA_RETRIEVAL);
        return;
    }

    auto buf = task->builder.finish(cid, m_context->last_persisted_rev(), m_context->minimum_rev());

    send_buffered_msg(std::move(buf));
    flush_buffered_msgs();
}

void nplex::session_t::process_read_updates_task_result(std::size_t cid, read_updates_task_t *task)
{
    assert(task);

    m_sync_task_in_progress = false;

    if (is_closed())
        return;

    if (cid != m_updates_cid) {
        do_sync(m_updates_cid);
        return;
    }

    if (task->excpt) {
        disconnect(ERR_DATA_RETRIEVAL);
        return;
    }

    assert(m_status == status_e::LIVE || m_status == status_e::CATCHING_UP);
    assert(m_last_processed_rev == 0 || m_last_processed_rev + 1 == task->rev);

    rev_t crev = m_context->last_persisted_rev();

    for (auto &msg : task->msgs)
    {
        assert(msg.first_rev());
        assert(msg.first_rev() <= msg.last_rev());
        assert(msg.last_rev() <= crev);
        assert(m_last_processed_rev < msg.first_rev());

        m_last_processed_rev = msg.last_rev();

        enqueue_pending_ack();
        auto buf = msg.finish(m_updates_cid, crev);
        send_buffered_msg(std::move(buf));
    }

    flush_buffered_msgs();
    do_sync(m_updates_cid);
}

void nplex::session_t::push_updates(std::span<const update_t> updates)
{
    if (is_closed() || m_updates_cid == 0 || updates.empty())
        return;

    if (m_last_processed_rev + 1 != updates.front().meta->rev)
        return;

    assert(m_status == status_e::LIVE || m_status == status_e::CATCHING_UP);

    auto max_bytes = m_params.output_queue_max_bytes;
    auto cur_bytes = m_con.write_queue_bytes();

    if (max_bytes && cur_bytes >= max_bytes) {
        handle_sync_loss();
        return;
    }

    max_bytes = (max_bytes ? max_bytes - cur_bytes : UINT64_MAX);

    rev_t crev = m_context->last_persisted_rev();
    auto msg_max_bytes = m_context->params().msg_max_bytes;
    std::size_t total_bytes = 0;
    updates_push_builder_t builder(m_user);
    auto it = updates.begin();

    while (it != updates.end())
    {
        if (max_bytes && total_bytes >= max_bytes)
            break;

        for (; it != updates.end(); ++it)
        {
            const auto bytes = builder.bytes();

            if (!builder.empty() && max_bytes && total_bytes + bytes >= max_bytes)
                break;

            if (!builder.empty() && msg_max_bytes && bytes >= msg_max_bytes)
                break;

            m_last_processed_rev = it->meta->rev;

            builder.append(*it);
        }

        total_bytes += builder.bytes();

        if (!builder.empty() || m_status == status_e::CATCHING_UP)
        {
            enqueue_pending_ack();
            auto buf = builder.finish(m_updates_cid, crev);
            send_buffered_msg(std::move(buf));
        }
    }

    flush_buffered_msgs();

    if (m_status == status_e::LIVE && crev != m_last_processed_rev)
        handle_sync_loss();
}

void nplex::session_t::push_session(const session_ptr &session)
{
    if (is_closed() || m_sessions_cid == 0)
        return;

    send(
        create_sessions_push(
            m_sessions_cid,
            m_context->last_persisted_rev(),
            session
        )
    );
}

void nplex::session_t::set_status(status_e status)
{
    if (m_status == status)
        return;

    m_status = status;

    LOG_DEBUG("Session {} changed status to {}", m_id, ::to_string(m_status));

    if (m_status != status_e::INITIALIZING)
        m_context->publish_session(shared_from_this());
}
