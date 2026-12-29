#include "serialization.hpp"
#include "user.hpp"
#include "utils.hpp"
#include "store.hpp"
#include "session.hpp"
#include "exception.hpp"
#include <cassert>

using namespace nplex::msgs;
using namespace flatbuffers;

// ==========================================================
// Internal (static) functions
// ==========================================================

static constexpr std::size_t DEFAULT_BYTES_SNAPSHOT = 256 * 1024;
static constexpr std::size_t MIN_INITIAL_BYTES_UPDATES = 4 * 1024;
static constexpr std::size_t MAX_INITIAL_BYTES_UPDATES = 16 * 1024 * 1024;

static SessionStatus convert(nplex::session_t::status_e status)
{
    switch (status)
    {
        case nplex::session_t::status_e::INITIALIZING:
            assert(false);
            [[fallthrough]];
        case nplex::session_t::status_e::CONNECTED:
            return SessionStatus::CONNECTED;
        case nplex::session_t::status_e::CATCHING_UP:
            return SessionStatus::CATCHING_UP;
        case nplex::session_t::status_e::LIVE:
            return SessionStatus::LIVE;
        case nplex::session_t::status_e::DISCONNECTED:
            return SessionStatus::DISCONNECTED;
    }

    assert(false);
    return SessionStatus::CONNECTED;
}

[[nodiscard]]
static std::vector<nplex::update_t> get_updates(const nplex::snapshot_t &snapshot, const nplex::user_ptr &user = nullptr)
{
    using namespace nplex;

    std::map<rev_t, update_t> updates;

    for (const auto &[key, stored_value] : snapshot.data)
    {
        if (user && !user->is_authorized(CRUD_READ, key))
            continue;

        auto rev = stored_value->rev();
        auto it = updates.find(rev);

        if (it == updates.end())
        {
            auto [it_new, inserted] = updates.emplace(rev, update_t{
                .meta = stored_value->meta(), 
                .upserts = {}, 
                .deletes = {}
            });

            it = it_new;
        }

        auto &upserts = it->second.upserts;
        upserts.push_back({key, stored_value->value()});
    }

    std::vector<update_t> result;
    result.reserve(updates.size());

    for (auto &[rev, update] : updates)
        result.push_back(std::move(update));

    return result;
}

[[nodiscard]] 
static fb::Offset<nplex::msgs::Update> serialize_update(fb::FlatBufferBuilder &builder, const nplex::update_t &update, const nplex::user_ptr &user = nullptr)
{
    std::vector<Offset<KeyValue>> upserts;
    std::vector<Offset<String>> deletes;

    for (const auto &[key, value] : update.upserts)
    {
        if (user && !user->is_authorized(CRUD_READ, key))
            continue;

        auto kv = CreateKeyValue(
            builder, 
            builder.CreateString(key),
            builder.CreateVector(
                reinterpret_cast<const std::uint8_t *>(value.c_str()), 
                value.size()
            )
        );

        upserts.push_back(kv);
    }

    for (const auto &key : update.deletes)
    {
        if (user && !user->is_authorized(CRUD_READ, key))
            continue;

        deletes.push_back(builder.CreateString(key));
    }

    if (user && upserts.empty() && deletes.empty())
        return 0;

    assert(update.meta);

    return CreateUpdate(
        builder,
        update.meta->rev,
        builder.CreateString(update.meta->username),
        static_cast<std::uint64_t>(update.meta->timestamp.count()),
        update.meta->tx_type,
        (upserts.empty() ? 0 : builder.CreateVector(upserts)),
        (deletes.empty() ? 0 : builder.CreateVector(deletes))
    );
}

[[nodiscard]]
static fb::Offset<nplex::msgs::Update> serialize_update(fb::FlatBufferBuilder &builder, const nplex::msgs::Update *update, const nplex::user_ptr &user = nullptr)
{
    std::vector<Offset<KeyValue>> upserts;
    std::vector<Offset<String>> deletes;

    if (update->upserts())
    {
        for (const auto kv : *update->upserts())
        {
            if (!kv || !kv->key() || !kv->value())
                continue;

            if (user && !user->is_authorized(CRUD_READ, kv->key()->c_str()))
                continue;

            auto offset = CreateKeyValue(
                builder, 
                builder.CreateString(kv->key()),
                builder.CreateVector(kv->value()->data(), kv->value()->size())
            );

            upserts.push_back(offset);
        }
    }

    if (update->deletes())
    {
        for (const auto key : *update->deletes())
        {
            if (!key)
                continue;

            if (user && !user->is_authorized(CRUD_READ, key->c_str()))
                continue;

            auto offset = builder.CreateString(key);

            deletes.push_back(offset);
        }
    }

    if (user && upserts.empty() && deletes.empty())
        return 0;

    return CreateUpdate(
        builder,
        update->rev(),
        builder.CreateString(update->username()),
        update->timestamp(),
        update->tx_type(),
        (upserts.empty() ? 0 : builder.CreateVector(upserts)),
        (deletes.empty() ? 0 : builder.CreateVector(deletes))
    );
}

[[nodiscard]] 
static fb::Offset<nplex::msgs::Update> serialize_update(fb::FlatBufferBuilder &builder, const nplex::update_view_t &update)
{
    std::vector<Offset<KeyValue>> upserts;
    std::vector<Offset<String>> deletes;

    upserts.reserve(update.upserts.size());
    deletes.reserve(update.deletes.size());

    for (const auto &[key, value] : update.upserts)
    {
        auto kv = CreateKeyValue(
            builder, 
            builder.CreateString(key),
            builder.CreateVector(
                reinterpret_cast<const std::uint8_t *>(value.data()), 
                value.size()
            )
        );

        upserts.push_back(kv);
    }

    for (const auto &key : update.deletes)
    {
        deletes.push_back(builder.CreateString(key));
    }

    return CreateUpdate(
        builder,
        update.rev,
        builder.CreateString(update.username),
        static_cast<std::uint64_t>(update.timestamp.count()),
        update.tx_type,
        (upserts.empty() ? 0 : builder.CreateVector(upserts)),
        (deletes.empty() ? 0 : builder.CreateVector(deletes))
    );
}

[[nodiscard]]
static fb::Offset<nplex::msgs::Snapshot> serialize_snapshot(fb::FlatBufferBuilder &builder, const nplex::snapshot_t &snapshot, const nplex::user_ptr &user = nullptr)
{
    std::vector<fb::Offset<Update>> upserts;

    auto updates = get_updates(snapshot, user);

    for (const auto &update : updates) {
        auto offset = ::serialize_update(builder, update, user);
        upserts.push_back(offset);
    }

    return CreateSnapshot(
        builder, 
        static_cast<std::uint64_t>(snapshot.rev), 
        static_cast<std::uint64_t>(snapshot.timestamp.count()), 
        builder.CreateVector(upserts)
    );
}

// ==========================================================
// nplex functions
// ==========================================================

DetachedBuffer nplex::create_login_response(std::size_t cid, LoginCode code, rev_t rev0, rev_t crev, const user_ptr &user)
{
    FlatBufferBuilder builder(1024);
    std::vector<Offset<Acl>> permissions;

    if (user) {
        for (const auto &acl : user->permissions) {
            auto pattern = builder.CreateString(acl.pattern);
            permissions.push_back(CreateAcl(builder, pattern, acl.mode));
        }
    }

    auto msg = CreateMessage(builder, 
        MsgContent::LOGIN_RESPONSE, 
        CreateLoginResponse(builder, 
            cid, 
            code,
            rev0,
            crev,
            (user ? user->params.can_force : false),
            (user ? user->params.can_monitor : false),
            (user ? user->params.session.keepalive_millis : 0),
            (user ? builder.CreateVector(permissions) : 0)
        ).Union()
    );

    builder.Finish(msg);
    assert(builder.GetSize() < 1024);
    return builder.Release();
}

fb::DetachedBuffer nplex::create_updates_response(std::size_t cid, rev_t crev, rev_t rev0, bool accepted)
{
    FlatBufferBuilder builder(128);

    auto msg = CreateMessage(builder, 
        MsgContent::UPDATES_RESPONSE,
        CreateUpdatesResponse(builder, 
            cid,
            crev,
            rev0,
            accepted
        ).Union()
    );

    builder.Finish(msg);
    assert(builder.GetSize() < 128);
    return builder.Release();
}

fb::DetachedBuffer nplex::create_sessions_push(std::size_t cid, rev_t crev, const session_ptr &session)
{
    assert(session->user());

    FlatBufferBuilder builder(512);

    auto off = CreateSession(
        builder,
        builder.CreateString(session->user()->name),
        builder.CreateString(session->addr().str()),
        static_cast<std::uint64_t>(session->connected_at().count()),
        convert(session->status())
    );

    auto msg = CreateMessage(builder, 
        MsgContent::SESSIONS_PUSH,
        CreateSessionsPush(builder, 
            cid,
            crev,
            off
        ).Union()
    );

    builder.Finish(msg);
    return builder.Release();
}

fb::DetachedBuffer nplex::create_keepalive_msg(rev_t crev, std::uint32_t lag)
{
    FlatBufferBuilder builder(128);

    auto msg = CreateMessage(builder,
        MsgContent::KEEPALIVE,
        CreateKeepAlive(builder,
            crev,
            lag
        ).Union()
    );

    builder.Finish(msg);
    assert(builder.GetSize() < 128);
    return builder.Release();
}

fb::DetachedBuffer nplex::create_ping_response(std::size_t cid, const std::string &payload)
{
    FlatBufferBuilder builder(128 + payload.size());

    auto msg = CreateMessage(builder, 
        MsgContent::PING_RESPONSE,
        CreatePingResponse(builder,
            cid, 
            builder.CreateString(payload)
        ).Union()
    );

    builder.Finish(msg);
    return builder.Release();
}

fb::DetachedBuffer nplex::create_submit_response(std::size_t cid, rev_t crev, SubmitCode code, rev_t erev)
{
    FlatBufferBuilder builder(128);

    auto msg = CreateMessage(builder, 
        MsgContent::SUBMIT_RESPONSE,
        CreateSubmitResponse(builder,
            cid, 
            crev,
            code,
            erev
        ).Union()
    );

    builder.Finish(msg);
    assert(builder.GetSize() < 128);
    return builder.Release();
}

fb::DetachedBuffer nplex::create_snapshot_response_reject(std::size_t cid, rev_t crev, rev_t rev0)
{
    FlatBufferBuilder builder(128);

    auto msg = CreateMessage(builder, 
        MsgContent::SNAPSHOT_RESPONSE,
        CreateSnapshotResponse(builder,
            cid, 
            crev,
            rev0,
            false,
            0
        ).Union()
    );

    builder.Finish(msg);
    return builder.Release();
}

fb::DetachedBuffer nplex::serialize_update(const update_t &update)
{
    FlatBufferBuilder builder;

    auto msg = ::serialize_update(builder, update);

    builder.Finish(msg);
    return builder.Release();
}

fb::DetachedBuffer nplex::serialize_update(const update_view_t &update)
{
    FlatBufferBuilder builder;

    auto msg = ::serialize_update(builder, update);

    builder.Finish(msg);
    return builder.Release();
}

fb::DetachedBuffer nplex::serialize_snapshot(const snapshot_t &snapshot)
{
    FlatBufferBuilder builder(DEFAULT_BYTES_SNAPSHOT);

    auto msg = ::serialize_snapshot(builder, snapshot);

    builder.Finish(msg);
    return builder.Release();
}

// ==========================================================
// snapshot_builder_t methods
// ==========================================================

nplex::snapshot_builder_t::snapshot_builder_t(std::size_t initial_size)
{
    auto size = std::clamp<std::size_t>(initial_size, MIN_INITIAL_BYTES_UPDATES, MAX_INITIAL_BYTES_UPDATES);
    m_builder = FlatBufferBuilder(size);
}

bool nplex::snapshot_builder_t::append(const update_t &update)
{
    auto off = ::serialize_update(m_builder, update, nullptr);

    if (off.IsNull())
        return false;

    m_updates.push_back(off);

    return true;
}

bool nplex::snapshot_builder_t::append(const update_view_t &update)
{
    auto off = ::serialize_update(m_builder, update);

    if (off.IsNull())
        return false;

    m_updates.push_back(off);

    return true;
}

fb::DetachedBuffer nplex::snapshot_builder_t::finish(rev_t rev, millis_t timestamp)
{
    auto msg = CreateSnapshot(m_builder, 
        static_cast<std::uint64_t>(rev),
        static_cast<std::uint64_t>(timestamp.count()),
        (m_updates.empty() ? 0 : m_builder.CreateVector(m_updates))
    );

    m_builder.Finish(msg);
    auto buf = m_builder.Release();

    m_builder.Clear();
    m_updates.clear();

    return buf;
}

// ==========================================================
// snapshot_response_builder_t methods
// ==========================================================

nplex::snapshot_response_builder_t::snapshot_response_builder_t() : m_builder(DEFAULT_BYTES_SNAPSHOT)
{
    // Nothing to do
}

void nplex::snapshot_response_builder_t::set_snapshot(const snapshot_t &snapshot, const user_ptr &user)
{
    std::vector<fb::Offset<msgs::Update>> upserts;

    auto updates = get_updates(snapshot, user);

    for (const auto &update : updates) {
        auto offset = ::serialize_update(m_builder, update, user);
        upserts.push_back(offset);
    }

    m_snapshot_offset = msgs::CreateSnapshot(
        m_builder, 
        static_cast<std::uint64_t>(snapshot.rev), 
        static_cast<std::uint64_t>(snapshot.timestamp.count()), 
        m_builder.CreateVector(upserts)
    );
}

DetachedBuffer nplex::snapshot_response_builder_t::finish(std::uint64_t cid, rev_t crev, rev_t rev0)
{
    auto msg = CreateMessage(m_builder, 
        MsgContent::SNAPSHOT_RESPONSE,
        CreateSnapshotResponse(m_builder,
            cid, 
            crev,
            rev0,
            true,
            m_snapshot_offset
        ).Union()
    );

    m_builder.Finish(msg);
    auto buf = m_builder.Release();

    m_snapshot_offset = 0;
    m_builder.Clear();

    return buf;
}

// ==========================================================
// updates_push_builder_t methods
// ==========================================================

nplex::updates_push_builder_t::updates_push_builder_t(user_ptr usr, std::size_t initial_size) : m_user(std::move(usr))
{
    auto size = std::clamp<std::size_t>(initial_size, MIN_INITIAL_BYTES_UPDATES, MAX_INITIAL_BYTES_UPDATES);
    m_builder = FlatBufferBuilder(size);
}

// Try to aproximate the final size (in bytes) of the UpdatesPush message
std::size_t nplex::updates_push_builder_t::bytes() const
{
    std::size_t ret = 0;

    // Append the size of the current updates
    ret += m_builder.GetSize();

    // Append the updates array itself + length (to be done at finish)
    ret += m_updates.size() * sizeof(fb::Offset<msgs::Update>) + 4;

    // Others (cid, rev, msg_type, offsets, vtables, padding)
    ret += 64;

    return ret;
}

bool nplex::updates_push_builder_t::append(const update_t &update)
{
    assert(update.meta);
    rev_t rev = update.meta->rev;
    assert(m_last_rev < rev);

    // User commits are always notified, even when empty
    const auto &user = ((m_user && update.meta->username != m_user->name) ? m_user: nullptr);

    auto off = ::serialize_update(m_builder, update, user);

    if (m_first_rev == 0) m_first_rev = rev;
    m_last_rev = rev;

    if (off.IsNull())
        return false;

    m_updates.push_back(off);

    return true;
}

bool nplex::updates_push_builder_t::append(const msgs::Update *update)
{
    assert(update);
    rev_t rev = update->rev();
    assert(m_last_rev < rev);

    // User commits are always notified, even when empty
    const auto &user = ((m_user && update->username()->string_view() != m_user->name.view()) ? m_user : nullptr);

    auto off = ::serialize_update(m_builder, update, user);

    if (m_first_rev == 0) m_first_rev = rev;
    m_last_rev = rev;

    if (off.IsNull())
        return false;

    m_updates.push_back(off);

    return true;
}

fb::DetachedBuffer nplex::updates_push_builder_t::finish(std::uint64_t cid, rev_t crev)
{
    assert(m_last_rev <= crev);

    if (!m_last_rev)
        throw nplex_exception("UpdatesPush with urev=0");

    // Create the message
    auto msg = CreateMessage(m_builder, 
        MsgContent::UPDATES_PUSH,
        CreateUpdatesPush(m_builder, 
            cid,
            crev,
            m_last_rev,
            (m_updates.empty() ? 0 : m_builder.CreateVector(m_updates))
        ).Union()
    );

    m_builder.Finish(msg);
    auto buf = m_builder.Release();

    m_builder.Clear();
    m_updates.clear();
    m_first_rev = 0;
    m_last_rev = 0;

    return buf;
}

// ==========================================================
// sessions_response_builder_t methods
// ==========================================================

bool nplex::sessions_response_builder_t::append(const session_ptr &session)
{
    if (!session || !session->is_logged())
        return false;

    auto off = CreateSession(
        m_builder,
        m_builder.CreateString(session->user()->name),
        m_builder.CreateString(session->addr().str()),
        static_cast<std::uint64_t>(session->connected_at().count()),
        convert(session->status())
    );

    if (off.IsNull())
        return false;

    m_sessions.push_back(off);

    return true;
}

fb::DetachedBuffer nplex::sessions_response_builder_t::finish(std::uint64_t cid, rev_t crev)
{
    auto msg = CreateMessage(m_builder, 
        MsgContent::SESSIONS_RESPONSE,
        CreateSessionsResponse(m_builder, 
            cid,
            crev,
            (m_sessions.empty() ? 0 : m_builder.CreateVector(m_sessions))
        ).Union()
    );

    m_builder.Finish(msg);
    auto buf = m_builder.Release();

    m_builder.Clear();
    m_sessions.clear();

    return buf;
}
