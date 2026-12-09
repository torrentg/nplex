#pragma once

#include "common.hpp"
#include "schema.hpp"

namespace nplex {

// Forward declarations
struct user_t;
class session_t;
using user_ptr = std::shared_ptr<user_t>;
using session_ptr = std::shared_ptr<session_t>;

/**
 * Builder to create a SnapshotResponse message.
 * If user is provided, only updates relevant to the user are included.
 */
class snapshot_response_builder_t
{
  public:
    snapshot_response_builder_t();

    void set_snapshot(const snapshot_t &snapshot, const user_ptr &user = nullptr);
    DetachedBuffer finish(std::uint64_t seq, std::uint64_t cid, rev_t crev, rev_t rev0);

  private:
    FlatBufferBuilder m_builder;
    fb::Offset<nplex::msgs::Snapshot> m_snapshot_offset;
};

/**
 * Builder to create a UpdatesPush message.
 * If no user is provided, updates are copied as-is.
 * Only includes updates that are relevant to the user.
 * User updates are always included, even if empty.
 * Append an ending dummy update if it is necessary to signal the end.
 */
struct updates_push_builder_t
{
  public:
    updates_push_builder_t(user_ptr usr = nullptr, std::size_t initial_size = 0);
    updates_push_builder_t(std::size_t initial_size) : updates_push_builder_t(nullptr, initial_size) {}

    std::size_t bytes() const;
    bool empty() const { return m_updates.empty(); }
    bool append(const update_t &update);
    bool append(const msgs::Update *update);
    rev_t initial_rev() const { return m_initial_rev; }
    rev_t last_rev() const { return m_last_rev; }
    DetachedBuffer finish(std::uint64_t seq, std::uint64_t cid, rev_t crev, bool force = false);

  private:
    user_ptr m_user;
    FlatBufferBuilder m_builder;
    std::vector<fb::Offset<msgs::Update>> m_updates;
    rev_t m_initial_rev = 0;
    rev_t m_final_rev = 0;
    rev_t m_last_rev = 0;
};

/**
 * Builder to create a SessionsResponse message.
 */
struct sessions_response_builder_t
{
  public:
    bool append(const session_ptr &session);
    DetachedBuffer finish(std::uint64_t seq, std::uint64_t cid, rev_t crev);

  private:
    FlatBufferBuilder m_builder;
    std::vector<fb::Offset<msgs::Session>> m_sessions;
};

/*
 * Helper functions to create simple messages.
 */
DetachedBuffer create_keepalive_msg(std::uint64_t seq, rev_t crev);
DetachedBuffer create_login_response(std::uint64_t seq, std::size_t cid, msgs::LoginCode code, rev_t rev0 = 0, rev_t crev = 0, const user_ptr &user = nullptr);
DetachedBuffer create_submit_response(std::uint64_t seq, std::size_t cid, rev_t crev, msgs::SubmitCode code, rev_t erev = 0);
DetachedBuffer create_snapshot_response_reject(std::uint64_t seq, std::size_t cid, rev_t crev, rev_t rev0);
DetachedBuffer create_updates_response(std::uint64_t seq, std::size_t cid, rev_t crev, rev_t rev0, bool accepted);
DetachedBuffer create_sessions_push(std::uint64_t seq, std::size_t cid, rev_t crev, const session_ptr &session);
DetachedBuffer create_pong_msg(std::size_t cid, const std::string &payload);

/**
 * Function used to write journal entries.
 * 
 * @param[in] update Update to serialize.
 * 
 * @return DetachedBuffer containing the serialized update.
 */
DetachedBuffer serialize_update(const update_t &update);

/**
 * Function used to write snapshot files.
 * 
 * @param[in] snapshot Snapshot to serialize.
 * 
 * @return DetachedBuffer containing the serialized snapshot.
 */
DetachedBuffer serialize_snapshot(const snapshot_t &snapshot);

} // namespace nplex
