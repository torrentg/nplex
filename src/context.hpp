#pragma once

#include "store.hpp"
#include "params.hpp"
#include "utils.hpp"
#include "cqueue.hpp"
#include <uv.h>
#include <map>
#include <set>
#include <vector>
#include <memory>
#include <mutex>
#include <string>

namespace nplex {

// Forward declarations.
struct task_t;
struct user_t;
class session_t;
class storage_t;
struct config_t;
class journal_updates_persister_t;
class filesystem_snapshot_persister_t;
using user_ptr = std::shared_ptr<user_t>;
using storage_ptr = std::shared_ptr<storage_t>;
using session_ptr = std::shared_ptr<session_t>;
using journal_updates_persister_ptr = std::shared_ptr<journal_updates_persister_t>;
using filesystem_snapshot_persister_ptr = std::shared_ptr<filesystem_snapshot_persister_t>;

struct context_t : public std::enable_shared_from_this<context_t>
{
    using user_map_t = std::map<username_t, user_ptr, gto::cstring_compare>;
    using session_set_t = std::set<session_ptr, shared_ptr_compare<session_t>>;
    using task_callback_f = std::function<void(task_t *)>;

    context_t(uv_loop_t *loop, const config_t &config);
    ~context_t();

    rev_t minimum_rev() const { return m_minimum_rev; }
    rev_t last_persisted_rev() const { return m_last_persisted_rev; }
    user_ptr get_user(const std::string &name) const;
    storage_ptr storage() const { return m_storage; }
    const store_t & store() const { return m_store; }
    const context_params_t & params() const { return m_params; }
    const session_set_t & sessions() const { return m_sessions; }
    bool has_active_tasks_or_sessions() const { return (m_num_running_tasks != 0 || !m_sessions.empty()); }
    std::span<const update_t> get_cached_updates(rev_t from_rev, std::size_t max_bytes) const;

    void open();
    void close();
    void persist(update_t &&upd);
    void submit_task(task_t *task, const task_callback_f &callback = {});
    void release_task(task_t *task);
    void publish_session(const session_ptr &session);
    void append_session(uv_stream_t *stream);
    void release_session(session_t *session);
    void on_updates_written_1(bool success, const std::span<update_t> &updates);
    void on_updates_written_2();
    std::tuple<msgs::SubmitCode, rev_t> try_commit(const msgs::SubmitRequest *msg, const user_ptr &user);
    void do_cron_tasks();
    void maintenance();

  private: // members

    uv_loop_t *m_loop;                                      // Reference to the event loop
    storage_ptr m_storage;                                  // Storage functions (journal, snapshots, etc)
    journal_updates_persister_ptr m_updates_persister;      // Persister for updates
    filesystem_snapshot_persister_ptr m_snapshot_persister; // Persister for snapshots
    store_t m_store;                                        // Store object (the key-value map)
    std::vector<update_t> m_pending_publish;                // Updates waiting to be published
    std::mutex m_pending_publish_mutex;                     // Mutex for pending publish updates
    std::unique_ptr<uv_async_t> m_async_updates_written;    // Async handle for updates written notification
    std::unique_ptr<uv_async_t> m_async_stop_loop;          // Async handle to stop the loop
    std::unique_ptr<uv_timer_t> m_maintenance_timer;        // Timer for maintenance tasks
    std::unique_ptr<uv_timer_t> m_cron_timer;               // Timer for cron tasks
    context_params_t m_params;                              // Context parameters (network + snapshot)
    session_set_t m_sessions;                               // Set of current sessions
    user_map_t m_users;                                     // Users in config file (pwd, permissions, etc)
    std::size_t m_num_running_tasks = 0;                    // Number of running tasks
    bool m_running = false;                                 // Event loop is running and nplex is operational
    rev_t m_minimum_rev = 0;                                // Minimum revision available
    rev_t m_last_persisted_rev = 0;                         // Last revision written to storage
    gto::cqueue<update_t> m_cache;                          // Cached updates in revision order
    std::size_t m_cache_bytes = 0;                          // Approximate serialized size of cached updates
    std::size_t m_scheduled_tasks = 0;                      // Scheduled cron tasks (bitmask)

  private: // methods

    void stop();                                            // Stops the event loop
    void publish_updates(std::span<const update_t> updates);// Publishes updates to all sessions
    void update_cache(std::vector<update_t> &updates);      // Update in-memory cache with new commits
    void check_for_snapshot();                              // Checks if a new snapshot is needed
    void schedule_next_cron();                              // Schedules the next cron task
    void do_snapshot();                                     // Creates a new snapshot
};

using context_ptr = std::shared_ptr<context_t>;

} // namespace nplex
