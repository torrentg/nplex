#include "context.hpp"
#include "exception.hpp"
#include "storage.hpp"
#include "session.hpp"
#include "config.hpp"
#include "logger.hpp"
#include "tasks.hpp"
#include "user.hpp"
#include "journal_updates_persister.hpp"
#include "filesystem_snapshot_persister.hpp"
#include "croncpp.h"
#include <fmt/core.h>
#include <fmt/ranges.h>
#include <filesystem>
#include <cassert>

#define SNAPSHOT_CRON_TASK (1 << 0)
#define JOURNAL_CRON_TASK  (1 << 1)

// ==========================================================
// Internal (static) functions
// ==========================================================

// Maintenance timeout (in millis) for periodic tasks (1 minute)
static constexpr std::uint64_t MAINTENANCE_TIMEOUT_MS = 1 * 60 * 1000;

static bool is_valid_user(const nplex::user_t &user)
{
    if (!user.params.active)
        return false;

    if (user.password.empty()) {
        LOG_WARN("User {} discarded (no password)", user.name);
        return false;
    }

    int sum = 0;

    for (const auto &perm : user.permissions)
        sum += perm.mode;

    if (sum == 0) {
        LOG_WARN("User {} discarded (no acls)", user.name);
        return false;
    }

    return true;
}

static nplex::context_t::user_map_t create_users_map(const std::vector<nplex::user_t> &users)
{
    using namespace nplex;

    context_t::user_map_t ret;
    std::vector<username_t> valid_users;

    for (const auto &user : users)
    {
        if (!::is_valid_user(user))
            continue;

        if (ret.contains(user.name))
            throw nplex_exception(fmt::format("Duplicate user: {}", user.name));

        ret[user.name] = std::make_shared<user_t>(user);
        valid_users.push_back(user.name);
    }

    if (ret.empty())
        throw nplex_exception("No valid users");

    LOG_INFO("Users: [{}]", fmt::join(valid_users, ", "));

    return ret;
}

static void cb_task_run(uv_work_t *req)
{
    assert(req->data);
    auto task = static_cast<nplex::task_t *>(req->data);

    try {
        task->run();
    }
    catch (const std::exception &e) {
        LOG_ERROR("Error executing task {}: {}", task->name(), e.what());
        task->excpt = std::current_exception();
    }
}

static void cb_task_after(uv_work_t *req, int status)
{
    assert(req->data);
    auto task = static_cast<nplex::task_t *>(req->data);

    assert(req->loop->data);
    auto context = static_cast<nplex::context_t *>(req->loop->data);

    auto duration_us = (uv_hrtime() - task->start_time) / 1000;

    LOG_TRACE("Task {} completed: duration = {} μs", task->name(), duration_us);
    UNUSED(duration_us);

    if (status == UV_ECANCELED) {
        LOG_DEBUG("Task {} cancelled", task->name());
        goto END;
    }

    if (status != 0) {
        LOG_ERROR("Task {} error: {}", task->name(), uv_strerror(status));
        goto ERR;
    }

    if (!task->callback)
        goto END;

    try {
        // task->excpt msg is traced in cb_task_run()
        // task->excpt is managed by the callback
        task->callback(task);
        goto END;
    }
    catch (const std::exception &e) {
        LOG_ERROR("Task {} exception: {}", task->name(), e.what());
        goto ERR;
    }

ERR:
    uv_stop(req->loop);
END:
    context->release_task(task);
    delete task;
}

static void cb_async_stop_loop(uv_async_t *handle)
{
    uv_stop(handle->loop);
}

static void cb_async_updates_result(uv_async_t *handle)
{
    assert(handle->data);
    auto context = static_cast<nplex::context_t *>(handle->data);
    context->on_updates_written_2();
}

static void cb_maintenance_timeout(uv_timer_t *handle)
{
    assert(handle->data);
    auto context = static_cast<nplex::context_t *>(handle->data);

    context->submit_task(
        new nplex::maintenance_task_t(
            context->shared_from_this()
        ),
        {}
    );
}

static void cb_cron_timeout(uv_timer_t *handle)
{
    assert(handle->data);
    auto context = static_cast<nplex::context_t *>(handle->data);
    context->do_cron_tasks();
}

// ==========================================================
// context_t methods
// ==========================================================

nplex::context_t::context_t(uv_loop_t *loop, const config_t &config) : m_loop(loop)
{
    m_users = ::create_users_map(config.users);

    m_params = config.context;
    assert(m_params.max_sessions);
    assert(m_params.snapshot_max_entries);
    assert(m_params.snapshot_max_bytes);
    assert(m_params.cache_max_entries);
    assert(m_params.cache_max_bytes);

    auto path = std::filesystem::current_path();

    m_updates_persister = std::make_shared<journal_updates_persister_t>(path, config.storage);
    m_snapshot_persister = std::make_shared<filesystem_snapshot_persister_t>(path, config.storage);

    m_storage = std::make_shared<storage_t>(config.storage);
    m_storage->set_updates_persister(m_updates_persister);
    m_storage->set_snapshot_persister(m_snapshot_persister);

    m_minimum_rev = m_storage->min_rev();
    m_last_persisted_rev = m_storage->max_rev();
    LOG_INFO("Data range: [r{}, r{}]", m_minimum_rev, m_last_persisted_rev);

    // Set store content
    m_store = m_storage->rebuild_store_at(m_last_persisted_rev);
    m_store.config(config.store);

    // Async handle to stop the loop
    m_async_stop_loop = std::make_unique<uv_async_t>();
    m_async_stop_loop->data = this;
    uv_async_init(m_loop, m_async_stop_loop.get(), cb_async_stop_loop);

    // Async handle to process updates written by storage thread
    m_async_updates_written = std::make_unique<uv_async_t>();
    m_async_updates_written->data = this;
    uv_async_init(m_loop, m_async_updates_written.get(), cb_async_updates_result);

    // Maintenance timer for periodic tasks
    m_maintenance_timer = std::make_unique<uv_timer_t>();
    m_maintenance_timer->data = this;
    uv_timer_init(m_loop, m_maintenance_timer.get());
    uv_timer_start(m_maintenance_timer.get(), cb_maintenance_timeout, MAINTENANCE_TIMEOUT_MS, MAINTENANCE_TIMEOUT_MS);

    // Cron timer for periodic tasks
    m_cron_timer = std::make_unique<uv_timer_t>();
    m_cron_timer->data = this;
    uv_timer_init(m_loop, m_cron_timer.get());
    schedule_next_cron();

    // Start the writer thread
    m_storage->start(
        [this](bool success, const std::span<update_t> &updates) {
            on_updates_written_1(success, updates);
        },
        [this](const std::exception_ptr &ex) {
            try {
                if (ex) std::rethrow_exception(ex);
            } catch (const std::exception &e) {
                LOG_ERROR("Exception in writer thread: {}", e.what());
            }
            stop();
        }
    );
}

nplex::context_t::~context_t()
{
    // Destructor.
    // This method is defined in the compilation unit to avoid incomplete type errors
    // Nothing to do explicitly
}

void nplex::context_t::open()
{
    m_running = true;
}

void nplex::context_t::close()
{
    m_running = false;

    // Closing all sessions
    for (auto &session : m_sessions)
        session->disconnect(ERR_CLOSED_BY_LOCAL);

    // Stopping the journal writing thread
    if (m_storage)
        m_storage->stop();

    // Release libuv resources
    if (m_async_updates_written)
        uv_close(reinterpret_cast<uv_handle_t *>(m_async_updates_written.get()), nullptr);

    if (m_async_stop_loop)
        uv_close(reinterpret_cast<uv_handle_t *>(m_async_stop_loop.get()), nullptr);

    if (m_maintenance_timer)
        uv_close(reinterpret_cast<uv_handle_t *>(m_maintenance_timer.get()), nullptr);

    if (m_cron_timer)
        uv_close(reinterpret_cast<uv_handle_t *>(m_cron_timer.get()), nullptr);
}

void nplex::context_t::stop()
{
    if (m_async_stop_loop)
        uv_async_send(m_async_stop_loop.get());
}

void nplex::context_t::persist(update_t &&upd)
{
    if (!m_running)
        return;

    assert(m_storage);
    m_storage->write_update_async(std::move(upd));
}

void nplex::context_t::submit_task(task_t *task, const task_callback_f &callback)
{
    assert(task);

    if (!m_running) {
        delete task;
        return;
    }

    task->start_time = uv_hrtime();
    task->callback = callback;
    m_num_running_tasks++;

    int rc = 0;
    if ((rc = uv_queue_work(m_loop, &task->work, ::cb_task_run, ::cb_task_after)) != 0)
        throw std::runtime_error(uv_strerror(rc));
}

void nplex::context_t::release_task(task_t *)
{
    assert(m_num_running_tasks);
    m_num_running_tasks--;

    if (!m_running && !m_num_running_tasks)
        uv_stop(m_loop);
}

void nplex::context_t::append_session(uv_stream_t *stream)
{
    assert(stream);

    if (!m_running)
        return;

    // Always accept the connection to avoid pending connections in the kernel backlog
    auto session = std::make_shared<session_t>(shared_from_this(), stream);
    LOG_DEBUG("New connection: {}", session->id());

    m_sessions.insert(session);

    // If max_sessions exceeded, disconnect the newly accepted connection immediately
    if (m_sessions.size() > m_params.max_sessions) {
        LOG_WARN("Incomming connection rejected (max {} clients reached)", m_params.max_sessions);
        session->disconnect(ERR_MAX_CONN);
    }
}

void nplex::context_t::release_session(session_t *session)
{
    if (!session)
        return;

    auto it = m_sessions.find(session);

    if (it == m_sessions.end())
        return;

    if (session->user())
        LOG_INFO("Session closed: {} ({})", session->id(), session->strerror());
    else
        LOG_DEBUG("Connection closed: {} ({})", session->id(), session->strerror());

    if (session->user() && session->user()->num_connections > 0)
        session->user()->num_connections--;

    assert(session->is_closed());
    m_sessions.erase(it);

    if (!m_running && m_sessions.empty())
        uv_stop(m_loop);
}

void nplex::context_t::on_updates_written_1(bool success, const std::span<update_t> &updates)
{
    if (!success) {
        auto min_rev = updates.empty() ? 0 : updates.front().meta->rev;
        auto max_rev = updates.empty() ? 0 : updates.back().meta->rev;
        LOG_ERROR("Unable to write updates r{}-r{} to journal", min_rev, max_rev);
        stop();
        return;
    }

    bool was_empty = false;

    {
        std::lock_guard<std::mutex> lock(m_pending_publish_mutex);

        was_empty = m_pending_publish.empty();

        m_pending_publish.insert(m_pending_publish.end(),
            std::make_move_iterator(updates.begin()),
            std::make_move_iterator(updates.end()));
    }

    if (m_async_updates_written && was_empty)
        uv_async_send(m_async_updates_written.get());
}

void nplex::context_t::on_updates_written_2()
{
    std::vector<update_t> updates;

    {
        std::lock_guard<std::mutex> lock(m_pending_publish_mutex);
        updates.swap(m_pending_publish);
    }

    if (updates.empty())
        return;

    assert(m_last_persisted_rev < updates.front().meta->rev);

    if (m_minimum_rev == 0)
        m_minimum_rev = updates.front().meta->rev;

    m_last_persisted_rev = updates.back().meta->rev;

    publish_updates(updates);
    update_cache(updates);
}

void nplex::context_t::publish_updates(std::span<const update_t> updates)
{
    for (auto &session : m_sessions)
        session->push_updates(updates);
}

void nplex::context_t::publish_session(const session_ptr &session)
{
    if (!session || !session->is_logged())
        return;

    for (auto &s : m_sessions)
        s->push_session(session);
}

nplex::user_ptr nplex::context_t::get_user(const std::string &name) const
{
    auto it = m_users.find(name);

    if (it == m_users.end())
        return nullptr;

    return it->second;
}

std::tuple<nplex::msgs::SubmitCode, nplex::rev_t> nplex::context_t::try_commit(const msgs::SubmitRequest *msg, const user_ptr &user)
{
    if (!m_storage->can_accept_writes())
        return { msgs::SubmitCode::TRY_LATER, 0 };

    update_t update;

    auto rc = m_store.try_commit(user, msg, update);
    if (rc != msgs::SubmitCode::ACCEPTED) {
        LOG_DEBUG("Commit rejected: user={}, urev={}, rc={}", user->name, msg->urev(), EnumNameSubmitCode(rc));
        return { rc, 0 };
    }

    assert(m_store.rev() == update.meta->rev);
    LOG_DEBUG("Commit accepted: rev={}, user={}, tx-type={}", update.meta->rev, update.meta->username, update.meta->tx_type);

    auto erev = update.meta->rev;
    persist(std::move(update));

    check_for_snapshot();

    return { rc, erev };
}

void nplex::context_t::check_for_snapshot()
{
    const auto &stats = m_store.stats();

    if (stats.count < m_params.snapshot_max_entries && stats.bytes < m_params.snapshot_max_bytes)
        return;

    do_snapshot();
}

void nplex::context_t::do_snapshot()
{
    if (m_store.rev() == 0)
        return;

    LOG_INFO("Creating snapshot at r{}", m_store.rev());

    auto snapshot = m_store.snapshot();
    auto task = new save_snapshot_task_t(std::move(snapshot), m_storage);

    submit_task(task);
    m_store.reset_stats();
}

void nplex::context_t::update_cache(std::vector<update_t> &updates)
{
    if (updates.empty())
        return;

    // Append new updates to cache
    assert(m_cache.empty() || m_cache.back().meta->rev + 1 == updates.front().meta->rev);

    for (auto &upd : updates)
    {
        m_cache_bytes += estimate_bytes(upd);
        m_cache.push_back(std::move(upd));
    }

    // Purge old updates if cache limits are exceeded
    while (!m_cache.empty())
    {
        if (m_cache.size() <= m_params.cache_max_entries && m_cache_bytes <= m_params.cache_max_bytes)
            break;

        const auto upd = m_cache.pop();
        auto bytes = estimate_bytes(upd);

        assert(m_cache_bytes >= bytes);
        m_cache_bytes -= bytes;
    }

    assert(!m_cache.empty() || m_cache_bytes == 0);
}

std::span<const nplex::update_t> nplex::context_t::get_cached_updates(rev_t from_rev, std::size_t max_bytes) const
{
    if (m_cache.empty() || from_rev < m_cache.front().meta->rev || from_rev > m_cache.back().meta->rev)
        return {};

    std::size_t pos = from_rev - m_cache.front().meta->rev;
    assert(pos < m_cache.size());

    // We need to return a contiguous span of updates starting at pos, 
    // but cqueue does not guarantee that the internal buffer is contiguous, 
    // so we need to find the largest contiguous range starting at pos

    auto ptr0 = &m_cache[pos];
    auto bytes = estimate_bytes(*ptr0);

    for (std::size_t i = pos + 1; i < m_cache.size(); ++i)
    {
        bytes += estimate_bytes(m_cache[i]);

        if (&m_cache[i] < ptr0 || max_bytes < bytes)
            return std::span<const update_t>{ptr0, i - pos};
    }

    return std::span<const update_t>{ptr0, m_cache.size() - pos};
}

void nplex::context_t::maintenance()
{
    m_updates_persister->maintenance();
    m_snapshot_persister->maintenance();
}

void nplex::context_t::schedule_next_cron()
{
    std::time_t now = std::time(0);
    std::uint64_t next_snapshot_ms = 0;
    std::uint64_t next_journal_ms = 0;
    std::uint64_t next_cron_ms = 0;

    if (!m_params.snapshot_cron.empty()) {
        auto snapshot_cron = cron::make_cron(m_params.snapshot_cron);
        auto snapshot_next = cron::cron_next(snapshot_cron, now);
        next_snapshot_ms = static_cast<std::uint64_t>(std::difftime(snapshot_next, now) * 1000.0);
    }

    if (!m_params.journal_cron.empty()) {
        auto journal_cron = cron::make_cron(m_params.journal_cron);
        auto journal_next = cron::cron_next(journal_cron, now);
        next_journal_ms = static_cast<std::uint64_t>(std::difftime(journal_next, now) * 1000.0);
    }

    m_scheduled_tasks = 0;

    if (next_snapshot_ms && (!next_journal_ms || next_snapshot_ms <= next_journal_ms)) {
        next_cron_ms = next_snapshot_ms;
        m_scheduled_tasks |= SNAPSHOT_CRON_TASK;
    }

    if (next_journal_ms && (!next_snapshot_ms || next_journal_ms <= next_snapshot_ms)) {
        next_cron_ms = next_journal_ms;
        m_scheduled_tasks |= JOURNAL_CRON_TASK;
    }

    if (next_cron_ms)
        uv_timer_start(m_cron_timer.get(), cb_cron_timeout, next_cron_ms, 0);
}

void nplex::context_t::do_cron_tasks()
{
    if (m_scheduled_tasks & SNAPSHOT_CRON_TASK)
        do_snapshot();

    if (m_scheduled_tasks & JOURNAL_CRON_TASK)
        m_updates_persister->rotate();

    schedule_next_cron();
}
