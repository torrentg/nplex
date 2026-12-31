#include "filesystem_snapshot_persister.hpp"
#include "snapshot_catalog.hpp"
#include "exception.hpp"
#include "logger.hpp"
#include "utils.hpp"

#define SNAPSHOT_FILENAME_PREFIX     "snapshot-"
#define SNAPSHOT_FILENAME_EXTENSION  ".dat"
#define SNAPSHOT_FILENAME_PATTERN    SNAPSHOT_FILENAME_PREFIX R"(.*\)" SNAPSHOT_FILENAME_EXTENSION

namespace fs = std::filesystem;

// ==========================================================
// Internal (static) functions
// ==========================================================

namespace {

constexpr nplex::millis_t MIN_CATALOG_UPDATE_INTERVAL = std::chrono::minutes(5);

} // unnamed namespace

// ==========================================================
// filesystem_snapshot_persister_t methods
// ==========================================================

nplex::filesystem_snapshot_persister_t::~filesystem_snapshot_persister_t() {
    // Defined out-of-line because snapshot_file_t is forward-declared
    // in the header and must be a complete type at the destructor definition.
}

nplex::filesystem_snapshot_persister_t::filesystem_snapshot_persister_t(const fs::path &path, const storage_params_t &params) : m_path(path)
{
    std::error_code ec;

    const auto status = fs::status(m_path, ec);

    if (ec || !fs::exists(status) || !fs::is_directory(status))
        throw nplex_exception("snapshots directory does not exist or is not a directory: {}", m_path.string());

    const auto perms = fs::status(m_path, ec).permissions();

    if (ec)
        throw nplex_exception("unable to access snapshots directory: {}", m_path.string());

    if ((perms & fs::perms::owner_read) == fs::perms::none &&
        (perms & fs::perms::group_read) == fs::perms::none &&
        (perms & fs::perms::others_read) == fs::perms::none)
    {
        throw nplex_exception("snapshots directory is not readable: {}", m_path.string());
    }

    m_pattern = params.snapshot_pattern;

    update_catalog();
}

std::pair<nplex::rev_t, nplex::rev_t> nplex::filesystem_snapshot_persister_t::get_snapshots_range()
{
    std::lock_guard lock(m_catalog_mutex);

    if (m_catalog.empty())
        return {0, 0};

    return {m_catalog.begin()->first, m_catalog.rbegin()->first};
}

nplex::rev_t nplex::filesystem_snapshot_persister_t::first_snapshot_in_range_from_catalog(rev_t min_rev, rev_t max_rev)
{
    std::lock_guard lock(m_catalog_mutex);

    auto it = m_catalog.lower_bound(min_rev);

    if (it == m_catalog.end() || it->first > max_rev)
        return 0;

    return it->first;
}

nplex::rev_t nplex::filesystem_snapshot_persister_t::first_snapshot_in_range(rev_t min_rev, rev_t max_rev)
{
    if (min_rev == 0 || max_rev == 0 || min_rev > max_rev)
        return 0;

    auto rev = first_snapshot_in_range_from_catalog(min_rev, max_rev);

    if (rev != 0)
        return rev;

    if (update_catalog())
        return first_snapshot_in_range_from_catalog(min_rev, max_rev);

    return 0;
}

std::tuple<nplex::rev_t, nplex::millis_t, std::string> nplex::filesystem_snapshot_persister_t::read_snapshot(rev_t rev)
{
    auto [srev, sts, sdata] = read_snapshot_from_catalog(rev);

    if (srev != 0)
        return {srev, sts, sdata};

    if (update_catalog())
        return read_snapshot_from_catalog(rev);

    return {0, millis_t{0}, ""};
}

std::tuple<nplex::rev_t, nplex::millis_t, std::string> nplex::filesystem_snapshot_persister_t::read_snapshot_from_catalog(rev_t rev)
{
    std::lock_guard lock(m_catalog_mutex);

    while (!m_catalog.empty())
    {
        auto it = m_catalog.upper_bound(rev);

        if (it == m_catalog.begin())
            break;

        it = std::prev(it);

        try {
            return nplex::read_snapshot(it->second.file_path);
        }
        catch (const std::exception &e) {
            LOG_WARN("Failed to read file {}: {}", it->second.file_path.filename().string(), e.what());
            m_catalog.erase(it);
        }
    }

    return {0, millis_t{0}, ""};
}

void nplex::filesystem_snapshot_persister_t::write_snapshot(rev_t rev, millis_t timestamp, std::string_view data)
{
    if (rev == 0 || data.empty()) {
        LOG_DEBUG("Skipping snapshot: database is empty (rev=0)");
        return;
    }

    std::string resolved_pattern = resolve_pattern(m_pattern, rev);
    std::string filename = SNAPSHOT_FILENAME_PREFIX + resolved_pattern + SNAPSHOT_FILENAME_EXTENSION;

    try {
        nplex::write_snapshot(rev, timestamp, data, m_path / filename);
        update_catalog(true);
    }
    catch (...) {
        LOG_ERROR("Failed to write file {}", filename);
        throw;
    }
}

bool nplex::filesystem_snapshot_persister_t::update_catalog(bool force)
{
    static const std::regex snapshot_filename_regex(SNAPSHOT_FILENAME_PATTERN);

    std::lock_guard lock(m_catalog_mutex);
    auto now = nplex::now();

    // Skip catalog update if it was recently updated
    if (!force && m_last_catalog_update != millis_t::zero() && now < m_last_catalog_update + MIN_CATALOG_UPDATE_INTERVAL)
        return false;

    snapshot_catalog_builder_t builder;

    m_catalog = builder.with_path(m_path, snapshot_filename_regex)
                       .build(m_catalog);

    m_last_catalog_update = now;

    [[maybe_unused]] rev_t min_rev = (m_catalog.empty() ? 0 : m_catalog.begin()->first);
    [[maybe_unused]] rev_t max_rev = (m_catalog.empty() ? 0 : m_catalog.rbegin()->first);

    LOG_DEBUG("Snapshot catalog update complete: range {}-{}, entries={}", min_rev, max_rev, m_catalog.size());

    return true;
}

void nplex::filesystem_snapshot_persister_t::maintenance()
{
    LOG_TRACE("Performing snapshots maintenance");
    update_catalog();
}
