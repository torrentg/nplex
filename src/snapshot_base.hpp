#pragma once

#include "common.hpp"
#include <filesystem>
#include <tuple>

/**
 * @file
 * @brief Base definitions and functions for handling Nplex snapshot files.
 */

#define SNAPSHOT_FILE_MAGIC_BYTES "NPLEXSNP"

namespace nplex {

struct snapshot_file_t
{
    snapshot_file_t() = default;
    snapshot_file_t(const std::filesystem::path &filepath);

    std::filesystem::path file_path;                // File path of the snapshot file.
    std::size_t file_size = 0;                      // Size of the snapshot file in bytes (used to detect file changes).
    std::filesystem::file_time_type last_write;     // Last write time of the snapshot file (used to detect file changes).
    rev_t rev = 0;                                  // Snapshot revision.
    millis_t timestamp = millis_t{0};               // Snapshot timestamp.
};

/**
 * Reads a snapshot file from the specified path.
 * 
 * This function hides the internal details of the snapshot reading process.
 * 
 * @param[in] path The path to the snapshot file.
 * 
 * @return A tuple containing the revision, timestamp, and snapshot data.
 * @exception nplex_exception If reading from the snapshot file fails.
 */
std::tuple<rev_t, millis_t, std::string> read_snapshot(const std::filesystem::path &path);

/**
 * Reads a snapshot file from the given file pointer.
 *
 * @param[in] fp The file pointer to the snapshot file.
 *
 * @return A tuple containing the revision, timestamp, and snapshot data.
 * @exception nplex_exception If reading from the snapshot file fails.
 */
std::tuple<rev_t, millis_t, std::string> read_snapshot(FILE *fp);

/**
 * Writes a snapshot file to the specified path.
 * 
 * This function hides the internal details of the snapshot writing process.
 * 
 * @param[in] rev The revision of the snapshot.
 * @param[in] timestamp The timestamp of the snapshot.
 * @param[in] data The snapshot data to write.
 * @param[in] path The path to the snapshot file.
 * 
 * @exception nplex_exception If writing to the snapshot file fails.
 */
void write_snapshot(rev_t rev, millis_t timestamp, std::string_view data, const std::filesystem::path &path);

/**
 * Writes a snapshot file to the given file pointer.
 *
 * @param[in] rev The revision of the snapshot.
 * @param[in] timestamp The timestamp of the snapshot.
 * @param[in] data The snapshot data to write.
 * @param[in] fp The file pointer to write the snapshot to.
 *
 * @exception nplex_exception If writing to the snapshot file fails.
 */
void write_snapshot(rev_t rev, millis_t timestamp, std::string_view data, FILE *fp);

} // namespace nplex
