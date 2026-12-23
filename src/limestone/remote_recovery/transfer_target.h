/*
 * Copyright 2026-2026 Project Tsurugi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <compaction_catalog.h>
#include <remote_recovery/startup_file_transfer_client_base.h>

namespace limestone::internal {

/**
 * @brief The control files selected from the listing directly under the log directory of the source server.
 */
struct control_file_selection {
    bool ok{false};                                   ///< The result of the selection.
    std::string error_message{};                      ///< The reason of the failure. Empty if ok.
    std::vector<remote_file_entry> control_files{};   ///< The control files, in the order of the listing.
};

/**
 * @brief Selects the control files from the listing directly under the log directory.
 * @details The control files are the manifest file and its backup, the compaction catalog and its backup, the epoch
 * file, and the rotated epoch files. Only the files in the listing are selected.
 * The selection fails in the following cases: the listing has the marker file; the listing has no manifest file
 * (including the case that it has only the backup); the listing has neither the compaction catalog nor its backup;
 * the listing has neither the epoch file nor a rotated epoch file.
 * @param root_entries the listing directly under the log directory of the source server
 * @return the result of the selection
 */
[[nodiscard]] control_file_selection select_control_files(std::vector<remote_file_entry> const& root_entries);

/**
 * @brief The files to transfer, determined from the listing directly under the log directory.
 * @details The control files are not included (they have been transferred before the files to transfer are
 * determined). The BLOB files are not included either (they are under the blob directory and do not appear in the
 * listing directly under the log directory).
 */
struct transfer_targets {
    bool ok{false};                                     ///< The result of the determination.
    std::string error_message{};                        ///< The reason of the failure. Empty if ok.
    /// The WAL files and the carry file, in the order of the listing.
    std::vector<remote_file_entry> wal_files{};
    std::vector<remote_file_entry> locator_files{};     ///< The locator files of the compacted WAL files.
    std::vector<remote_file_entry> compacted_files{};   ///< The compacted WAL files.
    /// The total size of wal_files, locator_files and compacted_files.
    std::uint64_t total_size{};
    /// The files whose names match none of the kinds. They are not transferred.
    std::vector<remote_file_entry> unclassified_files{};
};

/**
 * @brief Determines the files to transfer from the listing directly under the log directory and the compaction
 * catalog.
 * @details The files to transfer are the WAL files that a normal startup reads (including the carry file), and the
 * compacted WAL files registered in the catalog and their locator files. The control files and the BLOB files are
 * not included in the result. The detached WAL files, the output of a compaction not registered in the catalog, and
 * the locator files not belonging to a registered compacted WAL file are not transferred.
 * The determination fails if the listing lacks any of the compacted WAL files registered in the catalog, their
 * locator files, or the carry file registered in the catalog.
 * @param root_entries the listing directly under the log directory of the source server
 * @param catalog the compaction catalog transferred from the source server
 * @return the result of the determination
 */
[[nodiscard]] transfer_targets determine_transfer_targets(std::vector<remote_file_entry> const& root_entries,
                                                          compaction_catalog const& catalog);

/**
 * @brief The result of the check of the free space in the log directory.
 */
struct free_space_check_result {
    bool ok{false};                  ///< The result of the check.
    std::string error_message{};     ///< The reason of the failure. Empty if ok.
    std::uint64_t blob_capacity{};   ///< The capacity available for the BLOB files, in bytes.
};

/**
 * @brief Checks that the files to transfer directly under the log directory fit in the free space.
 * @param available_bytes the free space in the log directory of the server to start
 * @param total_size the total size of the files to transfer directly under the log directory
 * @return the result of the check. If they fit, it has the free space minus the total size as the capacity available
 * for the BLOB files
 */
[[nodiscard]] free_space_check_result check_free_space(std::uint64_t available_bytes, std::uint64_t total_size);

} // namespace limestone::internal
