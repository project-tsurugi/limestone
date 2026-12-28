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
#include <remote_recovery/transfer_target.h>

#include <optional>
#include <set>

#include <dblog_scan.h>
#include <internal.h>
#include <locator/locator_format.h>
#include <manifest.h>
#include <remote_recovery/remote_recovery_marker.h>

namespace limestone::internal {

namespace {

/**
 * @brief Returns whether the name is the name of a control file.
 * @param name the file name
 * @return true if the name is the name of a control file
 */
bool is_control_file_name(std::string const& name) {
    return name == manifest::file_name || name == manifest::backup_file_name
           || name == compaction_catalog::get_catalog_filename()
           || name == compaction_catalog::get_catalog_backup_filename()
           || name.rfind(epoch_file_name, 0) == 0;  // the epoch file and the rotated epoch files
}

} // namespace

control_file_selection select_control_files(std::vector<remote_file_entry> const& root_entries) {
    control_file_selection selection{};
    bool manifest_found = false;
    bool catalog_found = false;
    bool epoch_file_found = false;
    for (remote_file_entry const& entry : root_entries) {
        std::string const name = entry.path.string();
        if (name == remote_recovery_marker::file_name) {
            control_file_selection failure{};
            failure.error_message = "the log directory of the source server has the marker file of the remote "
                                    "recovery (" + name + "): the remote recovery into it has not completed";
            return failure;
        }
        if (! is_control_file_name(name)) {
            continue;
        }
        // only the manifest file itself counts: an interrupted migration does not leave only the .back without it
        if (name == manifest::file_name) {
            manifest_found = true;
        }
        // the backup of the catalog also counts: loading the catalog restores it from the backup
        if (name == compaction_catalog::get_catalog_filename()
            || name == compaction_catalog::get_catalog_backup_filename()) {
            catalog_found = true;
        }
        if (name.rfind(epoch_file_name, 0) == 0) {
            epoch_file_found = true;
        }
        selection.control_files.emplace_back(entry);
    }
    if (! manifest_found) {
        control_file_selection failure{};
        failure.error_message = "the log directory of the source server has no manifest file ("
                                + std::string{manifest::file_name} + ")";
        return failure;
    }
    if (! catalog_found) {
        control_file_selection failure{};
        failure.error_message = "the log directory of the source server has neither the compaction catalog ("
                                + compaction_catalog::get_catalog_filename() + ") nor its backup";
        return failure;
    }
    if (! epoch_file_found) {
        control_file_selection failure{};
        failure.error_message = "the log directory of the source server has neither the epoch file nor a rotated "
                                "epoch file";
        return failure;
    }
    selection.ok = true;
    return selection;
}

transfer_targets determine_transfer_targets(std::vector<remote_file_entry> const& root_entries,
                                            compaction_catalog const& catalog) {
    std::set<std::string> compacted_names{};
    for (compacted_file_info const& info : catalog.get_compacted_files()) {
        compacted_names.insert(info.get_file_name());
    }
    std::set<std::string> const& detached_names = catalog.get_detached_pwals();

    transfer_targets targets{};
    std::set<std::string> found_names{};
    for (remote_file_entry const& entry : root_entries) {
        std::string const name = entry.path.string();
        if (is_control_file_name(name) || name == tmp_epoch_file_name || name == remote_recovery_marker::file_name) {
            continue;
        }
        if (compacted_names.find(name) != compacted_names.end()) {
            targets.compacted_files.emplace_back(entry);
        } else if (locator_format::is_locator_file_name(name)) {
            // transfer only the locator files of the compacted WAL files registered in the catalog
            if (compacted_names.find(locator_format::locatee_file_name(name)) == compacted_names.end()) {
                continue;
            }
            targets.locator_files.emplace_back(entry);
        } else if (catalog.is_orphan_compaction_file(name) || detached_names.find(name) != detached_names.end()) {
            continue;
        } else if (dblog_scan::is_wal(entry.path)) {
            // the same test as for the files a normal startup reads. The carry file registered in the catalog also
            // comes here
            targets.wal_files.emplace_back(entry);
        } else {
            targets.unclassified_files.emplace_back(entry);
            continue;
        }
        found_names.insert(name);
        targets.total_size += entry.size;
    }

    std::string missing_name{};
    for (std::string const& compacted_name : compacted_names) {
        std::string const locator_name = locator_format::locator_file_name(compacted_name);
        if (found_names.find(compacted_name) == found_names.end()) {
            missing_name = compacted_name;
        } else if (found_names.find(locator_name) == found_names.end()) {
            missing_name = locator_name;
        }
    }
    std::optional<std::string> const& carry_name = catalog.get_carry_file();
    if (carry_name.has_value() && found_names.find(carry_name.value()) == found_names.end()) {
        missing_name = carry_name.value();
    }
    if (! missing_name.empty()) {
        transfer_targets failure{};
        failure.error_message = "the log directory of the source server does not have the file required by the "
                                "compaction catalog: " + missing_name;
        return failure;
    }
    targets.ok = true;
    return targets;
}

free_space_check_result check_free_space(std::uint64_t available_bytes, std::uint64_t total_size) {
    if (total_size > available_bytes) {
        return {false,
                "not enough free space in the log directory: the files to transfer need "
                        + std::to_string(total_size) + " bytes, but only " + std::to_string(available_bytes)
                        + " bytes are available",
                0};
    }
    return {true, {}, available_bytes - total_size};
}

} // namespace limestone::internal
