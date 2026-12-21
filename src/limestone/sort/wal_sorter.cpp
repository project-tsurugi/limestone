/*
 * Copyright 2022-2026 Project Tsurugi.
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
#include "sort/wal_sorter.h"

#include <chrono>
#include <utility>

#include <glog/logging.h>

#include <limestone/logging.h>

#include "log_entry/log_entry_format.h"
#include "log_entry/log_entry_view.h"
#include "logging_helper.h"

namespace limestone::internal {

using limestone::api::epoch_id_type;
using limestone::api::log_entry;

namespace format = log_entry_format;

wal_sorter::wal_sorter(dblog_scan& scan, const sort_settings& settings, boost::filesystem::path work_dir_parent)
    : scan_(&scan), settings_(settings), work_dir_parent_(std::move(work_dir_parent)) {
    if (settings.threads < 1) {
        LOG_LP(FATAL) << "the number of threads " << settings.threads << " must be at least 1";
    }
}

wal_scan_result wal_sorter::scan(epoch_id_type boundary_epoch, beyond_boundary_handling handling,
                                 const owned_entry_callback& on_normal_with_blob) {
    input_file_queue queue;
    scan_->push_files_to(queue);
    queue.close();
    return scan(queue, boundary_epoch, handling, on_normal_with_blob);
}

wal_scan_result wal_sorter::scan(input_file_queue& queue, epoch_id_type boundary_epoch,
                                 beyond_boundary_handling handling, const owned_entry_callback& on_normal_with_blob) {
    if (directory_) {
        LOG_LP(FATAL) << "scan() is called twice";
    }
    const auto begin = std::chrono::steady_clock::now();
    directory_ = std::make_unique<sorting_directory>(work_dir_parent_);
    for (int i = 0; i < settings_.threads; ++i) {
        workers_.push_back(std::make_unique<sort_worker>(*directory_, settings_.arena_size_bytes));
    }

    // the hook and add_entry refer to this only during the scan; the hook is unset once the scan returns (also on
    // failure)
    scan_->set_thread_num(settings_.threads);
    scan_->set_thread_end_hook([this](int worker) { workers_[static_cast<std::size_t>(worker)]->finish(); });
    const dblog_scan::add_entry_func_t add = [this, &on_normal_with_blob](const log_entry& entry, int worker) {
        add_entry(entry, worker, on_normal_with_blob);
    };
    epoch_id_type max_appeared_epoch{};
    try {
        max_appeared_epoch = handling == beyond_boundary_handling::skip
                                     ? scan_->scan_pwal_files_for_compaction(queue, boundary_epoch, add)
                                     : scan_->scan_pwal_files_throws(queue, boundary_epoch, add);
    } catch (...) {
        scan_->set_thread_end_hook({});
        throw;
    }
    scan_->set_thread_end_hook({});

    for (const auto& worker : workers_) {
        const auto& files = worker->sorted_files();
        sorted_files_.insert(sorted_files_.end(), files.begin(), files.end());
    }
    workers_.clear();  // frees the arenas of the workers here (merge() and the rest need only sorted_files_)
    scanned_ = true;
    const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count();
    LOG_LP(INFO) << "sort scan finished: " << elapsed_ms << " ms, threads " << settings_.threads << ", arena "
                 << settings_.arena_size_bytes << " bytes, " << sorted_files_.size() << " sorted files";
    wal_scan_result result;
    result.max_appeared_epoch = max_appeared_epoch;
    result.boundary_epoch = boundary_epoch;
    result.max_blob_id = scan_->get_max_blob_id();
    result.deletions = deletions_;
    return result;
}

void wal_sorter::merge(const std::optional<sorted_file_merger::compacted_wal_input>& compacted,
                       const entry_callback& output) {
    if (! scanned_) {
        LOG_LP(FATAL) << "merge() is called without a successful scan()";
    }
    if (merged_) {
        LOG_LP(FATAL) << "merge() is called twice";
    }
    merged_ = true;
    const auto begin = std::chrono::steady_clock::now();
    sorted_file_merger merger(*directory_, settings_.merge_fanin);
    merger.merge(std::move(sorted_files_), compacted, deletions_, output);
    directory_->remove();
    const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count();
    LOG_LP(INFO) << "sort merge finished: " << elapsed_ms << " ms";
}

void wal_sorter::add_entry(const log_entry& entry, int worker, const owned_entry_callback& on_normal_with_blob) {
    const log_entry_view view = entry.view();
    switch (view.type()) {
    case format::entry_type::normal_with_blob: {
        if (on_normal_with_blob) {
            on_normal_with_blob(entry);
        }
        workers_[static_cast<std::size_t>(worker)]->add(view);
        return;
    }
    case format::entry_type::normal_entry:
    case format::entry_type::remove_entry:
        workers_[static_cast<std::size_t>(worker)]->add(view);
        return;
    case format::entry_type::clear_storage:
    case format::entry_type::remove_storage: {  // remove_storage is treated the same as clear_storage
        const auto write_version = view.write_version();
        {
            const std::scoped_lock<std::mutex> lock(deletions_mutex_);
            const auto [it, inserted] = deletions_.try_emplace(view.storage(), write_version);
            if (! inserted && it->second < write_version) {
                it->second = write_version;
            }
        }
        return;
    }
    case format::entry_type::add_storage:
        return;  // ignored
    case format::entry_type::this_id_is_not_used:
    case format::entry_type::marker_begin:
    case format::entry_type::marker_end:
    case format::entry_type::marker_durable:
    case format::entry_type::marker_invalidated_begin:
        break;
    }
    LOG_LP(FATAL) << "unexpected entry type " << view.type();
}

}  // namespace limestone::internal
