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
#include <remote_recovery/remote_recovery.h>

#include <exception>
#include <utility>

#include <pthread.h>

#include <limestone_exception_helper.h>

namespace limestone::internal {

remote_recovery::remote_recovery(std::unique_ptr<startup_file_transfer_client_base> client,
                                 boost::filesystem::path log_dir, file_operations& ops,
                                 logdir_file_registry& registry)
    : client_(std::move(client)),
      log_dir_(std::move(log_dir)),
      ops_(ops),
      registry_(registry),
      blob_file_resolver_(log_dir_),
      compacted_file_state_(std::make_shared<std::atomic<file_write_state>>(file_write_state::writing)) {}

remote_recovery::~remote_recovery() noexcept {
    try {
        stop();
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "Failed to stop the remote recovery: " << e.what();
    } catch (...) {
        LOG_LP(ERROR) << "Failed to stop the remote recovery: unknown exception";
    }
}

void remote_recovery::connect() {
    startup_file_transfer_client_base::operation_result const result = client_->connect();
    if (! result.success) {
        cancel_as_failure({"connect", {}, result.error_message});
        LOG_AND_THROW_EXCEPTION("Failed to connect to the source server: " + result.error_message);
    }
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        connected_ = true;
    }
}

std::vector<remote_file_entry> remote_recovery::list_root_files() {
    boost::filesystem::path const root_dir{"."};
    std::vector<remote_file_entry> received{};
    startup_file_transfer_client_base::entries_callback_type const callback =
            [&received](std::vector<remote_file_entry> const& entries) {
                received.insert(received.end(), entries.begin(), entries.end());
                return true;
            };
    startup_file_transfer_client_base::operation_result const result =
            client_->list_files(root_dir, false, callback);
    if (! result.success) {
        cancel_as_failure({"list", root_dir, result.error_message});
        LOG_AND_THROW_EXCEPTION("Failed to list the log directory of the source server: " + result.error_message);
    }
    return received;
}

void remote_recovery::pull_control_files(std::vector<remote_file_entry> const& control_files) {
    for (remote_file_entry const& entry : control_files) {
        startup_file_transfer_client_base::operation_result const result = client_->pull(entry.path, entry.path);
        if (! result.success) {
            cancel_as_failure({"pull", entry.path, result.error_message});
            LOG_AND_THROW_EXCEPTION("Failed to pull " + entry.path.string() + ": " + result.error_message);
        }
        registry_.add(log_dir_ / entry.path);
    }
}

void remote_recovery::start_blob_listing() {
    if (blob_list_file_) {
        LOG_LP(FATAL) << "start_blob_listing() is called twice";
    }
    boost::filesystem::path const list_path =
            blob_file_resolver_.get_blob_root() / std::string(blob_list_file_name);
    blob_list_file_ = std::make_unique<blob_list_file>(list_path, ops_);

    // create the thread and increment the number together inside the lock. Even if the thread ends at once, it
    // decrements the number only after the increment
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        listing_thread_ = std::thread(&remote_recovery::run_listing_thread, this);
        ++running_threads_;
    }
}

void remote_recovery::start_pulls(transfer_targets const& targets, std::uint64_t blob_capacity) {
    if (! blob_list_file_) {
        LOG_LP(FATAL) << "start_pulls() is called before start_blob_listing()";
    }
    // check the second call before anything else. If it were checked later, the check of the second call of
    // set_capacity() would write the FATAL log first
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        if (pulls_started_) {
            LOG_LP(FATAL) << "start_pulls() is called twice";
        }
        pulls_started_ = true;
    }
    if (! blob_space_budget_.set_capacity(blob_capacity)) {
        std::string const cause = "the total size of the BLOB files (" + std::to_string(blob_space_budget_.total_size())
                + " bytes) exceeds the capacity available for them (" + std::to_string(blob_capacity) + " bytes)";
        cancel_as_failure({"list", blob_file_resolver_.get_blob_root().filename(), cause});
        LOG_AND_THROW_EXCEPTION("Failed to list the blob directory of the source server: " + cause);
    }

    bool no_wal_files = false;
    bool no_compacted_files = false;
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        for (remote_file_entry const& entry : targets.wal_files) {
            pull_queue_.push_back({entry.path, file_kind::wal});
        }
        for (remote_file_entry const& entry : targets.locator_files) {
            pull_queue_.push_back({entry.path, file_kind::locator});
        }
        for (remote_file_entry const& entry : targets.compacted_files) {
            pull_queue_.push_back({entry.path, file_kind::compacted});
        }
        remaining_wal_files_ = targets.wal_files.size();
        remaining_locator_files_ = targets.locator_files.size();
        remaining_compacted_files_ = targets.compacted_files.size();
        no_wal_files = remaining_wal_files_ == 0;
        no_compacted_files = remaining_compacted_files_ == 0;
    }
    if (no_wal_files) {
        // no file will enter the queue, so do not keep the reader waiting
        wal_file_queue_.close();
    }
    if (no_compacted_files) {
        mark_compacted_files_written();
    }

    std::size_t const thread_count = client_->max_concurrent_pulls();
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        for (std::size_t i = 0; i < thread_count; ++i) {
            pull_threads_.emplace_back(&remote_recovery::run_pull_thread, this);
            ++running_threads_;
        }
    }
}

void remote_recovery::stop() {
    // stop() may run on a thread other than the one that runs connect(), list_root_files(), pull_control_files(),
    // start_blob_listing() and start_pulls(). It sees the changes these functions made because stop() takes
    // mutex_ first, and each of these functions takes and releases mutex_ after its writes outside the lock.
    // Keep this when changing these functions
    //
    // the cancellation (which includes the disconnection) is done after releasing mutex_. So whether to cancel is
    // decided inside the lock and carried out in a local variable
    bool cancel = false;
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        if (stopped_) {
            return;
        }
        stopped_ = true;
        if (! connected_) {
            // not connected, so no thread has been started and there is nothing to stop
            return;
        }
        // a pull thread ends without a cancellation only when it has read the list file of the BLOB files to
        // the end, so the whole transfer has completed successfully if this condition holds
        bool const completed = pulls_started_ && running_threads_ == 0 && ! cancelled_;
        if (! completed && ! cancelled_) {
            cancelled_ = true;
            cancel = true;
        }
    }
    if (cancel) {
        cancel_transfers();
    }

    if (listing_thread_.joinable()) {
        listing_thread_.join();
    }
    for (std::thread& thread : pull_threads_) {
        thread.join();
    }
    pull_threads_.clear();
}

bool remote_recovery::wait_until_finished() {
    std::unique_lock<std::mutex> lock(mutex_);
    thread_finished_.wait(lock, [this] { return running_threads_ == 0; });
    return ! cancelled_;
}

void remote_recovery::disconnect() {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        // disconnecting in the middle of the transfer would make the pulls in progress fail, and the failure would
        // be recorded as a failure of the transfer
        bool const completed = pulls_started_ && running_threads_ == 0 && ! cancelled_;
        if (! completed) {
            LOG_LP(FATAL) << "disconnect() is called before the transfer completes";
        }
    }
    startup_file_transfer_client_base::operation_result const result = client_->disconnect();
    if (! result.success) {
        LOG_AND_THROW_EXCEPTION("Failed to disconnect from the source server: " + result.error_message);
    }
}

void remote_recovery::close_blob_list_file() {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        // the list file is read by the pull threads and by the cancellation of the transfer. Neither of them
        // runs after the transfer has completed successfully
        bool const completed = pulls_started_ && running_threads_ == 0 && ! cancelled_;
        if (! completed) {
            LOG_LP(FATAL) << "close_blob_list_file() is called before the transfer completes";
        }
    }
    blob_list_file_.reset();
}

bool remote_recovery::wait_for_locator_files() {
    std::unique_lock<std::mutex> lock(mutex_);
    pull_progressed_.wait(lock, [this] { return remaining_locator_files_ == 0 || cancelled_; });
    return remaining_locator_files_ == 0;
}

bool remote_recovery::wait_for_compacted_files() {
    std::unique_lock<std::mutex> lock(mutex_);
    pull_progressed_.wait(lock, [this] { return remaining_compacted_files_ == 0 || cancelled_; });
    return remaining_compacted_files_ == 0;
}

bool remote_recovery::cancelled() const {
    std::scoped_lock<std::mutex> const lock(mutex_);
    return cancelled_;
}

std::optional<transfer_failure> remote_recovery::failure() const {
    std::scoped_lock<std::mutex> const lock(mutex_);
    return failure_;
}

input_file_queue& remote_recovery::wal_file_queue() noexcept {
    return wal_file_queue_;
}

std::shared_ptr<std::atomic<file_write_state>> remote_recovery::compacted_file_state() const noexcept {
    return compacted_file_state_;
}

void remote_recovery::run_listing_thread() noexcept {
    pthread_setname_np(pthread_self(), "lstone_rr_list");
    // let no exception out of the thread. A failure is told to the other threads and the readers as the
    // cancellation of the transfer
    try {
        list_blob_files();
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "The listing of the BLOB files failed: " << e.what();
        cancel_as_failure({"list", blob_file_resolver_.get_blob_root().filename(), e.what()});
    } catch (...) {
        LOG_LP(ERROR) << "The listing of the BLOB files failed: unknown exception";
        cancel_as_failure({"list", blob_file_resolver_.get_blob_root().filename(), "unknown exception"});
    }
    finish_thread();
}

void remote_recovery::run_pull_thread() noexcept {
    pthread_setname_np(pthread_self(), "lstone_rr_pull");
    // let no exception out of the thread. A failure is told to the other threads and the readers as the
    // cancellation of the transfer
    try {
        pull_files();
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "The pull of the files failed: " << e.what();
        cancel_as_failure({"pull", {}, e.what()});
    } catch (...) {
        LOG_LP(ERROR) << "The pull of the files failed: unknown exception";
        cancel_as_failure({"pull", {}, "unknown exception"});
    }
    finish_thread();
}

void remote_recovery::list_blob_files() {
    boost::filesystem::path const blob_dir = blob_file_resolver_.get_blob_root().filename();
    startup_file_transfer_client_base::entries_callback_type const callback =
            [this](std::vector<remote_file_entry> const& entries) { return append_blob_entries(entries); };
    startup_file_transfer_client_base::operation_result const result = client_->list_files(blob_dir, true, callback);
    if (! result.success) {
        LOG_LP(ERROR) << "Failed to list the blob directory of the source server: " << result.error_message;
        // if the callback aborted the listing by returning false, use the cause that the callback left.
        // list_files() tells only that the listing was aborted
        std::string cause = result.error_message;
        {
            std::scoped_lock<std::mutex> const lock(mutex_);
            if (! listing_callback_error_.empty()) {
                cause = listing_callback_error_;
            }
        }
        cancel_as_failure({"list", blob_dir, cause});
        return;
    }
    blob_list_file_->finish();
}

bool remote_recovery::append_blob_entries(std::vector<remote_file_entry> const& entries) {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        if (cancelled_) {
            return false;
        }
    }
    // the callback must not throw, so catch here. Returning false makes list_files() return a failure, and the
    // listing thread cancels the transfer
    try {
        std::vector<boost::filesystem::path> paths{};
        for (remote_file_entry const& entry : entries) {
            if (! blob_file_resolver_.is_blob_file(entry.path)) {
                continue;
            }
            if (! blob_space_budget_.add(entry.size)) {
                std::string const cause = "the total size of the BLOB files ("
                        + std::to_string(blob_space_budget_.total_size())
                        + " bytes) exceeds the capacity available for them";
                LOG_LP(ERROR) << "Failed to process the listing of the BLOB files: " << cause;
                std::scoped_lock<std::mutex> const lock(mutex_);
                listing_callback_error_ = cause;
                return false;
            }
            paths.emplace_back(entry.path);
        }
        blob_list_file_->append(paths);
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "Failed to process the listing of the BLOB files: " << e.what();
        std::scoped_lock<std::mutex> const lock(mutex_);
        listing_callback_error_ = e.what();
        return false;
    } catch (...) {
        LOG_LP(ERROR) << "Failed to process the listing of the BLOB files: unknown exception";
        std::scoped_lock<std::mutex> const lock(mutex_);
        listing_callback_error_ = "unknown exception";
        return false;
    }
    return true;
}

void remote_recovery::pull_files() {
    while (true) {
        std::optional<pull_item> const item = take_next_item();
        if (! item) {
            return;
        }
        startup_file_transfer_client_base::operation_result const result = client_->pull(item->path, item->path);
        if (! result.success) {
            LOG_LP(ERROR) << "Failed to pull " << item->path.string() << ": " << result.error_message;
            cancel_as_failure({"pull", item->path, result.error_message});
            return;
        }
        apply_pull_success(*item);
    }
}

std::optional<remote_recovery::pull_item> remote_recovery::take_next_item() {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        if (cancelled_) {
            return std::nullopt;
        }
        if (! pull_queue_.empty()) {
            pull_item item = std::move(pull_queue_.front());
            pull_queue_.pop_front();
            return item;
        }
    }
    // the BLOB files are taken after the queue in memory becomes empty. Wait outside the lock (it may wait until
    // the listing appends a path)
    blob_list_file::next_result next = blob_list_file_->next();
    if (next.status != blob_list_file::next_status::entry) {
        return std::nullopt;
    }
    return pull_item{std::move(next.path), file_kind::blob};
}

void remote_recovery::apply_pull_success(pull_item const& item) {
    if (item.kind != file_kind::blob) {
        // register before reflecting in the input queue and the state, so that the file is already registered
        // when the reader of the arrived file starts
        registry_.add(log_dir_ / item.path);
    }
    if (item.kind == file_kind::wal) {
        // push to the queue only after the pull has succeeded, so the reader never reads a file being
        // transferred
        wal_file_queue_.push(log_dir_ / item.path);
        bool all_pulled = false;
        {
            std::scoped_lock<std::mutex> const lock(mutex_);
            --remaining_wal_files_;
            all_pulled = remaining_wal_files_ == 0;
        }
        if (all_pulled) {
            // every thread finishes its push before it decrements the number, so no push comes after this
            wal_file_queue_.close();
        }
        return;
    }
    if (item.kind == file_kind::locator) {
        {
            std::scoped_lock<std::mutex> const lock(mutex_);
            --remaining_locator_files_;
        }
        pull_progressed_.notify_all();
        return;
    }
    if (item.kind == file_kind::compacted) {
        bool all_pulled = false;
        {
            std::scoped_lock<std::mutex> const lock(mutex_);
            --remaining_compacted_files_;
            all_pulled = remaining_compacted_files_ == 0;
        }
        if (all_pulled) {
            mark_compacted_files_written();
        }
        pull_progressed_.notify_all();
    }
}

void remote_recovery::mark_compacted_files_written() {
    // do not change it if it is failed (the transfer was cancelled earlier)
    file_write_state expected = file_write_state::writing;
    compacted_file_state_->compare_exchange_strong(expected, file_write_state::written);
}

void remote_recovery::cancel_as_failure(transfer_failure failure) {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        if (cancelled_) {
            // the first failure or stop() has already cancelled the transfer. The disconnection makes the
            // operations in progress fail one after another, so the second and later failures come here
            return;
        }
        cancelled_ = true;
        // only the first failure is recorded
        failure_ = std::move(failure);
    }
    cancel_transfers();
}

void remote_recovery::cancel_transfers() {
    // wake up all the waiting threads and the readers
    pull_progressed_.notify_all();
    wal_file_queue_.abort();
    compacted_file_state_->store(file_write_state::failed);
    if (blob_list_file_) {
        blob_list_file_->abort();
    }
    // disconnect after releasing mutex_. The disconnection may take time, and the other threads must not be kept
    // from taking mutex_ during it. So whether it is connected is read inside the lock beforehand
    bool connected = false;
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        connected = connected_;
    }
    if (! connected) {
        return;
    }
    // the pull() and list_files() calls in progress return as failures when disconnected
    startup_file_transfer_client_base::operation_result const result = client_->disconnect();
    if (! result.success) {
        LOG_LP(ERROR) << "Failed to disconnect from the source server: " << result.error_message;
    }
}

void remote_recovery::finish_thread() {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        --running_threads_;
    }
    thread_finished_.notify_all();
}

} // namespace limestone::internal
