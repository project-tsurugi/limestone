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

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <boost/filesystem.hpp>

#include <blob_file_resolver.h>
#include <file_operations.h>
#include <input_file_queue.h>
#include <logdir_file_registry.h>
#include <log_entry/file_write_state.h>
#include <remote_recovery/blob_list_file.h>
#include <remote_recovery/blob_space_budget.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/transfer_target.h>

namespace limestone::internal {

/**
 * @brief The failure of the transfer of the remote recovery.
 */
struct transfer_failure {
    /// The operation that failed ("connect", "list" or "pull").
    std::string operation{};
    /// The file or the directory that the operation was for (the path relative to the log directory of the source
    /// server). Empty if there is none.
    boost::filesystem::path target{};
    /// The cause.
    std::string cause{};
};

/**
 * @brief The transfer of the files in the remote recovery.
 * @details The connection, the listing of the files directly under the log directory and the pulls of the control
 * files run on the calling thread (connect(), list_root_files(), pull_control_files()). The listing of the blob
 * directory and the pulls of the remaining files, which follow them, run on background threads.
 * One listing thread appends the paths of the BLOB files received in the listing to the list file of the BLOB
 * files. The pull threads pull the WAL files and the carry file, the locator files, the compacted WAL files and
 * the BLOB files, in this order. Within a kind, the files are pulled in the given order.
 * If any operation fails, the rest of the transfer is cancelled, and the first failure is recorded (failure()).
 * connect(), list_root_files(), pull_control_files(), start_blob_listing() and start_pulls() must be called from
 * one and the same thread. stop() can be called from any thread, but must not be called concurrently with these
 * five functions. This class guarantees that stop() called from another thread sees the changes these functions
 * made (the caller needs no synchronization for that). The other functions can be called from any thread.
 */
class remote_recovery {
public:
    /// @brief The name of the list file of the BLOB files. It is placed directly under the blob directory.
    static constexpr std::string_view blob_list_file_name = "remote_recovery_blob_list";

    /**
     * @brief Makes the object. It does not start any thread.
     * @param client the client, not connected yet
     * @param log_dir the log directory of the server being started
     * @param ops the file operations. It must outlive this object
     * @param registry the registry of the files in the log directory of the server being started. The files
     *                 directly under the log directory whose pulls succeed are registered in it: the control
     *                 files from the calling thread, and the other files from the pull threads. The BLOB files
     *                 are not registered. It must outlive this object
     */
    remote_recovery(std::unique_ptr<startup_file_transfer_client_base> client, boost::filesystem::path log_dir,
                    file_operations& ops, logdir_file_registry& registry);

    /**
     * @brief Calls stop() if it has not been called yet.
     */
    ~remote_recovery() noexcept;

    remote_recovery(remote_recovery const&) = delete;
    remote_recovery& operator=(remote_recovery const&) = delete;
    remote_recovery(remote_recovery&&) = delete;
    remote_recovery& operator=(remote_recovery&&) = delete;

    /**
     * @brief Connects to the source server.
     * @throws limestone_exception if the connection fails. The failure is recorded
     */
    void connect();

    /**
     * @brief Lists the files directly under the log directory of the source server. It blocks until it completes.
     * @details It must be called after connect().
     * @return the listing (the files under the subdirectories are not included)
     * @throws limestone_exception if the listing fails. The failure is recorded, and the transfer is cancelled
     */
    [[nodiscard]] std::vector<remote_file_entry> list_root_files();

    /**
     * @brief Pulls the control files one by one in the given order. It blocks until it completes.
     * @details It must be called after connect().
     * @param control_files the control files
     * @throws limestone_exception if any of the pulls fails. The failure is recorded, and the transfer is
     * cancelled. The remaining files are not pulled
     */
    void pull_control_files(std::vector<remote_file_entry> const& control_files);

    /**
     * @brief Creates the list file of the BLOB files, and starts listing the blob directory on the listing thread.
     * @details It can be called only once, after connect(). The blob directory must already exist.
     * @throws limestone_io_exception if the list file of the BLOB files cannot be created
     */
    void start_blob_listing();

    /**
     * @brief Decides the capacity available for the BLOB files, and starts the pulls on the pull threads.
     * @details It can be called only once, after start_blob_listing(). If there is no WAL file and no carry file,
     * it closes the input queue. If there is no compacted WAL file, it makes the state written.
     * @param targets the files to transfer
     * @param blob_capacity the capacity available for the BLOB files, in bytes
     * @throws limestone_exception if the total size of the BLOB files received so far exceeds the capacity. The
     * transfer is cancelled
     */
    void start_pulls(transfer_targets const& targets, std::uint64_t blob_capacity);

    /**
     * @brief Stops the background threads and waits for them to end.
     * @details If the whole transfer has completed successfully, it only waits for the threads to end and does
     * nothing else. Otherwise, it cancels the rest of the transfer and then waits. The second and later calls do
     * nothing.
     */
    void stop();

    /**
     * @brief Waits until all the background threads have ended.
     * @details It must be called after start_pulls().
     * @return true if the whole transfer has completed successfully, false if it has failed or been cancelled
     */
    [[nodiscard]] bool wait_until_finished();

    /**
     * @brief Disconnects from the source server.
     * @details It must be called after the whole transfer has completed successfully (after wait_until_finished()
     * returned true). If it is called before that, it writes a FATAL log and aborts.
     * @throws limestone_exception if the disconnection fails
     */
    void disconnect();

    /**
     * @brief Closes the list file of the BLOB files. It does not remove the file.
     * @details It must be called after the whole transfer has completed successfully (after wait_until_finished()
     * returned true). If it is called before that, it writes a FATAL log and aborts. The second and later calls
     * do nothing.
     */
    void close_blob_list_file();

    /**
     * @brief Waits until the pulls of all the locator files succeed.
     * @details It must be called after start_pulls(). It returns at once if there is no locator file to transfer.
     * @return true if all of them have succeeded, false if the transfer is cancelled before that
     */
    [[nodiscard]] bool wait_for_locator_files();

    /**
     * @brief Waits until the pulls of all the compacted WAL files succeed.
     * @details It must be called after start_pulls(). It returns at once if there is no compacted WAL file to
     * transfer.
     * @return true if all of them have succeeded, false if the transfer is cancelled before that
     */
    [[nodiscard]] bool wait_for_compacted_files();

    /**
     * @brief Returns whether the transfer has been cancelled.
     * @return true if the transfer has been cancelled by a failure, or by stop() before the completion
     */
    [[nodiscard]] bool cancelled() const;

    /**
     * @brief Returns the first failure.
     * @details Only the first failure is recorded. A cancellation by stop() before the completion is not a failure.
     * @return the first failure. std::nullopt if no operation has failed
     */
    [[nodiscard]] std::optional<transfer_failure> failure() const;

    /**
     * @brief Returns the input queue that receives the WAL files and the carry file whose pulls have succeeded.
     * @details The queue is closed when the pulls of all the WAL files and the carry file to transfer have
     * succeeded, and is aborted when the transfer is cancelled.
     * @return the input queue. It can be used only while this object is alive
     */
    [[nodiscard]] input_file_queue& wal_file_queue() noexcept;

    /**
     * @brief Returns the state of the compacted WAL files.
     * @details The initial value is writing. It becomes written when the pulls of all the compacted WAL files to
     * transfer have succeeded, and failed when the transfer is cancelled.
     * @return the state
     */
    [[nodiscard]] std::shared_ptr<std::atomic<file_write_state>> compacted_file_state() const noexcept;

private:
    /// The kind of a file to pull
    enum class file_kind : std::uint8_t {
        wal,
        locator,
        compacted,
        blob,
    };

    /// One file to pull
    struct pull_item {
        /// The path relative to the log directory of the source server. The destination has the same relative path
        boost::filesystem::path path{};
        file_kind kind{};
    };

    std::unique_ptr<startup_file_transfer_client_base> client_;
    boost::filesystem::path log_dir_;
    file_operations& ops_;
    logdir_file_registry& registry_;
    blob_file_resolver blob_file_resolver_;
    blob_space_budget blob_space_budget_{};
    input_file_queue wal_file_queue_{};
    /// The state of the compacted WAL files. It is atomic because the pull threads write it and the threads that
    /// read cursors read it. It is shared with the cursors, and held by shared_ptr so that the cursors can read it
    /// even if this object is destroyed first
    std::shared_ptr<std::atomic<file_write_state>> compacted_file_state_;
    /// Created by start_blob_listing() and destroyed by close_blob_list_file(). It does not change in between
    std::unique_ptr<blob_list_file> blob_list_file_{};

    mutable std::mutex mutex_{};
    std::condition_variable thread_finished_{};
    /// Notified when the pull of a locator file or a compacted WAL file succeeds, and when the transfer is cancelled
    std::condition_variable pull_progressed_{};
    /// The files waiting to be pulled, other than the BLOB files
    std::deque<pull_item> pull_queue_{};
    /// The number of the WAL files and the carry file whose pulls have not succeeded yet
    std::size_t remaining_wal_files_{};
    /// The number of the locator files whose pulls have not succeeded yet
    std::size_t remaining_locator_files_{};
    /// The number of the compacted WAL files whose pulls have not succeeded yet
    std::size_t remaining_compacted_files_{};
    /// The number of the background threads that are running
    std::size_t running_threads_{};
    bool pulls_started_{};
    /// The transfer has been cancelled (by a failure, or by stop() before the completion)
    bool cancelled_{};
    /// connect() has succeeded
    bool connected_{};
    /// The first failure
    std::optional<transfer_failure> failure_{};
    /// The cause for which the callback of the listing aborted the listing. Empty if it has not aborted it
    std::string listing_callback_error_{};
    bool stopped_{};

    std::thread listing_thread_{};
    std::vector<std::thread> pull_threads_{};

    /**
     * @brief The body of the listing thread. It lets no exception out, and turns a failure into the cancellation
     * of the transfer.
     */
    void run_listing_thread() noexcept;

    /**
     * @brief The body of a pull thread. It lets no exception out, and turns a failure into the cancellation of
     * the transfer.
     */
    void run_pull_thread() noexcept;

    /**
     * @brief Receives the whole listing of the blob directory of the source server, and appends the paths of the
     * BLOB files to the list file of the BLOB files.
     * @details It returns no result and changes the state of this object. The sizes of the received BLOB files are
     * added to the total (blob_space_budget_). When the listing completes successfully, it puts the list file of
     * the BLOB files into the state where no more paths are appended (finish). On a failure, it cancels the
     * transfer.
     * It blocks until the listing ends (succeeds or fails). It must be called on the listing thread.
     */
    void list_blob_files();

    /**
     * @brief Receives one chunk of the listing. It adds the sizes of the BLOB files to the total, and appends
     * their paths to the list file of the BLOB files. The entries that are not BLOB files are skipped. It does not
     * throw.
     * @param entries one chunk of the listing
     * @return true to continue the listing. false if the transfer has been cancelled, the capacity is exceeded, or
     * the append fails
     */
    [[nodiscard]] bool append_blob_entries(std::vector<remote_file_entry> const& entries);

    /**
     * @brief Takes the files one by one and pulls them, until no file is left or the transfer is cancelled.
     * @details It returns no result and changes the state of this object. Each time a pull succeeds, it reflects
     * the success in the input queue and the state of the compacted WAL files. If a pull fails, it cancels the
     * transfer.
     * It blocks until no file is left or the transfer is cancelled. It must be called on a pull thread.
     */
    void pull_files();

    /**
     * @brief Takes the next file to pull. If the queue of the files other than the BLOB files is empty, it takes
     * one from the list file of the BLOB files, and may wait for an append.
     * @return the next file. std::nullopt if no file is left or the transfer has been cancelled
     */
    [[nodiscard]] std::optional<pull_item> take_next_item();

    /**
     * @brief Reflects the success of a pull in the input queue and the state of the compacted WAL files.
     *        If the file is not a BLOB file, it is also registered in the registry of the files in the log
     *        directory.
     * @param item the file whose pull has succeeded
     */
    void apply_pull_success(pull_item const& item);

    /**
     * @brief Makes the state of the compacted WAL files written if it is writing.
     */
    void mark_compacted_files_written();

    /**
     * @brief Cancels the transfer as a failure. It does nothing if the transfer has already been cancelled.
     * @param failure the failure. It is recorded only if it is the first one
     */
    void cancel_as_failure(transfer_failure failure);

    /**
     * @brief Cancels the rest of the transfer: aborts the input queue, makes the state failed, aborts the list
     * file of the BLOB files, and disconnects if connected. Only the one that set cancelled_ calls it, once. It
     * must be called without holding mutex_.
     */
    void cancel_transfers();

    /**
     * @brief Called at the end of a background thread. It decrements the number of the running threads and wakes
     * up those waiting for it.
     */
    void finish_thread();
};

} // namespace limestone::internal
