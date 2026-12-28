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
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <boost/filesystem.hpp>

#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_client_factory.h>

namespace limestone::testing {

/**
 * @brief The settings of the injection into local_copy_startup_file_transfer_client and the record of the pulls.
 *
 * It is shared by the test and the clients. It must outlive the clients.
 * Every function can be called from multiple threads in parallel.
 * The settings can be made both before and after a client is created. A path is given as the same string
 * as the one passed to the operation.
 */
class local_copy_transfer_control {
public:
    /// @brief Makes connect() fail.
    void fail_connect(std::string message);

    /// @brief Makes list_files() for remote_dir fail.
    void fail_list_files(boost::filesystem::path const& remote_dir, std::string message);

    /// @brief Holds list_files() for remote_dir before listing until release_list_files().
    void hold_list_files(boost::filesystem::path const& remote_dir);

    /// @brief Lets the list_files() held by hold_list_files() proceed.
    void release_list_files(boost::filesystem::path const& remote_dir);

    /// @brief Makes pull() for remote_path fail. The file is not copied.
    void fail_pull(boost::filesystem::path const& remote_path, std::string message);

    /// @brief Makes pull() for remote_path wait for delay before copying.
    void delay_pull(boost::filesystem::path const& remote_path, std::chrono::milliseconds delay);

    /// @brief Holds pull() for remote_path before copying until release_pull().
    void hold_pull(boost::filesystem::path const& remote_path);

    /// @brief Lets the pull() held by hold_pull() proceed.
    void release_pull(boost::filesystem::path const& remote_path);

    /**
     * @brief Waits for pull() for remote_path to start.
     *
     * It has started when it has got a slot of the concurrency and entered the injected behavior
     * (the delay and the hold).
     *
     * @return true if it has started by the timeout.
     */
    [[nodiscard]] bool wait_for_pull_start(
        boost::filesystem::path const& remote_path, std::chrono::milliseconds timeout);

    /// @brief Sets the value that max_concurrent_pulls() returns. The default is 4. It must be 1 or more.
    void set_max_concurrent_pulls(std::size_t count);

    /// @brief Sets the maximum number of the entries that list_files() passes to the callback at a time.
    ///        The default is 2. It must be 1 or more.
    void set_list_chunk_size(std::size_t count);

    /// @brief Returns the remote_path of the pull() calls that succeeded, in the order of completion.
    [[nodiscard]] std::vector<boost::filesystem::path> completed_pulls() const;

    // The functions below are called by local_copy_startup_file_transfer_client.

    /// @brief Returns the message of the failure injected into connect(); std::nullopt if not injected.
    [[nodiscard]] std::optional<std::string> connect_failure() const;

    /**
     * @brief Performs the injected behavior that list_files() does before listing (the hold and the failure).
     * @param remote_dir The target of list_files().
     * @param disconnected Flag that becomes true when the client is disconnected. The wait is aborted when it
     *        becomes true.
     * @return The message if list_files() must fail; std::nullopt if it may list.
     */
    [[nodiscard]] std::optional<std::string> enter_list_files(
        boost::filesystem::path const& remote_dir, std::atomic_bool const& disconnected);

    /**
     * @brief Performs the injected behavior that pull() does before copying (the record of the start, the
     *        delay, the hold and the failure).
     * @param remote_path The target of pull().
     * @param disconnected Flag that becomes true when the client is disconnected. The waits are aborted
     *        when it becomes true.
     * @return The message if pull() must fail; std::nullopt if it may copy.
     */
    [[nodiscard]] std::optional<std::string> enter_pull(
        boost::filesystem::path const& remote_path, std::atomic_bool const& disconnected);

    /// @brief Records a pull() that succeeded.
    void record_completed_pull(boost::filesystem::path const& remote_path);

    /// @brief Wakes up the threads waiting in enter_pull() and enter_list_files(). Call it after setting the flag
    ///        of the disconnection.
    void wake_waiters();

    [[nodiscard]] std::size_t max_concurrent_pulls() const;
    [[nodiscard]] std::size_t list_chunk_size() const;

private:
    mutable std::mutex mutex_{};
    std::condition_variable state_changed_{};
    std::optional<std::string> connect_failure_{};
    std::map<std::string, std::string> list_files_failures_{};
    std::set<std::string> held_list_files_{};
    std::map<std::string, std::string> pull_failures_{};
    std::map<std::string, std::chrono::milliseconds> pull_delays_{};
    std::set<std::string> held_pulls_{};
    std::set<std::string> started_pulls_{};
    std::vector<boost::filesystem::path> completed_pulls_{};
    std::size_t max_concurrent_pulls_{4};
    std::size_t list_chunk_size_{2};
};

/**
 * @brief Implementation of startup_file_transfer_client_base for tests that copies from another local
 *        directory.
 *
 * source_dir stands for the log directory of the source server.
 * - connect() fails if source_dir is not a directory.
 * - list_files() passes only the regular files to the callback, in the order of the paths, in chunks.
 *   The callback is called on an internal thread. When the callback returns false, it stops there and
 *   returns a failure. If there is no entry, the callback is not called.
 * - pull() creates the parent directories of the destination and fsyncs the file after copying.
 * - The operations before connect() and after disconnect() fail.
 */
class local_copy_startup_file_transfer_client : public limestone::internal::startup_file_transfer_client_base {
public:
    /**
     * @param source_dir Directory that stands for the log directory of the source server.
     * @param log_dir Log directory of the server being started.
     * @param control The settings of the injection and the record of the pulls. It must outlive this instance.
     */
    local_copy_startup_file_transfer_client(
        boost::filesystem::path source_dir,
        boost::filesystem::path log_dir,
        local_copy_transfer_control& control);
    ~local_copy_startup_file_transfer_client() override = default;

    local_copy_startup_file_transfer_client(local_copy_startup_file_transfer_client const&) = delete;
    local_copy_startup_file_transfer_client& operator=(local_copy_startup_file_transfer_client const&) = delete;
    local_copy_startup_file_transfer_client(local_copy_startup_file_transfer_client&&) = delete;
    local_copy_startup_file_transfer_client& operator=(local_copy_startup_file_transfer_client&&) = delete;

    [[nodiscard]] operation_result connect() override;
    [[nodiscard]] operation_result list_files(
        boost::filesystem::path const& remote_dir,
        bool recursive,
        entries_callback_type const& callback) override;
    [[nodiscard]] operation_result pull(
        boost::filesystem::path const& remote_path,
        boost::filesystem::path const& local_path) override;
    [[nodiscard]] std::size_t max_concurrent_pulls() const override;
    [[nodiscard]] operation_result disconnect() override;

private:
    // Checks whether it can accept an operation. Returns the message of the failure if it cannot
    [[nodiscard]] std::optional<std::string> check_usable() const;

    // The body of list_files(). It runs on the internal thread
    [[nodiscard]] operation_result list_files_on_internal_thread(
        boost::filesystem::path const& target_dir,
        bool recursive,
        entries_callback_type const& callback) const;

    // The body of pull(). Call it while holding a slot of the concurrency
    [[nodiscard]] operation_result pull_in_slot(
        boost::filesystem::path const& remote_path,
        boost::filesystem::path const& local_path);

    boost::filesystem::path source_dir_;
    boost::filesystem::path log_dir_;
    local_copy_transfer_control& control_;

    // Guards connected_ and active_pulls_
    mutable std::mutex mutex_{};
    std::condition_variable slot_released_{};
    bool connected_{false};
    std::size_t active_pulls_{0};
    std::atomic_bool disconnected_{false};
};

/**
 * @brief Factory that creates local_copy_startup_file_transfer_client.
 *
 * While it is alive, the datastores created after it use local_copy_startup_file_transfer_client.
 * A test fixture has it as a member. Do not create two or more at the same time.
 */
class local_copy_startup_file_transfer_client_factory
    : public limestone::internal::startup_file_transfer_client_factory {
public:
    /**
     * @param source_dir Directory that stands for the log directory of the source server.
     * @param control The settings of the injection and the record of the pulls. It must outlive the created
     *        clients.
     */
    local_copy_startup_file_transfer_client_factory(
        boost::filesystem::path source_dir, local_copy_transfer_control& control);
    ~local_copy_startup_file_transfer_client_factory() override;

    local_copy_startup_file_transfer_client_factory(local_copy_startup_file_transfer_client_factory const&) = delete;
    local_copy_startup_file_transfer_client_factory& operator=(
        local_copy_startup_file_transfer_client_factory const&) = delete;
    local_copy_startup_file_transfer_client_factory(local_copy_startup_file_transfer_client_factory&&) = delete;
    local_copy_startup_file_transfer_client_factory& operator=(
        local_copy_startup_file_transfer_client_factory&&) = delete;

    [[nodiscard]] std::unique_ptr<limestone::internal::startup_file_transfer_client_base> create(
        boost::filesystem::path const& log_dir,
        limestone::internal::startup_file_transfer_settings const& settings) override;

private:
    boost::filesystem::path source_dir_;
    local_copy_transfer_control& control_;
};

} // namespace limestone::testing
