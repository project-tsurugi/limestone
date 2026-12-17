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

#include <string>

#include <boost/filesystem.hpp>

#include <remote_recovery/log_sender_settings.h>

namespace limestone::internal {

/**
 * @brief The result of checking a file to send.
 */
struct source_file_check_result {
    bool ok{false};                ///< The result of the check.
    std::string error_message{};   ///< The reason of the failure. Empty if ok.
};

/**
 * @brief Checks that a file to send is a regular file.
 *
 * The check applies to the path itself (the last element of the path). A symbolic link is treated as not
 * a regular file, even if its target is a regular file. The intermediate elements (directories) are not
 * checked.
 *
 * @param path the path of the file to send.
 * @return the result of the check. It does not throw.
 */
[[nodiscard]] source_file_check_result check_source_file(boost::filesystem::path const& path) noexcept;

/**
 * @brief Sends the files in the log directory of the source server to the starting server with the RDMA file
 * transfer.
 */
class log_sender {
public:
    /// @brief The value that run() returns when it ends successfully.
    static constexpr int exit_code_success = 0;
    /// @brief The value that run() returns when it ends with a startup error or a failure of listening.
    static constexpr int exit_code_failure = 1;

    /**
     * @brief Creates an instance that holds the settings. The connection is made by run().
     * @param settings the settings.
     */
    explicit log_sender(log_sender_settings settings);

    /**
     * @brief Listens for the connection of the starting server, sends files in response to its requests, and
     * returns when the starting server disconnects.
     *
     * Before listening, it checks that the log directory exists and is readable, and acquires the lock of the
     * manifest file. The lock is held until it returns. It waits indefinitely until the starting server
     * connects.
     *
     * @return the exit code of the process. exit_code_success if it ends with the disconnection of the starting
     *         server (including its abnormal termination) after the connection is established.
     *         exit_code_failure for a startup error or a failure of listening.
     */
    [[nodiscard]] int run() const;

private:
    log_sender_settings settings_;

    /**
     * @brief Listens for the connection and waits until the starting server disconnects.
     * @return the exit code of the process
     */
    [[nodiscard]] int serve() const;
};

} // namespace limestone::internal
