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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include <boost/filesystem.hpp>

namespace limestone::internal {

/**
 * @brief A file in the log directory of the source server.
 */
struct remote_file_entry {
    boost::filesystem::path path;   ///< Path relative to the log directory of the source server.
    std::uint64_t size{};           ///< Size in bytes.
};

/**
 * @brief Interface of the means to fetch files from the log directory of the source server at startup.
 *
 * Every operation blocks until it completes or fails.
 * After connect() succeeds, list_files(), pull() and disconnect() can be called from multiple
 * threads in parallel. Calls of the same operation (for example, pull() and pull()) can also
 * run in parallel.
 */
class startup_file_transfer_client_base {
public:
    /**
     * @brief Result of an operation.
     */
    struct operation_result {
        bool        success{};       ///< true if the operation succeeded.
        std::string error_message;   ///< Reason of the failure when success is false.
    };

    /**
     * @brief Callback that receives one chunk of the listing, which is delivered in chunks.
     *
     * Returning false aborts the listing, and list_files() returns a failure.
     * It must not throw.
     */
    using entries_callback_type = std::function<bool(std::vector<remote_file_entry> const&)>;

    startup_file_transfer_client_base() = default;

    startup_file_transfer_client_base(startup_file_transfer_client_base const&) = delete;
    startup_file_transfer_client_base& operator=(startup_file_transfer_client_base const&) = delete;
    startup_file_transfer_client_base(startup_file_transfer_client_base&&) = delete;
    startup_file_transfer_client_base& operator=(startup_file_transfer_client_base&&) = delete;

    virtual ~startup_file_transfer_client_base() = default;

    /**
     * @brief Connects to the source server.
     *
     * Fails if the source server side is not listening. It does not retry.
     *
     * @return operation_result describing success or failure.
     */
    [[nodiscard]] virtual operation_result connect() = 0;

    /**
     * @brief Lists the files in a directory.
     *
     * The listing is passed to the callback in chunks. The callback may be called on an
     * internal thread of the implementation. The callback is never called after this function
     * returns.
     *
     * @param remote_dir Directory to list. Path relative to the log directory of the source
     *        server.
     * @param recursive If true, the files under the subdirectories are included.
     * @param callback Callback that receives one chunk of the listing. It must finish quickly
     *        and must not call any operation of this interface.
     * @return operation_result describing success or failure. It is a failure when the callback
     *         aborted the listing by returning false.
     */
    [[nodiscard]] virtual operation_result list_files(
        boost::filesystem::path const& remote_dir,
        bool recursive,
        entries_callback_type const& callback) = 0;

    /**
     * @brief Fetches one file.
     *
     * Success means that the whole file has been transferred and its fsync has completed.
     * The destination file is written in place at the destination path, in order from the beginning. Its size
     * is not extended ahead of the data: even during the transfer, the bytes up to the current size of the
     * file hold their final contents.
     * The parent directories of the destination that do not exist are created. The parent directory is not
     * fsynced.
     * If more than max_concurrent_pulls() calls of pull() run at the same time, the excess
     * calls wait for a free slot.
     *
     * @param remote_path File to fetch. Path relative to the log directory of the source server.
     * @param local_path Destination. Path relative to the log directory of the server being
     *        started.
     * @return operation_result describing success or failure.
     */
    [[nodiscard]] virtual operation_result pull(
        boost::filesystem::path const& remote_path,
        boost::filesystem::path const& local_path) = 0;

    /**
     * @brief Returns the number of pulls that can be in progress at the same time.
     * @return The number of pulls that can be in progress at the same time.
     */
    [[nodiscard]] virtual std::size_t max_concurrent_pulls() const = 0;

    /**
     * @brief Disconnects.
     *
     * It can be called while other threads are inside list_files() or pull(). The operations
     * in progress return as failures.
     *
     * @return operation_result describing success or failure.
     */
    [[nodiscard]] virtual operation_result disconnect() = 0;
};

} // namespace limestone::internal
