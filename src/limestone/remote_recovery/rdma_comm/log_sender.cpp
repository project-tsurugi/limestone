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
#include <remote_recovery/log_sender.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include <fcntl.h>
#include <unistd.h>

#include <glog/logging.h>
#include <limestone/api/limestone_exception.h>
#include <limestone/logging.h>
#include <rdma_comm/file_transfer/file_transporter.h>
#include <rdma_comm/file_transfer/operation_result.h>

#include "file_operations.h"
#include "logging_helper.h"
#include "manifest.h"
#include "remote_recovery/remote_recovery_marker.h"

namespace limestone::internal {

namespace {

// The interval of checking whether the starting server has disconnected. It is the upper limit of the delay
// from the disconnection to the return of run()
constexpr std::chrono::seconds peer_check_interval{1};

/**
 * @brief Builds the text to log from a failure result of the library.
 * @param result the result of the library
 * @return the string with the error code, the side where the error occurred, and the message of the library
 */
std::string to_message(rdma::file_transfer::operation_result const& result) {
    std::string message{rdma::file_transfer::to_string_view(result.code())};
    message += " (";
    message += rdma::file_transfer::to_string_view(result.origin());
    message += "): ";
    message += result.message();
    return message;
}

} // namespace

source_file_check_result check_source_file(boost::filesystem::path const& path) noexcept {
    try {
        boost::system::error_code ec{};
        // symlink_status() does not follow a link, so it tells the type of the path itself
        boost::filesystem::file_status const status = boost::filesystem::symlink_status(path, ec);
        if (status.type() == boost::filesystem::regular_file) {
            return {true, {}};
        }
        if (status.type() == boost::filesystem::symlink_file) {
            return {false, "symbolic link is not allowed: " + path.string()};
        }
        if (status.type() == boost::filesystem::file_not_found) {
            return {false, "file not found: " + path.string()};
        }
        if (status.type() == boost::filesystem::status_error) {
            return {false, "cannot get the status of the file: " + path.string() + ": " + ec.message()};
        }
        return {false, "not a regular file: " + path.string()};
    } catch (std::exception const&) {
        // For example, out of memory while building the message. An exception must not leave a hook, so this
        // is returned as a rejection
        return {false, {}};
    }
}

log_sender::log_sender(log_sender_settings settings) : settings_(std::move(settings)) {}

int log_sender::run() const {
    boost::filesystem::path const& log_dir = settings_.log_dir;
    boost::system::error_code ec{};
    if (! boost::filesystem::is_directory(log_dir, ec)) {
        LOG_LP(ERROR) << "log directory does not exist or is not a directory: " << log_dir.string();
        return exit_code_failure;
    }
    // Listing needs the read permission and the search permission. AT_EACCESS makes the check use the effective
    // IDs, which are the ones used when the directory is actually read
    if (::faccessat(AT_FDCWD, log_dir.c_str(), R_OK | X_OK, AT_EACCESS) != 0) {
        int const error_code = errno;
        LOG_LP(ERROR) << "log directory is not readable: " << log_dir.string() << ": "
                      << std::strerror(error_code);  // NOLINT(concurrency-mt-unsafe)
        return exit_code_failure;
    }

    // A log directory with the marker file is incomplete: the remote recovery into it did not complete. It cannot
    // be the source of another remote recovery. It is checked before the lock is acquired
    try {
        real_file_operations file_ops;
        remote_recovery_marker::verify_absent(log_dir, file_ops);
    } catch (limestone::api::limestone_exception const& e) {
        LOG_LP(ERROR) << e.what();
        return exit_code_failure;
    }

    int lock_fd = -1;
    try {
        lock_fd = manifest::acquire_lock(log_dir);
    } catch (limestone::api::limestone_exception const& e) {
        LOG_LP(ERROR) << "failed to acquire lock for manifest in directory: " << log_dir.string() << ": " << e.what();
        return exit_code_failure;
    }
    if (lock_fd == -1) {
        int const error_code = errno;
        if (error_code == EWOULDBLOCK) {
            LOG_LP(ERROR) << "another process is using the log directory: " << log_dir.string();
        } else {
            LOG_LP(ERROR) << "failed to acquire lock for manifest in directory: " << log_dir.string() << ": "
                          << std::strerror(error_code);  // NOLINT(concurrency-mt-unsafe)
        }
        return exit_code_failure;
    }

    int const exit_code = serve();
    ::close(lock_fd);
    return exit_code;
}

int log_sender::serve() const {
    // Declared before transporter because the hooks refer to it (transporter is destroyed first)
    std::atomic<std::uint64_t> sent_file_count{0};

    rdma::file_transfer::file_transporter_server_params params{};
    params.daemon_socket_path = settings_.connection.handshake_socket;
    params.service_id = settings_.connection.service_id;
    params.base_dir = std::filesystem::path{settings_.log_dir.string()};
    params.io_timeout_ms = settings_.connection.io_timeout;
    params.buffer_size_megabytes = settings_.buffer_size_mb;
    params.channel_count = settings_.channel_count;
    // Detects that the starting server terminated abnormally without disconnecting
    params.keepalive_enabled = true;
    params.keepalive_interval = settings_.keepalive_interval;
    params.keepalive_ack_timeout = settings_.keepalive_ack_timeout;
    // The hooks are called in parallel from the worker threads of the library. They must not throw
    params.hooks.read_pre = [](std::filesystem::path const& file_path, std::uint64_t, std::uint64_t) noexcept {
        source_file_check_result const checked = check_source_file(boost::filesystem::path{file_path.string()});
        if (! checked.ok) {
            LOG_LP(ERROR) << "rejected to send a file: " << checked.error_message;
        }
        return checked.ok;
    };
    params.hooks.read_post = [&sent_file_count](
            std::filesystem::path const&, std::uint64_t, std::uint64_t) noexcept {
        sent_file_count.fetch_add(1, std::memory_order_relaxed);
        return true;
    };
    params.hooks.read_abort = [](std::filesystem::path const& file_path, std::uint64_t, std::uint64_t,
            rdma::file_transfer::operation_result const& result) noexcept {
        LOG_LP(ERROR) << "failed to send a file: " << file_path.string() << ": " << to_message(result);
    };

    LOG_LP(INFO) << "waiting for the connection: log directory = " << settings_.log_dir.string()
                 << ", service_id = " << settings_.connection.service_id;
    rdma::file_transfer::create_result created = rdma::file_transfer::file_transporter::listen(params);
    if (! created) {
        LOG_LP(ERROR) << "failed to listen: " << to_message(created.result());
        return exit_code_failure;
    }
    std::unique_ptr<rdma::file_transfer::file_transporter> transporter = created.acquire_instance();
    LOG_LP(INFO) << "connected";

    // The worker threads of the library respond to the requests. This thread only waits for the disconnection
    while (! transporter->is_peer_gone()) {
        std::this_thread::sleep_for(peer_check_interval);
    }

    rdma::file_transfer::operation_result const result = transporter->shutdown();
    if (! result) {
        LOG_LP(WARNING) << "shutdown failed: " << to_message(result);
    }
    LOG_LP(INFO) << "disconnected: the number of files sent = " << sent_file_count.load(std::memory_order_relaxed);
    return exit_code_success;
}

} // namespace limestone::internal
