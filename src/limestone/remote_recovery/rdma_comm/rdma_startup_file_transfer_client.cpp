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
#include <remote_recovery/rdma_startup_file_transfer_client.h>

#include <filesystem>
#include <string>
#include <utility>
#include <vector>

#include <rdma_comm/file_transfer/operation_result.h>

namespace limestone::internal {

namespace {

/**
 * @brief Converts a result of the library into a result of the interface.
 * @param operation the name of the operation, put at the head of the failure message
 * @param result the result of the library
 * @return the result of the interface. The failure message carries the name of the operation, the error code,
 *         and the side where the error occurred
 */
startup_file_transfer_client_base::operation_result to_operation_result(
        char const* operation, rdma::file_transfer::operation_result const& result) {
    if (result) {
        return {true, ""};
    }
    std::string message{operation};
    message += " failed: ";
    message += rdma::file_transfer::to_string_view(result.code());
    message += " (";
    message += rdma::file_transfer::to_string_view(result.origin());
    message += "): ";
    message += result.message();
    return {false, std::move(message)};
}

/**
 * @brief Converts list entries of the library into entries of the interface. Only the type of the path differs.
 * @param library_entries the entries of the library
 * @return the entries of the interface
 */
std::vector<remote_file_entry> to_remote_file_entries(
        std::vector<rdma::file_transfer::file_list_entry> const& library_entries) {
    std::vector<remote_file_entry> entries{};
    entries.reserve(library_entries.size());
    for (rdma::file_transfer::file_list_entry const& entry : library_entries) {
        entries.push_back({boost::filesystem::path{entry.path.string()}, entry.size});
    }
    return entries;
}

} // namespace

rdma_startup_file_transfer_client::rdma_startup_file_transfer_client(
        boost::filesystem::path log_dir, startup_file_transfer_settings settings)
    : log_dir_(std::move(log_dir)), settings_(std::move(settings)) {}

// The file transfer of the RDMA library shuts itself down when it is destroyed
rdma_startup_file_transfer_client::~rdma_startup_file_transfer_client() = default;

startup_file_transfer_client_base::operation_result rdma_startup_file_transfer_client::connect() {
    if (transporter_) {
        return {false, "connect failed: already connected"};
    }
    rdma::file_transfer::file_transporter_client_params params{};
    params.daemon_socket_path = settings_.handshake_socket;
    params.service_id = settings_.service_id;
    params.base_dir = std::filesystem::path{log_dir_.string()};
    params.io_timeout_ms = settings_.io_timeout;
    // Makes a success of pull() include the completion of fsync
    params.fsync_received_files = true;

    rdma::file_transfer::create_result created = rdma::file_transfer::file_transporter::connect(params);
    if (! created) {
        return to_operation_result("connect", created.result());
    }
    transporter_ = created.acquire_instance();
    channel_count_ = transporter_->channel_count();
    return {true, ""};
}

startup_file_transfer_client_base::operation_result rdma_startup_file_transfer_client::list_files(
        boost::filesystem::path const& remote_dir,
        bool recursive,
        entries_callback_type const& callback) {
    if (! transporter_) {
        return {false, "list_files failed: not connected"};
    }
    // The callback is wrapped in a lambda below, so the check of the library for an empty callback does not
    // work. It is checked here
    if (! callback) {
        return {false, "list_files failed: callback is empty"};
    }
    // Inside the callback of the library, converts the type of the paths and passes the entries to the callback
    // of the caller. list_files() does not call the callback after it returns, so the capture by reference
    // stays within this function
    rdma::file_transfer::operation_result const result = transporter_->list_files(
        std::filesystem::path{remote_dir.string()},
        recursive,
        [&callback](std::vector<rdma::file_transfer::file_list_entry> const& library_entries) {
            return callback(to_remote_file_entries(library_entries));
        });
    return to_operation_result("list_files", result);
}

startup_file_transfer_client_base::operation_result rdma_startup_file_transfer_client::pull(
        boost::filesystem::path const& remote_path,
        boost::filesystem::path const& local_path) {
    if (! transporter_) {
        return {false, "pull failed: not connected"};
    }
    // A request over the limit waits on the source server until a transfer channel becomes free. The number
    // of requests is not limited here
    rdma::file_transfer::operation_result const result = transporter_->receive_file(
        std::filesystem::path{local_path.string()}, std::filesystem::path{remote_path.string()}, 0U);
    return to_operation_result("pull", result);
}

std::size_t rdma_startup_file_transfer_client::max_concurrent_pulls() const {
    return channel_count_;
}

startup_file_transfer_client_base::operation_result rdma_startup_file_transfer_client::disconnect() {
    if (! transporter_) {
        return {true, ""};
    }
    return to_operation_result("disconnect", transporter_->shutdown());
}

} // namespace limestone::internal
