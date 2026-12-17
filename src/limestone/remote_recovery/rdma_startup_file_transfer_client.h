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
#include <memory>

#include <boost/filesystem.hpp>
#include <rdma_comm/file_transfer/file_transporter.h>

#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_settings.h>

namespace limestone::internal {

/**
 * @brief The implementation of startup_file_transfer_client_base with the RDMA file transfer.
 *
 * - max_concurrent_pulls() returns 0 before the connection is established. After that, it returns the number
 *   of transfer channels of the source server.
 * - connect() cannot be called again after it succeeds.
 * - Operations after disconnect() fail.
 */
class rdma_startup_file_transfer_client : public startup_file_transfer_client_base {
public:
    /**
     * @brief Creates an instance that is not connected yet.
     * @param log_dir the log directory of the starting server. It is the base of local_path of pull().
     * @param settings the connection settings.
     */
    rdma_startup_file_transfer_client(boost::filesystem::path log_dir, startup_file_transfer_settings settings);

    /**
     * @brief Destroys the instance. Disconnects if it is connected.
     */
    ~rdma_startup_file_transfer_client() override;

    rdma_startup_file_transfer_client(rdma_startup_file_transfer_client const&) = delete;
    rdma_startup_file_transfer_client& operator=(rdma_startup_file_transfer_client const&) = delete;
    rdma_startup_file_transfer_client(rdma_startup_file_transfer_client&&) = delete;
    rdma_startup_file_transfer_client& operator=(rdma_startup_file_transfer_client&&) = delete;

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
    boost::filesystem::path log_dir_;
    startup_file_transfer_settings settings_;

    // Not changed after connect() succeeds until the destructor. The other operations are called only after
    // connect() succeeds, so they read it without a lock. disconnect() only calls shutdown() and does not
    // destroy the instance (another thread may be using it inside an operation)
    std::unique_ptr<rdma::file_transfer::file_transporter> transporter_{};

    // The number of transfer channels of the source server, saved when connect() succeeds. The RDMA library does
    // not define the value after shutdown(), so it is not asked later
    std::size_t channel_count_{0};
};

} // namespace limestone::internal
