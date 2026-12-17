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

#include <boost/filesystem.hpp>

#include <remote_recovery/startup_file_transfer_client_base.h>

namespace limestone::internal {

/**
 * @brief Null implementation of startup_file_transfer_client_base.
 *
 * connect(), list_files() and pull() return failure results. disconnect() succeeds without
 * doing anything. max_concurrent_pulls() returns 0.
 */
class null_startup_file_transfer_client : public startup_file_transfer_client_base {
public:
    null_startup_file_transfer_client() = default;
    ~null_startup_file_transfer_client() override = default;

    null_startup_file_transfer_client(null_startup_file_transfer_client const&) = delete;
    null_startup_file_transfer_client& operator=(null_startup_file_transfer_client const&) = delete;
    null_startup_file_transfer_client(null_startup_file_transfer_client&&) = delete;
    null_startup_file_transfer_client& operator=(null_startup_file_transfer_client&&) = delete;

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
};

} // namespace limestone::internal
