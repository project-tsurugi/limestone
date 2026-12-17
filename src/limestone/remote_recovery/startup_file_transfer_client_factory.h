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

#include <memory>

#include <boost/filesystem.hpp>

#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_settings.h>

namespace limestone::internal {

/**
 * @brief Factory of startup_file_transfer_client_base instances.
 */
class startup_file_transfer_client_factory {
public:
    startup_file_transfer_client_factory() = default;

    startup_file_transfer_client_factory(startup_file_transfer_client_factory const&) = delete;
    startup_file_transfer_client_factory& operator=(startup_file_transfer_client_factory const&) = delete;
    startup_file_transfer_client_factory(startup_file_transfer_client_factory&&) = delete;
    startup_file_transfer_client_factory& operator=(startup_file_transfer_client_factory&&) = delete;

    virtual ~startup_file_transfer_client_factory() = default;

    /**
     * @brief Creates a startup_file_transfer_client_base instance.
     * @param log_dir Log directory of the server being started. The base of local_path of pull().
     * @param settings the connection settings.
     * @return Newly created instance.
     */
    [[nodiscard]] virtual std::unique_ptr<startup_file_transfer_client_base> create(
        boost::filesystem::path const& log_dir, startup_file_transfer_settings const& settings) = 0;
};

/**
 * @brief Creates a startup_file_transfer_client_base instance.
 *
 * Returns rdma_startup_file_transfer_client when built with ENABLE_RDMA=ON,
 * or null_startup_file_transfer_client when built with ENABLE_RDMA=OFF.
 *
 * @param log_dir Log directory of the server being started. The base of local_path of pull().
 * @param settings the connection settings.
 * @return Newly created instance.
 */
std::unique_ptr<startup_file_transfer_client_base> make_startup_file_transfer_client(
    boost::filesystem::path const& log_dir, startup_file_transfer_settings const& settings);

} // namespace limestone::internal
