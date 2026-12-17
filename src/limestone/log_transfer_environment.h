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

#include <optional>
#include <string>

namespace limestone::internal {

/**
 * @brief A copy of the values of the environment variables for the settings of the exchange with other servers.
 *
 * The values are the strings before the interpretation. A variable that is not set is std::nullopt.
 */
struct log_transfer_environment {
    std::optional<std::string> log_transfer_mode{};     ///< TSURUGI_LOG_TRANSFER_MODE
    std::optional<std::string> rdma_handshake_socket{}; ///< TSURUGI_RDMA_HANDSHAKE_SOCKET
    std::optional<std::string> rdma_service_id{};       ///< TSURUGI_RDMA_SERVICE_ID
    std::optional<std::string> rdma_replication_buffer_size_mb{}; ///< TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB
    std::optional<std::string> rdma_recovery_io_timeout_ms{}; ///< TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS
    std::optional<std::string> rdma_recovery_buffer_size_mb{}; ///< TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB
    std::optional<std::string> rdma_recovery_channels{}; ///< TSURUGI_RDMA_RECOVERY_CHANNELS
    std::optional<std::string> tcp_endpoint{};          ///< TSURUGI_TCP_ENDPOINT
    std::optional<std::string> async_session_close{};   ///< REPLICATION_ASYNC_SESSION_CLOSE
    std::optional<std::string> async_group_commit{};    ///< REPLICATION_ASYNC_GROUP_COMMIT
};

/**
 * @brief Reads the environment variables and creates the copy of their values.
 * @return The copy of the values of the environment variables at the time of the call.
 */
[[nodiscard]] log_transfer_environment read_log_transfer_environment();

} // namespace limestone::internal
