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
#include "log_transfer_environment.h"

#include <cstdlib>

namespace limestone::internal {

namespace {

std::optional<std::string> read_environment_variable(char const* name) {
    char const* value = std::getenv(name);
    if (value == nullptr) {
        return std::nullopt;
    }
    return std::string{value};
}

} // namespace

log_transfer_environment read_log_transfer_environment() {
    log_transfer_environment environment{};
    environment.log_transfer_mode = read_environment_variable("TSURUGI_LOG_TRANSFER_MODE");
    environment.rdma_handshake_socket = read_environment_variable("TSURUGI_RDMA_HANDSHAKE_SOCKET");
    environment.rdma_service_id = read_environment_variable("TSURUGI_RDMA_SERVICE_ID");
    environment.rdma_replication_buffer_size_mb =
        read_environment_variable("TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB");
    environment.rdma_recovery_io_timeout_ms = read_environment_variable("TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS");
    environment.rdma_recovery_buffer_size_mb =
        read_environment_variable("TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB");
    environment.rdma_recovery_channels = read_environment_variable("TSURUGI_RDMA_RECOVERY_CHANNELS");
    environment.tcp_endpoint = read_environment_variable("TSURUGI_TCP_ENDPOINT");
    environment.async_session_close = read_environment_variable("REPLICATION_ASYNC_SESSION_CLOSE");
    environment.async_group_commit = read_environment_variable("REPLICATION_ASYNC_GROUP_COMMIT");
    return environment;
}

} // namespace limestone::internal
