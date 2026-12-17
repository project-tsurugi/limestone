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
#include <remote_recovery/startup_file_transfer_settings.h>

#include <limits>
#include <optional>

#include <replication/replication_config_loader.h>
#include <unsigned_decimal.h>

namespace limestone::internal {

rdma_recovery_io_timeout_parse_result parse_rdma_recovery_io_timeout_ms(std::optional<std::string> const& text) {
    if (! text.has_value()) {
        return {true, {}, default_rdma_recovery_io_timeout};
    }
    constexpr std::uint64_t max_timeout_ms = std::numeric_limits<std::int32_t>::max();
    unsigned_decimal_parse_result const parsed = parse_unsigned_decimal(*text);
    if (parsed.status == unsigned_decimal_status::malformed) {
        return {false, "TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS is not a valid decimal integer: " + *text,
                std::chrono::milliseconds{0}};
    }
    std::uint64_t const timeout_ms = parsed.value;
    if (parsed.status == unsigned_decimal_status::out_of_range || timeout_ms < 1 || timeout_ms > max_timeout_ms) {
        return {false,
                "TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS must be 1.." + std::to_string(max_timeout_ms) + ": " + *text,
                std::chrono::milliseconds{0}};
    }
    return {true, {}, std::chrono::milliseconds{static_cast<std::int64_t>(timeout_ms)}};
}

startup_file_transfer_settings_parse_result load_startup_file_transfer_settings(
        log_transfer_environment const& environment) {
    if (! environment.rdma_handshake_socket.has_value()) {
        return {false, "TSURUGI_RDMA_HANDSHAKE_SOCKET must be set for the remote recovery", {}};
    }
    if (environment.rdma_handshake_socket->empty()) {
        return {false, "TSURUGI_RDMA_HANDSHAKE_SOCKET is empty", {}};
    }
    if (! environment.rdma_service_id.has_value()) {
        return {false, "TSURUGI_RDMA_SERVICE_ID must be set for the remote recovery", {}};
    }
    std::optional<std::uint64_t> const service_id = replication::parse_service_id(*environment.rdma_service_id);
    if (! service_id.has_value()) {
        return {false,
                "TSURUGI_RDMA_SERVICE_ID is not a valid unsigned 64-bit decimal integer: "
                    + *environment.rdma_service_id,
                {}};
    }
    // 0 and the maximum value of uint64 are reserved by the RDMA handshake and cannot be used
    if (*service_id == 0 || *service_id == std::numeric_limits<std::uint64_t>::max()) {
        return {false,
                "TSURUGI_RDMA_SERVICE_ID is a reserved value (0 or uint64 max): " + *environment.rdma_service_id,
                {}};
    }
    rdma_recovery_io_timeout_parse_result const io_timeout =
        parse_rdma_recovery_io_timeout_ms(environment.rdma_recovery_io_timeout_ms);
    if (! io_timeout.ok) {
        return {false, io_timeout.error_message, {}};
    }
    return {true, {}, {*environment.rdma_handshake_socket, *service_id, io_timeout.io_timeout}};
}

} // namespace limestone::internal
