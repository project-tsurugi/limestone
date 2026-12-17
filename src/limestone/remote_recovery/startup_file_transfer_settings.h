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

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include <log_transfer_environment.h>

namespace limestone::internal {

/// @brief The default value of the I/O timeout of the file transfer.
inline constexpr std::chrono::milliseconds default_rdma_recovery_io_timeout{60000};

/**
 * @brief The connection settings of the startup file transfer.
 */
struct startup_file_transfer_settings {
    std::string handshake_socket{};   ///< The socket path of the handshake daemon.
    std::uint64_t service_id{};       ///< The service_id that pairs both ends of the connection.
    /// An operation fails when no data arrives for this duration.
    std::chrono::milliseconds io_timeout{default_rdma_recovery_io_timeout};
};

/**
 * @brief The result of loading the connection settings of the startup file transfer.
 */
struct startup_file_transfer_settings_parse_result {
    bool ok{false};                              ///< The result of the validation.
    std::string error_message{};                 ///< The reason of the failure. Empty if ok.
    startup_file_transfer_settings settings{};   ///< The loaded settings. The default values if not ok.
};

/**
 * @brief The result of parsing the I/O timeout of the file transfer.
 */
struct rdma_recovery_io_timeout_parse_result {
    bool ok{false};                           ///< The result of the validation.
    std::string error_message{};              ///< The reason of the failure. Empty if ok.
    std::chrono::milliseconds io_timeout{0};  ///< The parsed value. 0 if not ok.
};

/**
 * @brief Validates and parses the I/O timeout of the file transfer (the value of
 * TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS).
 *
 * The value must be a decimal integer in milliseconds, from 1 to 2147483647. Characters other than digits
 * (including signs and spaces) are not accepted. If the value is not given, the default value (60000) is used.
 *
 * @param text the value of the environment variable, or std::nullopt if it is not set.
 * @return the parsed value, or the reason of the failure.
 */
[[nodiscard]] rdma_recovery_io_timeout_parse_result parse_rdma_recovery_io_timeout_ms(
    std::optional<std::string> const& text);

/**
 * @brief Builds the connection settings of the startup file transfer from the values of environment variables.
 *
 * - TSURUGI_RDMA_HANDSHAKE_SOCKET: required. Must not be empty.
 * - TSURUGI_RDMA_SERVICE_ID: required. Must be an unsigned 64-bit decimal integer other than the reserved
 *   values (0 and the maximum value of uint64).
 * - TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS: as described in parse_rdma_recovery_io_timeout_ms().
 *
 * @param environment the copy of the values of environment variables.
 * @return the loaded settings, or the reason of the failure.
 */
[[nodiscard]] startup_file_transfer_settings_parse_result load_startup_file_transfer_settings(
    log_transfer_environment const& environment);

} // namespace limestone::internal
