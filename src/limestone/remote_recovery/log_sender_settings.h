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

#include <boost/filesystem.hpp>

#include <log_transfer_environment.h>
#include <remote_recovery/startup_file_transfer_settings.h>

namespace limestone::internal {

/// @brief The default value of the size of the receive buffer of the file transfer (MiB).
inline constexpr std::uint32_t default_rdma_recovery_buffer_size_mb = 64;

/// @brief The default value of the number of transfer channels of the file transfer.
inline constexpr std::uint32_t default_rdma_recovery_channels = 4;

/// @brief The default value of the interval of sending keepalive echoes.
inline constexpr std::chrono::milliseconds default_log_sender_keepalive_interval{5000};

/// @brief The default value of the time to wait for the ACK of a keepalive echo.
inline constexpr std::chrono::milliseconds default_log_sender_keepalive_ack_timeout{30000};

/**
 * @brief The settings of log_sender.
 */
struct log_sender_settings {
    boost::filesystem::path log_dir{};             ///< The log directory of the source server.
    startup_file_transfer_settings connection{};   ///< The connection settings.
    std::uint32_t buffer_size_mb{default_rdma_recovery_buffer_size_mb};   ///< The size of the receive buffer (MiB).
    std::uint32_t channel_count{default_rdma_recovery_channels};          ///< The number of transfer channels.
    /// The interval of sending keepalive echoes. Must be greater than 0. Not set from an environment variable.
    std::chrono::milliseconds keepalive_interval{default_log_sender_keepalive_interval};
    /// The time to wait for the ACK of a keepalive echo. The starting server is considered gone when the ACK
    /// does not arrive within this time. Must be greater than 0. Not set from an environment variable.
    std::chrono::milliseconds keepalive_ack_timeout{default_log_sender_keepalive_ack_timeout};
};

/**
 * @brief The result of loading the settings of log_sender.
 */
struct log_sender_settings_parse_result {
    bool ok{false};                   ///< The result of the validation.
    std::string error_message{};      ///< The reason of the failure. Empty if ok.
    log_sender_settings settings{};   ///< The loaded settings. The default values if not ok.
};

/**
 * @brief The result of parsing the size of the receive buffer.
 */
struct rdma_recovery_buffer_size_parse_result {
    bool ok{false};                 ///< The result of the validation.
    std::string error_message{};    ///< The reason of the failure. Empty if ok.
    std::uint32_t size_mb{0};       ///< The parsed value (MiB). 0 if not ok.
};

/**
 * @brief The result of parsing the number of transfer channels.
 */
struct rdma_recovery_channels_parse_result {
    bool ok{false};                   ///< The result of the validation.
    std::string error_message{};      ///< The reason of the failure. Empty if ok.
    std::uint32_t channel_count{0};   ///< The parsed value. 0 if not ok.
};

/**
 * @brief Validates and parses the size of the receive buffer of the file transfer (the value of
 * TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB).
 *
 * The value must be a decimal integer in MiB, from 1 to 2147483647. Characters other than digits
 * (including signs and spaces) are not accepted. If the value is not given, the default value (64) is used.
 *
 * @param text the value of the environment variable, or std::nullopt if it is not set.
 * @return the parsed value, or the reason of the failure.
 */
[[nodiscard]] rdma_recovery_buffer_size_parse_result parse_rdma_recovery_buffer_size_mb(
    std::optional<std::string> const& text);

/**
 * @brief Validates and parses the number of transfer channels of the file transfer (the value of
 * TSURUGI_RDMA_RECOVERY_CHANNELS).
 *
 * The value must be a decimal integer from 1 to 2147483647. Characters other than digits
 * (including signs and spaces) are not accepted. If the value is not given, the default value (4) is used.
 *
 * @param text the value of the environment variable, or std::nullopt if it is not set.
 * @return the parsed value, or the reason of the failure.
 */
[[nodiscard]] rdma_recovery_channels_parse_result parse_rdma_recovery_channels(
    std::optional<std::string> const& text);

/**
 * @brief Builds the settings of log_sender from the values of environment variables.
 *
 * - TSURUGI_LOG_TRANSFER_MODE: required. Must be remote-recovery-rdma.
 * - TSURUGI_RDMA_HANDSHAKE_SOCKET, TSURUGI_RDMA_SERVICE_ID, TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS:
 *   as described in load_startup_file_transfer_settings().
 * - TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB: as described in parse_rdma_recovery_buffer_size_mb().
 * - TSURUGI_RDMA_RECOVERY_CHANNELS: as described in parse_rdma_recovery_channels().
 *
 * The log directory is not checked. The keepalive times are the default values.
 *
 * @param environment the copy of the values of environment variables.
 * @param log_dir the log directory of the source server.
 * @return the loaded settings, or the reason of the failure.
 */
[[nodiscard]] log_sender_settings_parse_result load_log_sender_settings(
    log_transfer_environment const& environment, boost::filesystem::path const& log_dir);

} // namespace limestone::internal
