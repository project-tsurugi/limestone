/*
 * Copyright 2022-2026 Project Tsurugi.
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

#include <cstdint>
#include <optional>
#include <string>

#include <log_transfer_environment.h>
#include <log_transfer_mode.h>
#include <replication/replication_config.h>

namespace limestone::replication {

/**
 * @brief Source-independent, typed input for building a replication_config.
 */
struct replication_config_input {
    internal::log_transfer_mode mode{internal::log_transfer_mode::none}; ///< The given mode.
    std::optional<std::string> handshake_socket{};   ///< UDS path of the handshake daemon.
    std::optional<std::uint64_t> service_id{};       ///< Handshake service_id.
    bool endpoint_defined{false};                    ///< Whether a TCP endpoint is configured.
};

/**
 * @brief Result of building a replication_config.
 */
struct replication_config_parse_result {
    bool ok{false};               ///< Outcome of the validation.
    std::string error_message{};  ///< Reason of the failure; empty when ok.
    replication_config config{};  ///< Built configuration; mode none when not ok.
};

/**
 * @brief Validates typed input values and builds a replication_config.
 *
 * The replication mode is determined by input.mode alone. The presence of the connection settings does not
 * select the mode.
 * - replication_rdma: rdma mode. Requires a build with RDMA support, a
 *   non-empty socket path, and a service_id that is not a reserved value
 *   (0 and uint64 max are reserved by rdma-comm-lib). endpoint_defined is not referred to.
 * - replication_tcp: tcp mode. Requires endpoint_defined. handshake_socket and service_id are not referred to.
 * - none, remote_recovery_rdma: replication disabled. The connection settings are not referred to.
 *
 * @param input Typed input values.
 * @return Result carrying the built configuration or the failure reason.
 */
[[nodiscard]] replication_config_parse_result make_replication_config(
    replication_config_input const& input);

/**
 * @brief Parses a service_id from its decimal string representation.
 *
 * Accepts decimal digits only: no sign, no whitespace, no trailing characters.
 *
 * @param text String to parse.
 * @return Parsed value, or std::nullopt when the string is not a valid
 *         unsigned 64-bit decimal integer.
 */
[[nodiscard]] std::optional<std::uint64_t> parse_service_id(std::string const& text);

/// @brief The number of slots per MiB of the send buffer of RDMA replication (a slot is 4 KiB)
inline constexpr std::uint32_t rdma_slots_per_mib = 256;

/// @brief The default size of the send buffer of RDMA replication (MiB)
inline constexpr std::uint32_t default_rdma_replication_buffer_size_mb = 1;

/**
 * @brief Result of reading the given size of the send buffer of RDMA replication.
 */
struct rdma_replication_buffer_size_parse_result {
    bool ok{false};               ///< Outcome of the validation.
    std::string error_message{};  ///< Reason of the failure; empty when ok.
    std::uint32_t slot_count{0};  ///< Size of the buffer (the number of slots); 0 when not ok.
};

/**
 * @brief Validates the size of the send buffer of RDMA replication (the value of
 *        TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB) and converts it into the number of slots.
 *
 * The value must be a decimal integer in MiB, at least 1 and within the range where the number of slots fits in
 * a signed 32-bit integer (at most 8388607). Characters other than digits (including a sign and whitespace) are
 * not accepted. The default (1 MiB) is used when the value is not given.
 *
 * @param text The value of the environment variable; std::nullopt when it is not set.
 * @return The number of slots, or the reason of the failure.
 */
[[nodiscard]] rdma_replication_buffer_size_parse_result parse_rdma_replication_buffer_size_mb(
    std::optional<std::string> const& text);

/**
 * @brief Builds a replication_config from the values of the environment variables.
 *
 * Uses only the values the mode refers to (TSURUGI_RDMA_HANDSHAKE_SOCKET and
 * TSURUGI_RDMA_SERVICE_ID in replication_rdma, TSURUGI_TCP_ENDPOINT in replication_tcp),
 * then delegates the validation to make_replication_config().
 *
 * @param environment The copy of the values of the environment variables.
 * @param mode The given mode.
 * @return Result carrying the built configuration or the failure reason.
 */
[[nodiscard]] replication_config_parse_result load_replication_config_from_environment(
    internal::log_transfer_environment const& environment, internal::log_transfer_mode mode);

} // namespace limestone::replication
