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

#include <optional>
#include <ostream>
#include <string>
#include <string_view>

namespace limestone::internal {

/**
 * @brief The mode of the behavior of exchanging the persistent data with other servers.
 */
enum class log_transfer_mode {
    none,                 ///< Normal startup. Neither the replication nor the remote recovery is done.
    replication_tcp,      ///< Replication over TCP.
    replication_rdma,     ///< Replication over RDMA.
    remote_recovery_rdma, ///< Remote recovery over RDMA.
};

/**
 * @brief Returns the string representation of a log_transfer_mode value.
 * @param mode Value to convert.
 * @return The string given to the environment variable; "none" for none.
 */
[[nodiscard]] std::string_view to_string_view(log_transfer_mode mode) noexcept;

/**
 * @brief Writes the string representation of a log_transfer_mode to the stream.
 * @param os Output stream.
 * @param mode Value to write.
 * @return The output stream.
 */
std::ostream& operator<<(std::ostream& os, log_transfer_mode mode);

/**
 * @brief Result of reading the given mode.
 */
struct log_transfer_mode_parse_result {
    bool ok{false};                                ///< Outcome of the validation.
    std::string error_message{};                   ///< Reason of the failure; empty when ok.
    log_transfer_mode mode{log_transfer_mode::none}; ///< The mode read; none when not ok.
};

/**
 * @brief Validates the string of the given mode and converts it into a log_transfer_mode.
 *
 * - Not given (std::nullopt): none.
 * - "replication-tcp": replication_tcp。
 * - "replication-rdma", "remote-recovery-rdma": accepted only on a build with RDMA support.
 * - Others (including the empty string): failure.
 *
 * It does not check which modes each executable accepts.
 *
 * @param text The given mode; std::nullopt when it is not given.
 * @return The mode read, or the reason of the failure.
 */
[[nodiscard]] log_transfer_mode_parse_result parse_log_transfer_mode(std::optional<std::string> const& text);

} // namespace limestone::internal
