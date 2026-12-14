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
#include "log_transfer_mode.h"

#include <cstdlib>

namespace limestone::internal {

namespace {

constexpr char const* log_transfer_mode_env_name = "TSURUGI_LOG_TRANSFER_MODE";

} // namespace

std::string_view to_string_view(log_transfer_mode mode) noexcept {
    switch (mode) {
        case log_transfer_mode::none: return "none";
        case log_transfer_mode::replication_tcp: return "replication-tcp";
        case log_transfer_mode::replication_rdma: return "replication-rdma";
        case log_transfer_mode::remote_recovery_rdma: return "remote-recovery-rdma";
    }
    return "unknown";
}

std::ostream& operator<<(std::ostream& os, log_transfer_mode mode) {
    return os << to_string_view(mode);
}

log_transfer_mode_parse_result parse_log_transfer_mode(std::optional<std::string> const& text) {
    if (!text.has_value()) {
        return {true, {}, log_transfer_mode::none};
    }
    if (*text == to_string_view(log_transfer_mode::replication_tcp)) {
        return {true, {}, log_transfer_mode::replication_tcp};
    }
    bool const is_replication_rdma = *text == to_string_view(log_transfer_mode::replication_rdma);
    bool const is_remote_recovery_rdma = *text == to_string_view(log_transfer_mode::remote_recovery_rdma);
    if (is_replication_rdma || is_remote_recovery_rdma) {
#ifndef LIMESTONE_ENABLE_RDMA
        return {false,
            std::string(log_transfer_mode_env_name) + "=" + *text
                + " is specified but this build does not support RDMA (ENABLE_RDMA=OFF)",
            log_transfer_mode::none};
#else
        return {true, {},
            is_replication_rdma ? log_transfer_mode::replication_rdma : log_transfer_mode::remote_recovery_rdma};
#endif
    }
    return {false, std::string(log_transfer_mode_env_name) + " is not a valid mode: " + *text,
        log_transfer_mode::none};
}

log_transfer_mode_parse_result load_log_transfer_mode_from_environment() {
    char const* env = std::getenv(log_transfer_mode_env_name);
    if (env == nullptr) {
        return parse_log_transfer_mode(std::nullopt);
    }
    return parse_log_transfer_mode(std::string{env});
}

} // namespace limestone::internal
