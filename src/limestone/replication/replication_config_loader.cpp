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
#include <replication/replication_config_loader.h>

#include <cerrno>
#include <cstdlib>
#include <limits>
#include <utility>

namespace limestone::replication {

namespace {

constexpr char const* service_id_env_name = "TSURUGI_RDMA_SERVICE_ID";
constexpr char const* rdma_replication_buffer_size_mb_env_name = "TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB";

replication_config_parse_result fail(std::string message) {
    return {false, std::move(message), replication_config{}};
}

replication_config_parse_result succeed(replication_config config) {
    return {true, {}, std::move(config)};
}

} // namespace

replication_config_parse_result make_replication_config(replication_config_input const& input) {
    if (input.mode == internal::log_transfer_mode::replication_tcp) {
        if (!input.endpoint_defined) {
            return fail("a TCP endpoint must be configured in TCP replication mode");
        }
        return succeed(replication_config{replication_mode::tcp, {}, 0});
    }
    if (input.mode != internal::log_transfer_mode::replication_rdma) {
        return succeed(replication_config{});
    }
#ifndef LIMESTONE_ENABLE_RDMA
    return fail("RDMA replication mode is specified but this build does not support RDMA "
        "(ENABLE_RDMA=OFF)");
#else
    if (!input.handshake_socket.has_value()) {
        return fail("a handshake socket must be configured in RDMA replication mode");
    }
    if (input.handshake_socket->empty()) {
        return fail("the configured handshake socket path is empty");
    }
    if (!input.service_id.has_value()) {
        return fail("a service_id must be configured in RDMA replication mode");
    }
    // 0 and uint64 max are reserved by rdma-comm-lib and cannot be used.
    if (*input.service_id == 0
        || *input.service_id == std::numeric_limits<std::uint64_t>::max()) {
        return fail("the configured service_id is a reserved value (0 or uint64 max): "
            + std::to_string(*input.service_id));
    }
    return succeed(
        replication_config{replication_mode::rdma, *input.handshake_socket, *input.service_id});
#endif
}

std::optional<std::uint64_t> parse_service_id(std::string const& text) {
    if (text.empty()) {
        return std::nullopt;
    }
    if (text.find_first_not_of("0123456789") != std::string::npos) {
        return std::nullopt;
    }
    errno = 0;
    std::uint64_t const parsed = std::strtoull(text.c_str(), nullptr, 10);
    if (errno == ERANGE) {
        return std::nullopt;
    }
    return parsed;
}

rdma_replication_buffer_size_parse_result parse_rdma_replication_buffer_size_mb(
    std::optional<std::string> const& text) {
    if (!text.has_value()) {
        return {true, {}, default_rdma_replication_buffer_size_mb * rdma_slots_per_mib};
    }
    constexpr std::uint64_t max_size_mb =
        static_cast<std::uint64_t>(std::numeric_limits<std::int32_t>::max()) / rdma_slots_per_mib;
    std::string const prefix = std::string(rdma_replication_buffer_size_mb_env_name) + " ";
    if (text->empty() || text->find_first_not_of("0123456789") != std::string::npos) {
        return {false, prefix + "is not a valid decimal integer: " + *text, 0};
    }
    errno = 0;
    std::uint64_t const size_mb = std::strtoull(text->c_str(), nullptr, 10);
    if (errno == ERANGE || size_mb < 1 || size_mb > max_size_mb) {
        return {false, prefix + "must be 1.." + std::to_string(max_size_mb) + ": " + *text, 0};
    }
    return {true, {}, static_cast<std::uint32_t>(size_mb * rdma_slots_per_mib)};
}

replication_config_parse_result load_replication_config_from_environment(
    internal::log_transfer_environment const& environment, internal::log_transfer_mode mode) {
    replication_config_input input{};
    input.mode = mode;

    // The values the mode does not refer to are not used (an invalid value does not cause a failure)
    if (mode == internal::log_transfer_mode::replication_rdma) {
        input.handshake_socket = environment.rdma_handshake_socket;
        if (environment.rdma_service_id.has_value()) {
            auto parsed = parse_service_id(*environment.rdma_service_id);
            if (!parsed.has_value()) {
                return fail(std::string(service_id_env_name)
                    + " is not a valid unsigned 64-bit decimal integer: " + *environment.rdma_service_id);
            }
            input.service_id = parsed;
        }
    }
    if (mode == internal::log_transfer_mode::replication_tcp) {
        input.endpoint_defined = environment.tcp_endpoint.has_value();
    }

    return make_replication_config(input);
}

} // namespace limestone::replication
