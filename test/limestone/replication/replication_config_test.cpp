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

#include <limits>
#include <sstream>

#include <gtest/gtest.h>

namespace limestone::testing {

using limestone::internal::log_transfer_mode;
using limestone::replication::make_replication_config;
using limestone::replication::parse_rdma_replication_buffer_size_mb;
using limestone::replication::parse_service_id;
using limestone::replication::replication_config;
using limestone::replication::replication_config_input;
using limestone::replication::replication_mode;
using limestone::replication::to_string_view;

// --- value class ---

class replication_config_test : public ::testing::Test {};

TEST_F(replication_config_test, default_construction_disables_replication) {
    replication_config config{};
    EXPECT_EQ(config.mode(), replication_mode::none);
    EXPECT_TRUE(config.handshake_socket_path().empty());
    EXPECT_EQ(config.service_id(), 0U);
}

TEST_F(replication_config_test, equality_compares_all_members) {
    replication_config rdma1{replication_mode::rdma, "/tmp/hs.sock", 100};
    replication_config rdma2{replication_mode::rdma, "/tmp/hs.sock", 100};
    replication_config rdma3{replication_mode::rdma, "/tmp/hs.sock", 101};
    EXPECT_TRUE(rdma1 == rdma2);
    EXPECT_FALSE(rdma1 != rdma2);
    EXPECT_TRUE(rdma1 != rdma3);
    EXPECT_TRUE(replication_config{} == replication_config{});
    EXPECT_TRUE(rdma1 != replication_config{});
}

TEST_F(replication_config_test, to_string_view_covers_all_modes) {
    EXPECT_EQ(to_string_view(replication_mode::none), "none");
    EXPECT_EQ(to_string_view(replication_mode::tcp), "tcp");
    EXPECT_EQ(to_string_view(replication_mode::rdma), "rdma");
    EXPECT_EQ(to_string_view(static_cast<replication_mode>(255)), "unknown");
}

TEST_F(replication_config_test, ostream_operator_writes_mode_name) {
    std::ostringstream oss{};
    oss << replication_mode::rdma;
    EXPECT_EQ(oss.str(), "rdma");
}

TEST_F(replication_config_test, ostream_operator_writes_rdma_settings) {
    std::ostringstream oss{};
    oss << replication_config{replication_mode::rdma, "/tmp/hs.sock", 100};
    EXPECT_NE(oss.str().find("rdma"), std::string::npos);
    EXPECT_NE(oss.str().find("/tmp/hs.sock"), std::string::npos);
    EXPECT_NE(oss.str().find("100"), std::string::npos);
}

// --- semantic validation (make_replication_config) ---

TEST_F(replication_config_test, empty_input_disables_replication) {
    auto result = make_replication_config({});
    EXPECT_TRUE(result.ok);
    EXPECT_TRUE(result.error_message.empty());
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

// When the mode is none, the connection settings are not referred to even if they are given
TEST_F(replication_config_test, mode_none_ignores_connection_settings) {
    replication_config_input input{};
    input.handshake_socket = "/tmp/hs.sock";
    input.service_id = 0;
    input.endpoint_defined = true;
    auto result = make_replication_config(input);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

// The remote recovery is not a replication. The connection settings are not referred to here
TEST_F(replication_config_test, mode_remote_recovery_disables_replication) {
    replication_config_input input{};
    input.mode = log_transfer_mode::remote_recovery_rdma;
    input.handshake_socket = "";
    input.service_id = 0;
    input.endpoint_defined = true;
    auto result = make_replication_config(input);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

TEST_F(replication_config_test, mode_replication_tcp_selects_tcp_mode) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_tcp;
    input.endpoint_defined = true;
    auto result = make_replication_config(input);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::tcp);
    EXPECT_TRUE(result.config.handshake_socket_path().empty());
    EXPECT_EQ(result.config.service_id(), 0U);
}

TEST_F(replication_config_test, tcp_mode_requires_endpoint) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_tcp;
    auto result = make_replication_config(input);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("TCP endpoint"), std::string::npos);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

// In tcp mode the RDMA connection settings are not referred to (an invalid value does not cause a failure)
TEST_F(replication_config_test, tcp_mode_ignores_rdma_settings) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_tcp;
    input.handshake_socket = "";
    input.service_id = 0;
    input.endpoint_defined = true;
    auto result = make_replication_config(input);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::tcp);
    EXPECT_TRUE(result.config.handshake_socket_path().empty());
    EXPECT_EQ(result.config.service_id(), 0U);
}

#ifdef LIMESTONE_ENABLE_RDMA

TEST_F(replication_config_test, mode_replication_rdma_selects_rdma_mode) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_rdma;
    input.handshake_socket = "/tmp/hs.sock";
    input.service_id = 100;
    auto result = make_replication_config(input);
    EXPECT_TRUE(result.ok);
    EXPECT_TRUE(result.error_message.empty());
    EXPECT_EQ(result.config.mode(), replication_mode::rdma);
    EXPECT_EQ(result.config.handshake_socket_path(), "/tmp/hs.sock");
    EXPECT_EQ(result.config.service_id(), 100U);
}

// In rdma mode the TCP connection settings are not referred to
TEST_F(replication_config_test, rdma_mode_ignores_endpoint) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_rdma;
    input.handshake_socket = "/tmp/hs.sock";
    input.service_id = 100;
    input.endpoint_defined = true;
    auto result = make_replication_config(input);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::rdma);
}

TEST_F(replication_config_test, rdma_mode_requires_handshake_socket) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_rdma;
    input.service_id = 100;
    auto result = make_replication_config(input);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("handshake socket"), std::string::npos);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

TEST_F(replication_config_test, rdma_mode_requires_service_id) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_rdma;
    input.handshake_socket = "/tmp/hs.sock";
    auto result = make_replication_config(input);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("service_id"), std::string::npos);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

TEST_F(replication_config_test, empty_socket_path_is_rejected) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_rdma;
    input.handshake_socket = "";
    input.service_id = 100;
    auto result = make_replication_config(input);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("empty"), std::string::npos);
}

TEST_F(replication_config_test, reserved_service_ids_are_rejected) {
    for (std::uint64_t value : {std::uint64_t{0}, std::numeric_limits<std::uint64_t>::max()}) {
        replication_config_input input{};
        input.mode = log_transfer_mode::replication_rdma;
        input.handshake_socket = "/tmp/hs.sock";
        input.service_id = value;
        auto result = make_replication_config(input);
        EXPECT_FALSE(result.ok) << "value: " << value;
        EXPECT_NE(result.error_message.find("reserved"), std::string::npos) << "value: " << value;
    }
}

TEST_F(replication_config_test, boundary_service_ids_are_accepted) {
    for (std::uint64_t value : {std::uint64_t{1}, std::numeric_limits<std::uint64_t>::max() - 1}) {
        replication_config_input input{};
        input.mode = log_transfer_mode::replication_rdma;
        input.handshake_socket = "/tmp/hs.sock";
        input.service_id = value;
        auto result = make_replication_config(input);
        EXPECT_TRUE(result.ok) << "value: " << value;
        EXPECT_EQ(result.config.service_id(), value);
    }
}

#else // LIMESTONE_ENABLE_RDMA

TEST_F(replication_config_test, rdma_mode_is_rejected_without_rdma_build) {
    replication_config_input input{};
    input.mode = log_transfer_mode::replication_rdma;
    input.handshake_socket = "/tmp/hs.sock";
    input.service_id = 100;
    auto result = make_replication_config(input);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("ENABLE_RDMA=OFF"), std::string::npos);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

#endif // LIMESTONE_ENABLE_RDMA

// --- parse_rdma_replication_buffer_size_mb ---

// When the size is not given, it is the default of 1 MiB (256 slots)
TEST_F(replication_config_test, buffer_size_default_is_1_mib) {
    auto result = parse_rdma_replication_buffer_size_mb(std::nullopt);
    EXPECT_TRUE(result.ok);
    EXPECT_TRUE(result.error_message.empty());
    EXPECT_EQ(result.slot_count, 256U);
}

// The size given in MiB is converted into the number of slots (4 KiB each)
TEST_F(replication_config_test, buffer_size_is_converted_to_slots) {
    EXPECT_EQ(parse_rdma_replication_buffer_size_mb(std::string{"1"}).slot_count, 256U);
    EXPECT_EQ(parse_rdma_replication_buffer_size_mb(std::string{"4"}).slot_count, 1024U);
    EXPECT_EQ(parse_rdma_replication_buffer_size_mb(std::string{"64"}).slot_count, 16384U);
    EXPECT_EQ(parse_rdma_replication_buffer_size_mb(std::string{"007"}).slot_count, 1792U);
}

// The upper limit is the range where the number of slots fits in a signed 32-bit integer
TEST_F(replication_config_test, buffer_size_upper_boundary) {
    auto accepted = parse_rdma_replication_buffer_size_mb(std::string{"8388607"});
    EXPECT_TRUE(accepted.ok);
    EXPECT_EQ(accepted.slot_count, 2147483392U);

    auto rejected = parse_rdma_replication_buffer_size_mb(std::string{"8388608"});
    EXPECT_FALSE(rejected.ok);
    EXPECT_EQ(rejected.slot_count, 0U);
}

TEST_F(replication_config_test, buffer_size_rejects_invalid_values) {
    for (char const* text : {"", " ", "0", "-1", "+1", "1 ", " 1", "1.5", "abc", "4abc", "0x10",
                             "99999999999999999999999999"}) {
        auto result = parse_rdma_replication_buffer_size_mb(std::string{text});
        EXPECT_FALSE(result.ok) << "value: '" << text << "'";
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB"), std::string::npos)
            << "value: '" << text << "'";
        EXPECT_EQ(result.slot_count, 0U) << "value: '" << text << "'";
    }
}

// --- parse_service_id ---

TEST_F(replication_config_test, parse_service_id_accepts_plain_decimal) {
    EXPECT_EQ(parse_service_id("1"), std::uint64_t{1});
    EXPECT_EQ(parse_service_id("100"), std::uint64_t{100});
    EXPECT_EQ(parse_service_id("18446744073709551615"),
        std::numeric_limits<std::uint64_t>::max());
}

TEST_F(replication_config_test, parse_service_id_rejects_malformed_input) {
    for (char const* value : {"", "abc", "12x", " 12", "12 ", "+12", "-1", "0x10",
            "18446744073709551616"}) {
        EXPECT_EQ(parse_service_id(value), std::nullopt) << "value: '" << value << "'";
    }
}

} // namespace limestone::testing
