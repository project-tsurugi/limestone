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
// log_sender is compiled only on a build with RDMA support
#ifdef LIMESTONE_ENABLE_RDMA

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <log_transfer_environment.h>
#include <remote_recovery/log_sender_settings.h>

namespace limestone::testing {

using limestone::internal::load_log_sender_settings;
using limestone::internal::log_sender_settings_parse_result;
using limestone::internal::log_transfer_environment;
using limestone::internal::parse_rdma_recovery_buffer_size_mb;
using limestone::internal::parse_rdma_recovery_channels;
using limestone::internal::rdma_recovery_buffer_size_parse_result;
using limestone::internal::rdma_recovery_channels_parse_result;

namespace {

// Builds a copy of the values of environment variables that passes the validation
log_transfer_environment valid_environment() {
    log_transfer_environment environment{};
    environment.log_transfer_mode = "remote-recovery-rdma";
    environment.rdma_handshake_socket = "/tmp/handshake.sock";
    environment.rdma_service_id = "42";
    return environment;
}

} // namespace

// The size of the receive buffer is the default value, 64 MiB, when it is not given.
TEST(log_sender_settings_test, buffer_size_defaults_to_64_mb) {
    rdma_recovery_buffer_size_parse_result result = parse_rdma_recovery_buffer_size_mb(std::nullopt);

    EXPECT_TRUE(result.ok) << result.error_message;
    EXPECT_EQ(result.size_mb, 64U);
}

// The size of the receive buffer accepts the lower limit 1 and the upper limit 2147483647.
TEST(log_sender_settings_test, buffer_size_accepts_the_bounds) {
    rdma_recovery_buffer_size_parse_result lower = parse_rdma_recovery_buffer_size_mb(std::string{"1"});
    rdma_recovery_buffer_size_parse_result upper = parse_rdma_recovery_buffer_size_mb(std::string{"2147483647"});

    EXPECT_TRUE(lower.ok) << lower.error_message;
    EXPECT_EQ(lower.size_mb, 1U);
    EXPECT_TRUE(upper.ok) << upper.error_message;
    EXPECT_EQ(upper.size_mb, 2147483647U);
}

// The size of the receive buffer rejects values out of the range and values with characters other than digits.
// The message contains the name of the environment variable.
TEST(log_sender_settings_test, buffer_size_rejects_invalid_values) {
    for (char const* text : {"0", "2147483648", "99999999999999999999999", "", "-1", "+1", " 1", "1.5", "64MB"}) {
        rdma_recovery_buffer_size_parse_result result = parse_rdma_recovery_buffer_size_mb(std::string{text});

        EXPECT_FALSE(result.ok) << "text=" << text;
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB"), std::string::npos)
            << result.error_message;
        EXPECT_EQ(result.size_mb, 0U);
    }
}

// The number of transfer channels is the default value, 4, when it is not given.
TEST(log_sender_settings_test, channels_default_to_4) {
    rdma_recovery_channels_parse_result result = parse_rdma_recovery_channels(std::nullopt);

    EXPECT_TRUE(result.ok) << result.error_message;
    EXPECT_EQ(result.channel_count, 4U);
}

// The number of transfer channels accepts the lower limit 1 and the upper limit 2147483647.
TEST(log_sender_settings_test, channels_accept_the_bounds) {
    rdma_recovery_channels_parse_result lower = parse_rdma_recovery_channels(std::string{"1"});
    rdma_recovery_channels_parse_result upper = parse_rdma_recovery_channels(std::string{"2147483647"});

    EXPECT_TRUE(lower.ok) << lower.error_message;
    EXPECT_EQ(lower.channel_count, 1U);
    EXPECT_TRUE(upper.ok) << upper.error_message;
    EXPECT_EQ(upper.channel_count, 2147483647U);
}

// The number of transfer channels rejects values out of the range and values with characters other than digits.
// The message contains the name of the environment variable.
TEST(log_sender_settings_test, channels_reject_invalid_values) {
    for (char const* text : {"0", "2147483648", "99999999999999999999999", "", "-1", "+1", " 1", "1.5", "4ch"}) {
        rdma_recovery_channels_parse_result result = parse_rdma_recovery_channels(std::string{text});

        EXPECT_FALSE(result.ok) << "text=" << text;
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_RECOVERY_CHANNELS"), std::string::npos)
            << result.error_message;
        EXPECT_EQ(result.channel_count, 0U);
    }
}

// The settings are loaded when the mode, the socket path, and the service_id are given. The other values are
// the defaults, and the log directory is the one given as the argument.
TEST(log_sender_settings_test, load_reads_the_required_values_and_uses_the_defaults) {
    log_sender_settings_parse_result result = load_log_sender_settings(valid_environment(), "/path/to/log_dir");

    ASSERT_TRUE(result.ok) << result.error_message;
    EXPECT_TRUE(result.error_message.empty());
    EXPECT_EQ(result.settings.log_dir, boost::filesystem::path{"/path/to/log_dir"});
    EXPECT_EQ(result.settings.connection.handshake_socket, "/tmp/handshake.sock");
    EXPECT_EQ(result.settings.connection.service_id, 42U);
    EXPECT_EQ(result.settings.connection.io_timeout, std::chrono::milliseconds{60000});
    EXPECT_EQ(result.settings.buffer_size_mb, 64U);
    EXPECT_EQ(result.settings.channel_count, 4U);
    EXPECT_EQ(result.settings.keepalive_interval, std::chrono::milliseconds{5000});
    EXPECT_EQ(result.settings.keepalive_ack_timeout, std::chrono::milliseconds{30000});
}

// The I/O timeout, the size of the receive buffer, and the number of transfer channels are read when given.
TEST(log_sender_settings_test, load_reads_the_optional_values) {
    log_transfer_environment environment = valid_environment();
    environment.rdma_recovery_io_timeout_ms = "1500";
    environment.rdma_recovery_buffer_size_mb = "16";
    environment.rdma_recovery_channels = "8";

    log_sender_settings_parse_result result = load_log_sender_settings(environment, "/path/to/log_dir");

    ASSERT_TRUE(result.ok) << result.error_message;
    EXPECT_EQ(result.settings.connection.io_timeout, std::chrono::milliseconds{1500});
    EXPECT_EQ(result.settings.buffer_size_mb, 16U);
    EXPECT_EQ(result.settings.channel_count, 8U);
}

// Loading fails when the mode is not set, is not remote-recovery-rdma, or is an invalid value.
TEST(log_sender_settings_test, load_fails_unless_the_mode_is_remote_recovery_rdma) {
    for (std::optional<std::string> const& mode : {
             std::optional<std::string>{}, std::optional<std::string>{"replication-rdma"},
             std::optional<std::string>{"replication-tcp"}, std::optional<std::string>{"unknown"},
             std::optional<std::string>{""}}) {
        log_transfer_environment environment = valid_environment();
        environment.log_transfer_mode = mode;

        log_sender_settings_parse_result result = load_log_sender_settings(environment, "/path/to/log_dir");

        EXPECT_FALSE(result.ok) << "mode=" << mode.value_or("(not set)");
        EXPECT_NE(result.error_message.find("TSURUGI_LOG_TRANSFER_MODE"), std::string::npos)
            << result.error_message;
    }
}

// Loading fails when the connection settings (the socket path, the service_id, the I/O timeout) are invalid.
TEST(log_sender_settings_test, load_fails_with_invalid_connection_settings) {
    log_transfer_environment no_socket = valid_environment();
    no_socket.rdma_handshake_socket = std::nullopt;
    log_transfer_environment bad_service_id = valid_environment();
    bad_service_id.rdma_service_id = "0";
    log_transfer_environment bad_io_timeout = valid_environment();
    bad_io_timeout.rdma_recovery_io_timeout_ms = "0";

    log_sender_settings_parse_result no_socket_result = load_log_sender_settings(no_socket, "/path/to/log_dir");
    log_sender_settings_parse_result bad_service_id_result =
        load_log_sender_settings(bad_service_id, "/path/to/log_dir");
    log_sender_settings_parse_result bad_io_timeout_result =
        load_log_sender_settings(bad_io_timeout, "/path/to/log_dir");

    EXPECT_FALSE(no_socket_result.ok);
    EXPECT_NE(no_socket_result.error_message.find("TSURUGI_RDMA_HANDSHAKE_SOCKET"), std::string::npos)
        << no_socket_result.error_message;
    EXPECT_FALSE(bad_service_id_result.ok);
    EXPECT_NE(bad_service_id_result.error_message.find("TSURUGI_RDMA_SERVICE_ID"), std::string::npos)
        << bad_service_id_result.error_message;
    EXPECT_FALSE(bad_io_timeout_result.ok);
    EXPECT_NE(bad_io_timeout_result.error_message.find("TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS"), std::string::npos)
        << bad_io_timeout_result.error_message;
}

// Loading fails when the size of the receive buffer or the number of transfer channels is invalid, even if
// the other values are valid.
TEST(log_sender_settings_test, load_fails_with_invalid_buffer_size_or_channels) {
    log_transfer_environment bad_buffer_size = valid_environment();
    bad_buffer_size.rdma_recovery_buffer_size_mb = "0";
    log_transfer_environment bad_channels = valid_environment();
    bad_channels.rdma_recovery_channels = "x";

    log_sender_settings_parse_result bad_buffer_size_result =
        load_log_sender_settings(bad_buffer_size, "/path/to/log_dir");
    log_sender_settings_parse_result bad_channels_result = load_log_sender_settings(bad_channels, "/path/to/log_dir");

    EXPECT_FALSE(bad_buffer_size_result.ok);
    EXPECT_NE(bad_buffer_size_result.error_message.find("TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB"), std::string::npos)
        << bad_buffer_size_result.error_message;
    EXPECT_FALSE(bad_channels_result.ok);
    EXPECT_NE(bad_channels_result.error_message.find("TSURUGI_RDMA_RECOVERY_CHANNELS"), std::string::npos)
        << bad_channels_result.error_message;
}

} // namespace limestone::testing

#endif // LIMESTONE_ENABLE_RDMA
