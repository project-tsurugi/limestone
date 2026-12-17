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
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include <gtest/gtest.h>

#include <log_transfer_environment.h>
#include <remote_recovery/startup_file_transfer_settings.h>

namespace limestone::testing {

using limestone::internal::load_startup_file_transfer_settings;
using limestone::internal::log_transfer_environment;
using limestone::internal::parse_rdma_recovery_io_timeout_ms;
using limestone::internal::rdma_recovery_io_timeout_parse_result;
using limestone::internal::startup_file_transfer_settings_parse_result;

namespace {

// Builds a copy of the values of environment variables that passes the validation
log_transfer_environment valid_environment() {
    log_transfer_environment environment{};
    environment.rdma_handshake_socket = "/tmp/handshake.sock";
    environment.rdma_service_id = "42";
    return environment;
}

} // namespace

// The I/O timeout is the default value, 60000 milliseconds, when it is not given.
TEST(startup_file_transfer_settings_test, io_timeout_defaults_to_60000_ms) {
    rdma_recovery_io_timeout_parse_result result = parse_rdma_recovery_io_timeout_ms(std::nullopt);

    EXPECT_TRUE(result.ok) << result.error_message;
    EXPECT_EQ(result.io_timeout, std::chrono::milliseconds{60000});
}

// The I/O timeout accepts the lower limit 1 and the upper limit 2147483647.
TEST(startup_file_transfer_settings_test, io_timeout_accepts_the_bounds) {
    rdma_recovery_io_timeout_parse_result lower = parse_rdma_recovery_io_timeout_ms(std::string{"1"});
    rdma_recovery_io_timeout_parse_result upper = parse_rdma_recovery_io_timeout_ms(std::string{"2147483647"});

    EXPECT_TRUE(lower.ok) << lower.error_message;
    EXPECT_EQ(lower.io_timeout, std::chrono::milliseconds{1});
    EXPECT_TRUE(upper.ok) << upper.error_message;
    EXPECT_EQ(upper.io_timeout, std::chrono::milliseconds{2147483647});
}

// The I/O timeout rejects values out of the range (0, the upper limit + 1, a value that does not fit in 64 bits).
TEST(startup_file_transfer_settings_test, io_timeout_rejects_out_of_range_values) {
    for (char const* text : {"0", "2147483648", "99999999999999999999999"}) {
        rdma_recovery_io_timeout_parse_result result = parse_rdma_recovery_io_timeout_ms(std::string{text});

        EXPECT_FALSE(result.ok) << text;
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS"), std::string::npos) << text;
        EXPECT_EQ(result.io_timeout, std::chrono::milliseconds{0}) << text;
    }
}

// The I/O timeout rejects values with characters other than digits (empty, sign, space, fraction, unit).
TEST(startup_file_transfer_settings_test, io_timeout_rejects_non_digit_values) {
    for (char const* text : {"", "-1", "+1", " 1", "1 ", "1.5", "60s", "abc"}) {
        rdma_recovery_io_timeout_parse_result result = parse_rdma_recovery_io_timeout_ms(std::string{text});

        EXPECT_FALSE(result.ok) << "'" << text << "'";
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS"), std::string::npos)
            << "'" << text << "'";
    }
}

// The settings are loaded when the socket path and the service_id are given. The I/O timeout is the default.
TEST(startup_file_transfer_settings_test, load_reads_the_settings) {
    startup_file_transfer_settings_parse_result result = load_startup_file_transfer_settings(valid_environment());

    EXPECT_TRUE(result.ok) << result.error_message;
    EXPECT_EQ(result.settings.handshake_socket, "/tmp/handshake.sock");
    EXPECT_EQ(result.settings.service_id, 42U);
    EXPECT_EQ(result.settings.io_timeout, std::chrono::milliseconds{60000});
}

// The I/O timeout is read when it is given.
TEST(startup_file_transfer_settings_test, load_reads_the_given_io_timeout) {
    log_transfer_environment environment = valid_environment();
    environment.rdma_recovery_io_timeout_ms = "1500";

    startup_file_transfer_settings_parse_result result = load_startup_file_transfer_settings(environment);

    EXPECT_TRUE(result.ok) << result.error_message;
    EXPECT_EQ(result.settings.io_timeout, std::chrono::milliseconds{1500});
}

// Loading fails when the socket path is not set or empty.
TEST(startup_file_transfer_settings_test, load_fails_without_a_handshake_socket) {
    log_transfer_environment unset = valid_environment();
    unset.rdma_handshake_socket = std::nullopt;
    log_transfer_environment empty = valid_environment();
    empty.rdma_handshake_socket = "";

    for (log_transfer_environment const& environment : {unset, empty}) {
        startup_file_transfer_settings_parse_result result = load_startup_file_transfer_settings(environment);

        EXPECT_FALSE(result.ok);
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_HANDSHAKE_SOCKET"), std::string::npos);
    }
}

// Loading fails when the service_id is not set, is not a decimal integer, or is a reserved value (0 and the
// maximum value of uint64).
TEST(startup_file_transfer_settings_test, load_fails_with_an_invalid_service_id) {
    log_transfer_environment unset = valid_environment();
    unset.rdma_service_id = std::nullopt;
    startup_file_transfer_settings_parse_result unset_result = load_startup_file_transfer_settings(unset);
    EXPECT_FALSE(unset_result.ok);
    EXPECT_NE(unset_result.error_message.find("TSURUGI_RDMA_SERVICE_ID"), std::string::npos);

    for (char const* text : {"", "abc", "-1", "0", "18446744073709551615", "18446744073709551616"}) {
        log_transfer_environment environment = valid_environment();
        environment.rdma_service_id = text;

        startup_file_transfer_settings_parse_result result = load_startup_file_transfer_settings(environment);

        EXPECT_FALSE(result.ok) << "'" << text << "'";
        EXPECT_NE(result.error_message.find("TSURUGI_RDMA_SERVICE_ID"), std::string::npos) << "'" << text << "'";
    }
}

// The service_id accepts the neighbors of the reserved values (1 and the maximum value of uint64 - 1).
TEST(startup_file_transfer_settings_test, load_accepts_the_bounds_of_the_service_id) {
    log_transfer_environment lower = valid_environment();
    lower.rdma_service_id = "1";
    log_transfer_environment upper = valid_environment();
    upper.rdma_service_id = "18446744073709551614";

    startup_file_transfer_settings_parse_result lower_result = load_startup_file_transfer_settings(lower);
    startup_file_transfer_settings_parse_result upper_result = load_startup_file_transfer_settings(upper);

    EXPECT_TRUE(lower_result.ok) << lower_result.error_message;
    EXPECT_EQ(lower_result.settings.service_id, 1U);
    EXPECT_TRUE(upper_result.ok) << upper_result.error_message;
    EXPECT_EQ(upper_result.settings.service_id, 18446744073709551614ULL);
}

// Loading fails when the I/O timeout is invalid, even if the socket path and the service_id are valid.
TEST(startup_file_transfer_settings_test, load_fails_with_an_invalid_io_timeout) {
    log_transfer_environment environment = valid_environment();
    environment.rdma_recovery_io_timeout_ms = "0";

    startup_file_transfer_settings_parse_result result = load_startup_file_transfer_settings(environment);

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS"), std::string::npos);
}

} // namespace limestone::testing
