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

#include <array>
#include <cstdlib>

#include <gtest/gtest.h>

#include "log_transfer_environment.h"

namespace limestone::testing {

using limestone::internal::log_transfer_environment;
using limestone::internal::read_log_transfer_environment;

// Sets the environment variables for real and checks the reading.
// This test does not create a datastore. There is no background thread, so calling setenv does not race with getenv
class log_transfer_environment_test : public ::testing::Test {
protected:
    static constexpr std::array<char const*, 10> names{
        "TSURUGI_LOG_TRANSFER_MODE",
        "TSURUGI_RDMA_HANDSHAKE_SOCKET",
        "TSURUGI_RDMA_SERVICE_ID",
        "TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB",
        "TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS",
        "TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB",
        "TSURUGI_RDMA_RECOVERY_CHANNELS",
        "TSURUGI_TCP_ENDPOINT",
        "REPLICATION_ASYNC_SESSION_CLOSE",
        "REPLICATION_ASYNC_GROUP_COMMIT",
    };

    void SetUp() override {
        clear_environment();
    }

    void TearDown() override {
        clear_environment();
    }

    static void clear_environment() {
        for (char const* name : names) {
            unsetenv(name);
        }
    }
};

TEST_F(log_transfer_environment_test, unset_variables_are_nullopt) {
    log_transfer_environment environment = read_log_transfer_environment();
    EXPECT_FALSE(environment.log_transfer_mode.has_value());
    EXPECT_FALSE(environment.rdma_handshake_socket.has_value());
    EXPECT_FALSE(environment.rdma_service_id.has_value());
    EXPECT_FALSE(environment.rdma_replication_buffer_size_mb.has_value());
    EXPECT_FALSE(environment.rdma_recovery_io_timeout_ms.has_value());
    EXPECT_FALSE(environment.rdma_recovery_buffer_size_mb.has_value());
    EXPECT_FALSE(environment.rdma_recovery_channels.has_value());
    EXPECT_FALSE(environment.tcp_endpoint.has_value());
    EXPECT_FALSE(environment.async_session_close.has_value());
    EXPECT_FALSE(environment.async_group_commit.has_value());
}

// Each environment variable is read into its own member (none is mixed up)
TEST_F(log_transfer_environment_test, each_variable_is_read_into_its_member) {
    setenv("TSURUGI_LOG_TRANSFER_MODE", "mode", 1);
    setenv("TSURUGI_RDMA_HANDSHAKE_SOCKET", "socket", 1);
    setenv("TSURUGI_RDMA_SERVICE_ID", "service_id", 1);
    setenv("TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB", "buffer_size", 1);
    setenv("TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS", "io_timeout", 1);
    setenv("TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB", "recovery_buffer_size", 1);
    setenv("TSURUGI_RDMA_RECOVERY_CHANNELS", "channels", 1);
    setenv("TSURUGI_TCP_ENDPOINT", "endpoint", 1);
    setenv("REPLICATION_ASYNC_SESSION_CLOSE", "session_close", 1);
    setenv("REPLICATION_ASYNC_GROUP_COMMIT", "group_commit", 1);

    log_transfer_environment environment = read_log_transfer_environment();
    EXPECT_EQ(environment.log_transfer_mode, "mode");
    EXPECT_EQ(environment.rdma_handshake_socket, "socket");
    EXPECT_EQ(environment.rdma_service_id, "service_id");
    EXPECT_EQ(environment.rdma_replication_buffer_size_mb, "buffer_size");
    EXPECT_EQ(environment.rdma_recovery_io_timeout_ms, "io_timeout");
    EXPECT_EQ(environment.rdma_recovery_buffer_size_mb, "recovery_buffer_size");
    EXPECT_EQ(environment.rdma_recovery_channels, "channels");
    EXPECT_EQ(environment.tcp_endpoint, "endpoint");
    EXPECT_EQ(environment.async_session_close, "session_close");
    EXPECT_EQ(environment.async_group_commit, "group_commit");
}

// A variable set to an empty value is the empty string, distinguished from a variable that is not set
TEST_F(log_transfer_environment_test, empty_value_is_distinguished_from_unset) {
    setenv("TSURUGI_LOG_TRANSFER_MODE", "", 1);
    setenv("REPLICATION_ASYNC_SESSION_CLOSE", "", 1);

    log_transfer_environment environment = read_log_transfer_environment();
    ASSERT_TRUE(environment.log_transfer_mode.has_value());
    EXPECT_TRUE(environment.log_transfer_mode->empty());
    ASSERT_TRUE(environment.async_session_close.has_value());
    EXPECT_FALSE(environment.async_group_commit.has_value());
}

} // namespace limestone::testing
