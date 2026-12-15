/*
 * Copyright 2025-2026 Project Tsurugi.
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
#include <gtest/gtest.h>
#include <cstdlib>
#include "datastore_impl.h"
#include "test_log_transfer_environment.h"

namespace limestone::api {

using limestone::api::datastore_impl;

class replication_flag_test : public ::testing::Test {
protected:
    // The copy of the values of the environment variables given to the datastore (instead of setenv)
    limestone::testing::test_log_transfer_environment log_transfer_environment_{};

    // Sets the settings of RDMA replication mode (the socket is not opened)
    void set_rdma_replication_mode() {
        log_transfer_environment_.log_transfer_mode = "replication-rdma";
        log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
        log_transfer_environment_.rdma_service_id = "100";
    }
};

TEST_F(replication_flag_test, initial_has_no_replica_when_env_not_set) {
    datastore_impl datastore;
    EXPECT_FALSE(datastore.has_replica());
    EXPECT_FALSE(datastore.has_tcp_replication_endpoint());
}

// Right after the construction the replica does not exist even with a valid endpoint. It comes to exist when
// the connection is established
TEST_F(replication_flag_test, initial_has_no_replica_even_with_valid_endpoint) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:1234";
    datastore_impl datastore;
    EXPECT_FALSE(datastore.has_replica());
    EXPECT_TRUE(datastore.has_tcp_replication_endpoint());
}

TEST_F(replication_flag_test, initial_has_no_replica_when_invalid_endpoint) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "invalid://endpoint";
    datastore_impl datastore;
    EXPECT_FALSE(datastore.has_replica());
    EXPECT_FALSE(datastore.has_tcp_replication_endpoint());
}

// Even with an endpoint, the settings are not to create the connection unless the mode is TCP replication
TEST_F(replication_flag_test, tcp_replication_endpoint_requires_tcp_mode) {
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:1234";
    datastore_impl datastore;
    EXPECT_FALSE(datastore.has_replica());
    EXPECT_FALSE(datastore.has_tcp_replication_endpoint());
}

TEST_F(replication_flag_test, async_flags_default_are_false) {
    datastore_impl ds;
    EXPECT_FALSE(ds.is_async_session_close_enabled());
    EXPECT_FALSE(ds.is_async_group_commit_enabled());
}

TEST_F(replication_flag_test, async_session_close_flag_enabled) {
    log_transfer_environment_.async_session_close = "1";
    datastore_impl ds;
    EXPECT_TRUE(ds.is_async_session_close_enabled());
    EXPECT_FALSE(ds.is_async_group_commit_enabled());
}

TEST_F(replication_flag_test, async_group_commit_flag_enabled) {
    log_transfer_environment_.async_group_commit = "1";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_async_session_close_enabled());
    EXPECT_TRUE(ds.is_async_group_commit_enabled());
}

TEST_F(replication_flag_test, async_both_flags_enabled) {
    log_transfer_environment_.async_session_close = "1";
    log_transfer_environment_.async_group_commit = "1";
    datastore_impl ds;
    EXPECT_TRUE(ds.is_async_session_close_enabled());
    EXPECT_TRUE(ds.is_async_group_commit_enabled());
}

// The size of the send buffer is not referred to unless the mode is RDMA replication (even if the value is invalid)
TEST_F(replication_flag_test, rdma_is_disabled_without_rdma_mode) {
    log_transfer_environment_.rdma_replication_buffer_size_mb = "abc";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_buffer_size_is_ignored_in_tcp_mode) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:1234";
    for (char const* text : {"4", "abc"}) {
        log_transfer_environment_.rdma_replication_buffer_size_mb = text;
        datastore_impl ds;
        EXPECT_FALSE(ds.is_rdma_enabled()) << "value: " << text;
        EXPECT_FALSE(ds.rdma_slot_count().has_value()) << "value: " << text;
    }
}

// An endpoint whose port number is out of range is an invalid endpoint (the construction does not throw)
TEST_F(replication_flag_test, out_of_range_port_is_an_invalid_endpoint) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    for (char const* text : {"tcp://localhost:65536", "tcp://localhost:99999999999"}) {
        log_transfer_environment_.tcp_endpoint = text;
        EXPECT_NO_THROW({
            datastore_impl datastore;
            EXPECT_FALSE(datastore.has_tcp_replication_endpoint()) << "value: " << text;
        }) << "value: " << text;
    }
}

#ifdef LIMESTONE_ENABLE_RDMA

// When the size is not given, it is the default of 1 MiB (256 slots)
TEST_F(replication_flag_test, rdma_mode_default_buffer_size_is_1_mib) {
    set_rdma_replication_mode();
    datastore_impl ds;
    EXPECT_TRUE(ds.is_rdma_enabled());
    ASSERT_TRUE(ds.rdma_slot_count().has_value());
    EXPECT_EQ(ds.rdma_slot_count().value(), 256);
}

// The size given in MiB is converted into the number of slots (4 KiB each)
TEST_F(replication_flag_test, rdma_mode_buffer_size_is_converted_to_slots) {
    set_rdma_replication_mode();
    log_transfer_environment_.rdma_replication_buffer_size_mb = "4";
    datastore_impl ds;
    EXPECT_TRUE(ds.is_rdma_enabled());
    ASSERT_TRUE(ds.rdma_slot_count().has_value());
    EXPECT_EQ(ds.rdma_slot_count().value(), 1024);
}

TEST_F(replication_flag_test, rdma_mode_invalid_buffer_size_disables_rdma) {
    set_rdma_replication_mode();
    log_transfer_environment_.rdma_replication_buffer_size_mb = "abc";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
    EXPECT_FALSE(ds.get_rdma_replication_buffer_size_result().ok);
}

#endif // LIMESTONE_ENABLE_RDMA

}  // namespace limestone::api
