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
    // datastore へ渡す、環境変数の値の写し (setenv の代わり)
    limestone::testing::test_log_transfer_environment log_transfer_environment_{};
};

TEST_F(replication_flag_test, initial_has_no_replica_when_env_not_set) {
    datastore_impl datastore;
    EXPECT_FALSE(datastore.has_replica());
    EXPECT_FALSE(datastore.has_tcp_replication_endpoint());
}

// 構築の直後は、エンドポイントが有効でも、レプリカは「ない」。接続の確立に成功した時点で「ある」になる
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

// エンドポイントがあっても、tcp モードのレプリケーションでなければ、接続を作る設定にならない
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

TEST_F(replication_flag_test, rdma_flag_not_set_disables_rdma) {
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_enabled_with_valid_value) {
    log_transfer_environment_.rdma_slots = "1024";
    datastore_impl ds;
    ASSERT_TRUE(ds.rdma_slot_count().has_value());
    EXPECT_TRUE(ds.is_rdma_enabled());
    EXPECT_EQ(ds.rdma_slot_count().value(), 1024);
}

TEST_F(replication_flag_test, rdma_flag_invalid_non_numeric_disables_rdma) {
    log_transfer_environment_.rdma_slots = "invalid";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_invalid_zero_disables_rdma) {
    log_transfer_environment_.rdma_slots = "0";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_invalid_negative_disables_rdma) {
    log_transfer_environment_.rdma_slots = "-1";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_invalid_overflow_disables_rdma) {
    log_transfer_environment_.rdma_slots = "2147483648"; // INT32_MAX + 1
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_upper_boundary_valid) {
    log_transfer_environment_.rdma_slots = "2147483647"; // INT32_MAX
    datastore_impl ds;
    ASSERT_TRUE(ds.is_rdma_enabled());
    ASSERT_TRUE(ds.rdma_slot_count().has_value());
    EXPECT_EQ(ds.rdma_slot_count().value(), 2147483647);
}

TEST_F(replication_flag_test, rdma_flag_invalid_trailing_characters_disables_rdma) {
    log_transfer_environment_.rdma_slots = "1024abc";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_invalid_erange_disables_rdma) {
    // A very large number to trigger ERANGE from strtoll
    log_transfer_environment_.rdma_slots = "9999999999999999999999999999";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_invalid_empty_string_disables_rdma) {
    log_transfer_environment_.rdma_slots = "";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

TEST_F(replication_flag_test, rdma_flag_invalid_whitespace_disables_rdma) {
    log_transfer_environment_.rdma_slots = "   ";
    datastore_impl ds;
    EXPECT_FALSE(ds.is_rdma_enabled());
    EXPECT_FALSE(ds.rdma_slot_count().has_value());
}

}  // namespace limestone::api
