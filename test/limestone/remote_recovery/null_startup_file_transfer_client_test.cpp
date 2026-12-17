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
// The null implementation is compiled only on a build without RDMA support
#ifndef LIMESTONE_ENABLE_RDMA

#include <memory>
#include <vector>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <remote_recovery/null_startup_file_transfer_client.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_client_factory.h>

namespace limestone::testing {

using limestone::internal::make_startup_file_transfer_client;
using limestone::internal::null_startup_file_transfer_client;
using limestone::internal::remote_file_entry;
using limestone::internal::startup_file_transfer_client_base;

// connect() fails with a message.
TEST(null_startup_file_transfer_client_test, connect_fails) {
    null_startup_file_transfer_client client{};

    startup_file_transfer_client_base::operation_result result = client.connect();

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
}

// list_files() fails with a message without calling the callback.
TEST(null_startup_file_transfer_client_test, list_files_fails_without_calling_callback) {
    null_startup_file_transfer_client client{};
    bool called = false;

    startup_file_transfer_client_base::operation_result result = client.list_files(
        ".", true, [&called](std::vector<remote_file_entry> const&) {
            called = true;
            return true;
        });

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
    EXPECT_FALSE(called);
}

// pull() fails with a message.
TEST(null_startup_file_transfer_client_test, pull_fails) {
    null_startup_file_transfer_client client{};

    startup_file_transfer_client_base::operation_result result = client.pull("pwal_0000", "pwal_0000");

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
}

// max_concurrent_pulls() returns 0.
TEST(null_startup_file_transfer_client_test, max_concurrent_pulls_is_zero) {
    null_startup_file_transfer_client client{};

    EXPECT_EQ(client.max_concurrent_pulls(), 0U);
}

// disconnect() succeeds without doing anything.
TEST(null_startup_file_transfer_client_test, disconnect_succeeds) {
    null_startup_file_transfer_client client{};

    startup_file_transfer_client_base::operation_result result = client.disconnect();

    EXPECT_TRUE(result.success);
    EXPECT_TRUE(result.error_message.empty());
}

// The factory function returns the null implementation on a build without RDMA support.
TEST(null_startup_file_transfer_client_test, factory_returns_null_implementation) {
    std::unique_ptr<startup_file_transfer_client_base> client =
        make_startup_file_transfer_client("/nonexistent/log_dir", {});

    ASSERT_NE(client, nullptr);
    EXPECT_NE(dynamic_cast<null_startup_file_transfer_client*>(client.get()), nullptr);
}

} // namespace limestone::testing

#endif // LIMESTONE_ENABLE_RDMA
