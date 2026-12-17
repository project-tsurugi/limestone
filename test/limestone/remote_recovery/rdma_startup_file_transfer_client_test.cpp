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
#ifdef LIMESTONE_ENABLE_RDMA

#include <memory>
#include <vector>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <remote_recovery/rdma_startup_file_transfer_client.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_client_factory.h>
#include <remote_recovery/startup_file_transfer_settings.h>

namespace limestone::testing {

using limestone::internal::make_startup_file_transfer_client;
using limestone::internal::rdma_startup_file_transfer_client;
using limestone::internal::remote_file_entry;
using limestone::internal::startup_file_transfer_client_base;
using limestone::internal::startup_file_transfer_settings;

// Tests of what can be verified without a peer (the source server side).
// The behavior after the connection is established (listing, pull, disconnect) needs the executable of the
// peer, so it is not verified here
class rdma_startup_file_transfer_client_test : public ::testing::Test {
protected:
    static constexpr const char* base_location = "/tmp/rdma_startup_file_transfer_client_test";

    void SetUp() override {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(base_location);
    }

    void TearDown() override {
        boost::filesystem::remove_all(base_location);
    }

    // Settings with a socket path on which no handshake daemon is listening
    static startup_file_transfer_settings settings_without_daemon() {
        startup_file_transfer_settings settings{};
        settings.handshake_socket = (boost::filesystem::path{base_location} / "no_daemon.sock").string();
        settings.service_id = 42U;
        return settings;
    }
};

// connect() fails with a message when no handshake daemon is listening.
TEST_F(rdma_startup_file_transfer_client_test, connect_fails_without_the_handshake_daemon) {
    rdma_startup_file_transfer_client client{base_location, settings_without_daemon()};

    startup_file_transfer_client_base::operation_result result = client.connect();

    EXPECT_FALSE(result.success);
    EXPECT_NE(result.error_message.find("connect failed"), std::string::npos) << result.error_message;
}

// Before the connection is established, list_files() and pull() fail without calling the callback or
// creating a file.
TEST_F(rdma_startup_file_transfer_client_test, operations_fail_before_connect) {
    rdma_startup_file_transfer_client client{base_location, settings_without_daemon()};
    bool called = false;

    startup_file_transfer_client_base::operation_result list_result = client.list_files(
        ".", false, [&called](std::vector<remote_file_entry> const&) {
            called = true;
            return true;
        });
    startup_file_transfer_client_base::operation_result pull_result = client.pull("a", "a");

    EXPECT_FALSE(list_result.success);
    EXPECT_FALSE(called);
    EXPECT_FALSE(pull_result.success);
    EXPECT_FALSE(boost::filesystem::exists(boost::filesystem::path{base_location} / "a"));
}

// max_concurrent_pulls() returns 0 before the connection is established.
TEST_F(rdma_startup_file_transfer_client_test, max_concurrent_pulls_is_zero_before_connect) {
    rdma_startup_file_transfer_client client{base_location, settings_without_daemon()};

    EXPECT_EQ(client.max_concurrent_pulls(), 0U);
}

// disconnect() before the connection is established succeeds without doing anything.
TEST_F(rdma_startup_file_transfer_client_test, disconnect_succeeds_before_connect) {
    rdma_startup_file_transfer_client client{base_location, settings_without_daemon()};

    startup_file_transfer_client_base::operation_result result = client.disconnect();

    EXPECT_TRUE(result.success) << result.error_message;
}

// The factory function returns the rdma mode implementation on a build with RDMA support.
TEST_F(rdma_startup_file_transfer_client_test, factory_returns_the_rdma_implementation) {
    std::unique_ptr<startup_file_transfer_client_base> client =
        make_startup_file_transfer_client(base_location, settings_without_daemon());

    ASSERT_NE(client, nullptr);
    EXPECT_NE(dynamic_cast<rdma_startup_file_transfer_client*>(client.get()), nullptr);
}

} // namespace limestone::testing

#endif // LIMESTONE_ENABLE_RDMA
