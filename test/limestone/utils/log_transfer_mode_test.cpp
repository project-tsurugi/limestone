/*
 * Copyright 2024-2026 Project Tsurugi.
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

#include <cstdlib>
#include <optional>
#include <sstream>
#include <string>

#include <gtest/gtest.h>

#include "log_transfer_mode.h"

namespace limestone::testing {

using limestone::internal::load_log_transfer_mode_from_environment;
using limestone::internal::log_transfer_mode;
using limestone::internal::log_transfer_mode_parse_result;
using limestone::internal::parse_log_transfer_mode;
using limestone::internal::to_string_view;

class log_transfer_mode_test : public ::testing::Test {
protected:
    void SetUp() override {
        unsetenv("TSURUGI_LOG_TRANSFER_MODE");
    }

    void TearDown() override {
        unsetenv("TSURUGI_LOG_TRANSFER_MODE");
    }
};

TEST_F(log_transfer_mode_test, no_value_means_none) {
    log_transfer_mode_parse_result result = parse_log_transfer_mode(std::nullopt);
    EXPECT_TRUE(result.ok);
    EXPECT_TRUE(result.error_message.empty());
    EXPECT_EQ(result.mode, log_transfer_mode::none);
}

TEST_F(log_transfer_mode_test, replication_tcp_is_accepted) {
    log_transfer_mode_parse_result result = parse_log_transfer_mode(std::string{"replication-tcp"});
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.mode, log_transfer_mode::replication_tcp);
}

TEST_F(log_transfer_mode_test, unknown_values_are_rejected) {
    // remote-recovery-tcp は、まだ定めていない値なので、設定の誤りとして扱う。
    // "none" は、表示のための文字列で、指定できる値ではない
    for (char const* text : {"", " ", "none", "tcp", "rdma", "replication", "Replication-TCP", "replication-tcp ",
                             " replication-rdma", "remote-recovery-tcp", "remote-recovery"}) {
        log_transfer_mode_parse_result result = parse_log_transfer_mode(std::string{text});
        EXPECT_FALSE(result.ok) << "value: '" << text << "'";
        EXPECT_NE(result.error_message.find("TSURUGI_LOG_TRANSFER_MODE"), std::string::npos) << "value: '" << text << "'";
        EXPECT_EQ(result.mode, log_transfer_mode::none) << "value: '" << text << "'";
    }
}

#ifdef LIMESTONE_ENABLE_RDMA

TEST_F(log_transfer_mode_test, rdma_modes_are_accepted_with_rdma_build) {
    log_transfer_mode_parse_result replication = parse_log_transfer_mode(std::string{"replication-rdma"});
    EXPECT_TRUE(replication.ok);
    EXPECT_EQ(replication.mode, log_transfer_mode::replication_rdma);

    log_transfer_mode_parse_result recovery = parse_log_transfer_mode(std::string{"remote-recovery-rdma"});
    EXPECT_TRUE(recovery.ok);
    EXPECT_EQ(recovery.mode, log_transfer_mode::remote_recovery_rdma);
}

#else // LIMESTONE_ENABLE_RDMA

TEST_F(log_transfer_mode_test, rdma_modes_are_rejected_without_rdma_build) {
    for (char const* text : {"replication-rdma", "remote-recovery-rdma"}) {
        log_transfer_mode_parse_result result = parse_log_transfer_mode(std::string{text});
        EXPECT_FALSE(result.ok) << "value: " << text;
        EXPECT_NE(result.error_message.find("ENABLE_RDMA=OFF"), std::string::npos) << "value: " << text;
        EXPECT_EQ(result.mode, log_transfer_mode::none) << "value: " << text;
    }
}

#endif // LIMESTONE_ENABLE_RDMA

TEST_F(log_transfer_mode_test, environment_unset_means_none) {
    log_transfer_mode_parse_result result = load_log_transfer_mode_from_environment();
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.mode, log_transfer_mode::none);
}

TEST_F(log_transfer_mode_test, environment_value_is_read) {
    setenv("TSURUGI_LOG_TRANSFER_MODE", "replication-tcp", 1);
    log_transfer_mode_parse_result result = load_log_transfer_mode_from_environment();
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.mode, log_transfer_mode::replication_tcp);
}

TEST_F(log_transfer_mode_test, empty_environment_value_is_rejected) {
    setenv("TSURUGI_LOG_TRANSFER_MODE", "", 1);
    log_transfer_mode_parse_result result = load_log_transfer_mode_from_environment();
    EXPECT_FALSE(result.ok);
}

TEST_F(log_transfer_mode_test, string_representation) {
    EXPECT_EQ(to_string_view(log_transfer_mode::none), "none");
    EXPECT_EQ(to_string_view(log_transfer_mode::replication_tcp), "replication-tcp");
    EXPECT_EQ(to_string_view(log_transfer_mode::replication_rdma), "replication-rdma");
    EXPECT_EQ(to_string_view(log_transfer_mode::remote_recovery_rdma), "remote-recovery-rdma");

    std::ostringstream os;
    os << log_transfer_mode::remote_recovery_rdma;
    EXPECT_EQ(os.str(), "remote-recovery-rdma");
}

} // namespace limestone::testing
