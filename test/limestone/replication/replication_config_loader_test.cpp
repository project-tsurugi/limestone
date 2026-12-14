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

#include <cstdlib>

#include <gtest/gtest.h>

#include "datastore_impl.h"
#include "test_log_transfer_environment.h"
#include "test_root.h"
#include <limestone/api/limestone_exception.h>

namespace limestone::testing {

using limestone::internal::log_transfer_mode;
using limestone::replication::load_replication_config_from_environment;
using limestone::replication::replication_mode;

class replication_config_loader_test : public ::testing::Test {
protected:
    // The copy of the values of the environment variables given to the loading of the settings and to the
    // datastore (instead of setenv)
    limestone::testing::test_log_transfer_environment log_transfer_environment_{};

    static limestone::api::configuration make_conf() {
        if (system("rm -rf /tmp/replication_config_loader_test") != 0) {
            ADD_FAILURE() << "cannot remove directory";
        }
        if (system("mkdir -p /tmp/replication_config_loader_test") != 0) {
            ADD_FAILURE() << "cannot make directory";
        }
        limestone::api::configuration conf{};
        conf.set_data_location("/tmp/replication_config_loader_test");
        return conf;
    }
};

TEST_F(replication_config_loader_test, no_env_means_replication_disabled) {
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::none);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

// When the mode is none, the environment variables of the connection settings are not referred to (an invalid
// value does not cause a failure)
TEST_F(replication_config_loader_test, mode_none_ignores_connection_env) {
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "abc";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::none);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

TEST_F(replication_config_loader_test, mode_remote_recovery_ignores_connection_env) {
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    log_transfer_environment_.rdma_service_id = "abc";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::remote_recovery_rdma);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

TEST_F(replication_config_loader_test, tcp_mode_reads_endpoint_env) {
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_tcp);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::tcp);
}

TEST_F(replication_config_loader_test, tcp_mode_without_endpoint_env_is_rejected) {
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_tcp);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

// In tcp mode the environment variables of the RDMA connection settings are not referred to (an invalid value
// does not cause a failure)
TEST_F(replication_config_loader_test, tcp_mode_ignores_rdma_env) {
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    log_transfer_environment_.rdma_handshake_socket = "";
    log_transfer_environment_.rdma_service_id = "abc";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_tcp);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::tcp);
}

// Even with the connection settings, the startup is normal when the mode is not given
TEST_F(replication_config_loader_test, datastore_ignores_connection_env_without_mode) {
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    log_transfer_environment_.rdma_service_id = "abc";
    auto conf = make_conf();
    limestone::api::datastore_test ds{conf};
    EXPECT_FALSE(ds.get_impl()->is_replication_configured());
    EXPECT_FALSE(ds.get_impl()->has_replica());
}

TEST_F(replication_config_loader_test, datastore_construction_fails_on_invalid_mode) {
    log_transfer_environment_.log_transfer_mode = "replication";
    auto conf = make_conf();
    EXPECT_THROW(limestone::api::datastore_test ds{conf}, limestone::api::limestone_exception);
}

TEST_F(replication_config_loader_test, datastore_construction_fails_in_tcp_mode_without_endpoint) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    auto conf = make_conf();
    EXPECT_THROW(limestone::api::datastore_test ds{conf}, limestone::api::limestone_exception);
}

// In tcp mode the size of the RDMA send buffer is not referred to (an invalid value does not fail the startup)
TEST_F(replication_config_loader_test, datastore_construction_ignores_rdma_buffer_size_in_tcp_mode) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    for (char const* text : {"4", "abc"}) {
        log_transfer_environment_.rdma_replication_buffer_size_mb = text;
        auto conf = make_conf();
        EXPECT_NO_THROW(limestone::api::datastore_test ds{conf}) << "value: " << text;
    }
}

#ifdef LIMESTONE_ENABLE_RDMA

TEST_F(replication_config_loader_test, rdma_mode_reads_socket_and_service_id_env) {
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_rdma);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::rdma);
    EXPECT_EQ(result.config.handshake_socket_path(), "/tmp/hs.sock");
    EXPECT_EQ(result.config.service_id(), 100U);
}

// In rdma mode the environment variable of the TCP connection settings is not referred to
TEST_F(replication_config_loader_test, rdma_mode_ignores_endpoint_env) {
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    log_transfer_environment_.tcp_endpoint = "tcp://localhost:12345";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_rdma);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.config.mode(), replication_mode::rdma);
}

TEST_F(replication_config_loader_test, malformed_service_id_env_is_rejected) {
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "abc";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_rdma);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("TSURUGI_RDMA_SERVICE_ID"), std::string::npos);
    EXPECT_EQ(result.config.mode(), replication_mode::none);
}

TEST_F(replication_config_loader_test, datastore_construction_fails_on_invalid_config) {
    log_transfer_environment_.log_transfer_mode = "replication-rdma";
    log_transfer_environment_.rdma_service_id = "100";
    auto conf = make_conf();
    EXPECT_THROW(limestone::api::datastore_test ds{conf}, limestone::api::limestone_exception);
}

// When the size of the send buffer is not given, the startup uses the default
TEST_F(replication_config_loader_test, datastore_construction_succeeds_in_rdma_mode_without_buffer_size) {
    log_transfer_environment_.log_transfer_mode = "replication-rdma";
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    auto conf = make_conf();
    EXPECT_NO_THROW(limestone::api::datastore_test ds{conf});
}

TEST_F(replication_config_loader_test, datastore_construction_fails_on_invalid_buffer_size_in_rdma_mode) {
    log_transfer_environment_.log_transfer_mode = "replication-rdma";
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    for (char const* text : {"abc", "0", ""}) {
        log_transfer_environment_.rdma_replication_buffer_size_mb = text;
        auto conf = make_conf();
        EXPECT_THROW(limestone::api::datastore_test ds{conf}, limestone::api::limestone_exception)
            << "value: '" << text << "'";
    }
}

TEST_F(replication_config_loader_test, datastore_construction_succeeds_in_rdma_mode_with_buffer_size) {
    log_transfer_environment_.log_transfer_mode = "replication-rdma";
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    log_transfer_environment_.rdma_replication_buffer_size_mb = "4";
    auto conf = make_conf();
    EXPECT_NO_THROW(limestone::api::datastore_test ds{conf});
}

// Temporary: the startup in this mode fails until the startup of the remote recovery is implemented
TEST_F(replication_config_loader_test, datastore_construction_fails_in_remote_recovery_mode) {
    log_transfer_environment_.log_transfer_mode = "remote-recovery-rdma";
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    auto conf = make_conf();
    EXPECT_THROW(limestone::api::datastore_test ds{conf}, limestone::api::limestone_exception);
}

#else // LIMESTONE_ENABLE_RDMA

TEST_F(replication_config_loader_test, rdma_mode_is_rejected_without_rdma_build) {
    log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
    log_transfer_environment_.rdma_service_id = "100";
    auto result = load_replication_config_from_environment(log_transfer_environment_, log_transfer_mode::replication_rdma);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("ENABLE_RDMA=OFF"), std::string::npos);
}

TEST_F(replication_config_loader_test, datastore_construction_fails_without_rdma_build) {
    for (char const* mode : {"replication-rdma", "remote-recovery-rdma"}) {
        log_transfer_environment_.log_transfer_mode = mode;
        log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
        log_transfer_environment_.rdma_service_id = "100";
        log_transfer_environment_.rdma_replication_buffer_size_mb = "4";
        auto conf = make_conf();
        EXPECT_THROW(limestone::api::datastore_test ds{conf}, limestone::api::limestone_exception) << "mode: " << mode;
    }
}

#endif // LIMESTONE_ENABLE_RDMA

} // namespace limestone::testing
