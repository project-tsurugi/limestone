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

#include <cstdio>
#include <array>
#include <sstream>
#include <string>

#include <sys/wait.h>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

namespace limestone::testing {

namespace {

struct tgreplica_run_result {
    int exit_code{};        // exit code; -1 when it ended by a signal
    std::string output{};   // stdout and stderr
};

}  // namespace

// Checks the validation of the settings at the startup in main() of tgreplica.
// On a misconfiguration tgreplica does not start listening, writes an error and ends with the exit code 1.
// The environment variables are given only to the started command (the environment of this process is not changed)
class tgreplica_test : public ::testing::Test {
protected:
    static constexpr const char* location = "/tmp/tgreplica_test";

    void SetUp() override {
        boost::filesystem::remove_all(location);
        boost::filesystem::create_directories(location);
    }

    void TearDown() override {
        boost::filesystem::remove_all(location);
    }

    // settings is the environment variables given to tgreplica, in the form "NAME=VALUE NAME=VALUE".
    // All the related variables are unset before they are set, so that the values inherited from this process do
    // not affect the result
    static tgreplica_run_result run_tgreplica(std::string const& settings) {
        std::string const command = std::string{"env"}
            + " -u TSURUGI_LOG_TRANSFER_MODE -u TSURUGI_TCP_ENDPOINT"
            + " -u TSURUGI_RDMA_HANDSHAKE_SOCKET -u TSURUGI_RDMA_SERVICE_ID"
            + " -u TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB"
            + " " + settings + " ../src/tgreplica " + location + " 2>&1";
        tgreplica_run_result result{};
        FILE* fp = popen(command.c_str(), "r");
        if (fp == nullptr) {
            ADD_FAILURE() << "popen failed: " << command;
            result.exit_code = -1;
            return result;
        }
        std::array<char, 4096> buffer{};
        std::ostringstream ss;
        std::size_t size = 0;
        while ((size = fread(buffer.data(), 1, buffer.size(), fp)) > 0) {
            ss.write(buffer.data(), static_cast<std::streamsize>(size));
        }
        result.output = ss.str();
        int const status = pclose(fp);
        result.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
        return result;
    }

    static void expect_configuration_error(std::string const& settings, std::string const& expected_message) {
        tgreplica_run_result const result = run_tgreplica(settings);
        EXPECT_EQ(result.exit_code, 1) << "settings: " << settings << "\noutput:\n" << result.output;
        EXPECT_NE(result.output.find(expected_message), std::string::npos)
            << "settings: " << settings << "\noutput:\n" << result.output;
        // The usage is shown on a misconfiguration
        EXPECT_NE(result.output.find("Usage:"), std::string::npos)
            << "settings: " << settings << "\noutput:\n" << result.output;
    }
};

// The mode not being given is a misconfiguration for tgreplica
TEST_F(tgreplica_test, mode_not_set_is_an_error) {
    expect_configuration_error("", "TSURUGI_LOG_TRANSFER_MODE environment variable is not set");
}

// Even with the connection settings, it is a misconfiguration when the mode is not given
TEST_F(tgreplica_test, mode_not_set_is_an_error_even_with_endpoint) {
    expect_configuration_error(
        "TSURUGI_TCP_ENDPOINT=tcp://127.0.0.1:12345", "TSURUGI_LOG_TRANSFER_MODE environment variable is not set");
}

TEST_F(tgreplica_test, invalid_mode_is_an_error) {
    expect_configuration_error("TSURUGI_LOG_TRANSFER_MODE=replication", "is not a valid mode: replication");
    expect_configuration_error("TSURUGI_LOG_TRANSFER_MODE=", "is not a valid mode");
}

TEST_F(tgreplica_test, tcp_mode_without_endpoint_is_an_error) {
    expect_configuration_error(
        "TSURUGI_LOG_TRANSFER_MODE=replication-tcp", "a TCP endpoint must be configured in TCP replication mode");
}

TEST_F(tgreplica_test, tcp_mode_with_invalid_endpoint_is_an_error) {
    expect_configuration_error(
        "TSURUGI_LOG_TRANSFER_MODE=replication-tcp TSURUGI_TCP_ENDPOINT=invalid://endpoint",
        "Invalid endpoint specified in TSURUGI_TCP_ENDPOINT");
}

#ifdef LIMESTONE_ENABLE_RDMA

// The mode of the remote recovery is a valid value, but tgreplica does not accept it
TEST_F(tgreplica_test, remote_recovery_mode_is_not_accepted) {
    expect_configuration_error(
        "TSURUGI_LOG_TRANSFER_MODE=remote-recovery-rdma",
        "TSURUGI_LOG_TRANSFER_MODE must be replication-tcp or replication-rdma: remote-recovery-rdma");
}

TEST_F(tgreplica_test, rdma_mode_without_handshake_socket_is_an_error) {
    expect_configuration_error(
        "TSURUGI_LOG_TRANSFER_MODE=replication-rdma TSURUGI_RDMA_SERVICE_ID=100",
        "a handshake socket must be configured in RDMA replication mode");
}

TEST_F(tgreplica_test, rdma_mode_without_service_id_is_an_error) {
    expect_configuration_error(
        "TSURUGI_LOG_TRANSFER_MODE=replication-rdma TSURUGI_RDMA_HANDSHAKE_SOCKET=/tmp/tgreplica_test/hs.sock",
        "a service_id must be configured in RDMA replication mode");
}

#else // LIMESTONE_ENABLE_RDMA

// On a build without RDMA the RDMA modes are misconfigurations
TEST_F(tgreplica_test, rdma_modes_are_errors_without_rdma_build) {
    expect_configuration_error("TSURUGI_LOG_TRANSFER_MODE=replication-rdma", "ENABLE_RDMA=OFF");
    expect_configuration_error("TSURUGI_LOG_TRANSFER_MODE=remote-recovery-rdma", "ENABLE_RDMA=OFF");
}

#endif // LIMESTONE_ENABLE_RDMA

}  // namespace limestone::testing
