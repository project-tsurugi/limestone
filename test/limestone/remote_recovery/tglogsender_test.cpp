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
// tglogsender is built only on a build with RDMA support
#ifdef LIMESTONE_ENABLE_RDMA

#include <array>
#include <cstdio>
#include <fstream>
#include <string>

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <file_operations.h>
#include <manifest.h>
#include <remote_recovery/remote_recovery_marker.h>

namespace limestone::testing {

using limestone::internal::manifest;

namespace {

struct command_result {
    int exit_code{-1};       // the exit code of the process, or -1 if it did not exit normally
    std::string output{};    // the standard output and the standard error
};

}  // namespace

// Launches the executable of tglogsender and verifies the exit code for wrong arguments and environment
// variables.
// No peer (the starting server side) is started. The behavior after the connection is established is not
// verified here
class tglogsender_test : public ::testing::Test {
protected:
    static constexpr const char* base_location = "/tmp/tglogsender_test";

    void SetUp() override {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(log_dir());
        manifest::create_initial(log_dir());
    }

    void TearDown() override {
        boost::filesystem::remove_all(base_location);
    }

    static boost::filesystem::path log_dir() {
        return boost::filesystem::path{base_location} / "log_dir";
    }

    // Environment variables that pass the validation. No handshake daemon is listening on the socket path
    static std::string valid_environment() {
        return "TSURUGI_LOG_TRANSFER_MODE=remote-recovery-rdma TSURUGI_RDMA_HANDSHAKE_SOCKET="
            + (boost::filesystem::path{base_location} / "no_daemon.sock").string() + " TSURUGI_RDMA_SERVICE_ID=42";
    }

    // Launches tglogsender with only the environment variables in environment, without inheriting those of
    // the parent
    static command_result run_tglogsender(std::string const& environment, std::string const& arguments) {
        std::string const command = "env -i " + environment + " " + TGLOGSENDER_BIN + " " + arguments + " 2>&1";
        FILE* pipe = popen(command.c_str(), "r");  // NOLINT(cert-env33-c)
        if (pipe == nullptr) {
            return {};
        }
        command_result result{};
        std::array<char, 4096> buffer{};
        std::size_t size = 0;
        while ((size = fread(buffer.data(), 1, buffer.size(), pipe)) > 0) {
            result.output.append(buffer.data(), size);
        }
        int const status = pclose(pipe);
        if (status != -1 && WIFEXITED(status)) {
            result.exit_code = WEXITSTATUS(status);
        }
        return result;
    }
};

// Without arguments, it prints the usage and exits with 1.
TEST_F(tglogsender_test, fails_without_arguments) {
    command_result result = run_tglogsender(valid_environment(), "");

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("Usage: tglogsender <logdir>"), std::string::npos) << result.output;
}

// With two or more arguments, it prints the usage and exits with 1.
TEST_F(tglogsender_test, fails_with_too_many_arguments) {
    command_result result = run_tglogsender(valid_environment(), log_dir().string() + " extra");

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("Usage: tglogsender <logdir>"), std::string::npos) << result.output;
}

// When the environment variable of the mode is not set, it prints the reason and exits with 1.
TEST_F(tglogsender_test, fails_when_the_mode_is_not_set) {
    command_result result = run_tglogsender(
        "TSURUGI_RDMA_HANDSHAKE_SOCKET=/tmp/tglogsender_test/no_daemon.sock TSURUGI_RDMA_SERVICE_ID=42",
        log_dir().string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("TSURUGI_LOG_TRANSFER_MODE must be remote-recovery-rdma"), std::string::npos)
        << result.output;
}

// When the mode is not remote-recovery-rdma, it prints the reason and exits with 1.
TEST_F(tglogsender_test, fails_when_the_mode_is_not_remote_recovery_rdma) {
    command_result result = run_tglogsender(
        "TSURUGI_LOG_TRANSFER_MODE=replication-rdma"
        " TSURUGI_RDMA_HANDSHAKE_SOCKET=/tmp/tglogsender_test/no_daemon.sock TSURUGI_RDMA_SERVICE_ID=42",
        log_dir().string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("TSURUGI_LOG_TRANSFER_MODE must be remote-recovery-rdma"), std::string::npos)
        << result.output;
}

// When a connection setting (the socket path, the service_id) is missing, it prints the name of the missing
// environment variable and exits with 1.
TEST_F(tglogsender_test, fails_when_a_connection_setting_is_missing) {
    command_result no_socket = run_tglogsender(
        "TSURUGI_LOG_TRANSFER_MODE=remote-recovery-rdma TSURUGI_RDMA_SERVICE_ID=42", log_dir().string());
    command_result no_service_id = run_tglogsender(
        "TSURUGI_LOG_TRANSFER_MODE=remote-recovery-rdma"
        " TSURUGI_RDMA_HANDSHAKE_SOCKET=/tmp/tglogsender_test/no_daemon.sock",
        log_dir().string());

    EXPECT_EQ(no_socket.exit_code, 1) << no_socket.output;
    EXPECT_NE(no_socket.output.find("TSURUGI_RDMA_HANDSHAKE_SOCKET"), std::string::npos) << no_socket.output;
    EXPECT_EQ(no_service_id.exit_code, 1) << no_service_id.output;
    EXPECT_NE(no_service_id.output.find("TSURUGI_RDMA_SERVICE_ID must be set"), std::string::npos)
        << no_service_id.output;
}

// When a numeric environment variable (the I/O timeout, the size of the receive buffer, the number of
// transfer channels) is invalid, it prints its name and exits with 1.
TEST_F(tglogsender_test, fails_when_a_numeric_setting_is_invalid) {
    for (char const* name : {"TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS", "TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB",
                             "TSURUGI_RDMA_RECOVERY_CHANNELS"}) {
        command_result result =
            run_tglogsender(valid_environment() + " " + name + "=0", log_dir().string());

        EXPECT_EQ(result.exit_code, 1) << name << ": " << result.output;
        EXPECT_NE(result.output.find(std::string{name} + " must be 1.."), std::string::npos)
            << name << ": " << result.output;
    }
}

// Even if the environment variables are valid, when a startup check fails, it logs the reason and exits with 1
// without proceeding to listening.
// Each of the following tests verifies, for one check, the text of the reason and that it has not proceeded to
// listening.

// The log directory does not exist.
TEST_F(tglogsender_test, fails_before_listening_when_the_log_directory_does_not_exist) {
    command_result result =
        run_tglogsender(valid_environment(), (boost::filesystem::path{base_location} / "missing").string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("log directory does not exist or is not a directory"), std::string::npos)
        << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// The path of the log directory is a regular file, not a directory.
TEST_F(tglogsender_test, fails_before_listening_when_the_log_directory_is_a_regular_file) {
    boost::filesystem::path const file = boost::filesystem::path{base_location} / "file";
    { std::ofstream stream{file.string()}; }

    command_result result = run_tglogsender(valid_environment(), file.string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("log directory does not exist or is not a directory"), std::string::npos)
        << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// The log directory is not readable.
TEST_F(tglogsender_test, fails_before_listening_when_the_log_directory_is_not_readable) {
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root can read a directory without the permission";
    }
    ASSERT_EQ(::chmod(log_dir().c_str(), 0), 0);

    command_result result = run_tglogsender(valid_environment(), log_dir().string());
    // Restores the permission so that TearDown() can remove the directory
    ASSERT_EQ(::chmod(log_dir().c_str(), 0700), 0);

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("log directory is not readable"), std::string::npos) << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// The log directory has no manifest file.
TEST_F(tglogsender_test, fails_before_listening_when_the_manifest_does_not_exist) {
    boost::filesystem::remove(log_dir() / std::string{manifest::file_name});

    command_result result = run_tglogsender(valid_environment(), log_dir().string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("failed to acquire lock for manifest in directory"), std::string::npos)
        << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// Another holder has the lock of the manifest file.
TEST_F(tglogsender_test, fails_before_listening_when_the_manifest_is_locked) {
    int const lock_fd = manifest::acquire_lock(log_dir());
    ASSERT_NE(lock_fd, -1);

    command_result result = run_tglogsender(valid_environment(), log_dir().string());
    ::close(lock_fd);

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("another process is using the log directory"), std::string::npos)
        << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// The log directory has the marker file.
TEST_F(tglogsender_test, fails_before_listening_when_the_remote_recovery_marker_file_exists) {
    limestone::internal::real_file_operations file_ops;
    limestone::internal::remote_recovery_marker::create(log_dir(), file_ops);

    command_result result = run_tglogsender(valid_environment(), log_dir().string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("has not completed (marker file: "
                                 + limestone::internal::remote_recovery_marker::path_in(log_dir()).string()),
              std::string::npos)
        << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// The manifest file cannot be opened (for a reason other than another holder of the lock).
TEST_F(tglogsender_test, fails_before_listening_when_the_manifest_cannot_be_opened) {
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root can open a file without the permission";
    }
    boost::filesystem::path const manifest_path = log_dir() / std::string{manifest::file_name};
    ASSERT_EQ(::chmod(manifest_path.c_str(), 0), 0);

    command_result result = run_tglogsender(valid_environment(), log_dir().string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("failed to acquire lock for manifest in directory"), std::string::npos)
        << result.output;
    EXPECT_NE(result.output.find("Permission denied"), std::string::npos) << result.output;
    EXPECT_EQ(result.output.find("another process is using the log directory"), std::string::npos)
        << result.output;
    EXPECT_EQ(result.output.find("waiting for the connection"), std::string::npos) << result.output;
}

// With valid arguments and environment variables, it proceeds to listening. No handshake daemon is listening,
// so listening fails and it exits with 1.
TEST_F(tglogsender_test, reaches_listening_with_valid_arguments_and_environment) {
    command_result result = run_tglogsender(valid_environment(), log_dir().string());

    EXPECT_EQ(result.exit_code, 1) << result.output;
    EXPECT_NE(result.output.find("waiting for the connection"), std::string::npos) << result.output;
    EXPECT_NE(result.output.find("failed to listen"), std::string::npos) << result.output;
}

}  // namespace limestone::testing

#endif  // LIMESTONE_ENABLE_RDMA
