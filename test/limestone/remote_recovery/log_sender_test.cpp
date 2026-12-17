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
// log_sender is compiled only on a build with RDMA support
#ifdef LIMESTONE_ENABLE_RDMA

#include <fstream>
#include <string>

#include <sys/stat.h>
#include <unistd.h>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <manifest.h>
#include <remote_recovery/log_sender.h>
#include <remote_recovery/log_sender_settings.h>

namespace limestone::testing {

using limestone::internal::check_source_file;
using limestone::internal::log_sender;
using limestone::internal::log_sender_settings;
using limestone::internal::manifest;
using limestone::internal::source_file_check_result;

// Tests of what can be verified without a peer (the starting server side).
// The behavior after the connection is established (sending files, ending with the disconnection of the peer)
// is not verified here
class log_sender_test : public ::testing::Test {
protected:
    static constexpr const char* base_location = "/tmp/log_sender_test";

    void SetUp() override {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(log_dir());
    }

    void TearDown() override {
        boost::filesystem::remove_all(base_location);
    }

    static boost::filesystem::path log_dir() {
        return boost::filesystem::path{base_location} / "log_dir";
    }

    static void write_file(boost::filesystem::path const& path, std::string const& content) {
        std::ofstream stream{path.string()};
        stream << content;
    }

    // Settings with a socket path on which no handshake daemon is listening
    static log_sender_settings settings_without_daemon(boost::filesystem::path const& dir) {
        log_sender_settings settings{};
        settings.log_dir = dir;
        settings.connection.handshake_socket = (boost::filesystem::path{base_location} / "no_daemon.sock").string();
        settings.connection.service_id = 42U;
        return settings;
    }
};

// A regular file can be sent.
TEST_F(log_sender_test, check_source_file_accepts_a_regular_file) {
    boost::filesystem::path const file = log_dir() / "pwal_0000";
    write_file(file, "content");

    source_file_check_result result = check_source_file(file);

    EXPECT_TRUE(result.ok) << result.error_message;
    EXPECT_TRUE(result.error_message.empty());
}

// A symbolic link is rejected, even if its target is a regular file.
TEST_F(log_sender_test, check_source_file_rejects_a_symbolic_link_to_a_regular_file) {
    boost::filesystem::path const target = log_dir() / "pwal_0000";
    boost::filesystem::path const link = log_dir() / "link";
    write_file(target, "content");
    boost::filesystem::create_symlink(target, link);

    source_file_check_result result = check_source_file(link);

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("symbolic link"), std::string::npos) << result.error_message;
    EXPECT_NE(result.error_message.find(link.string()), std::string::npos) << result.error_message;
}

// A symbolic link without a target is also rejected as a symbolic link.
TEST_F(log_sender_test, check_source_file_rejects_a_dangling_symbolic_link) {
    boost::filesystem::path const link = log_dir() / "link";
    boost::filesystem::create_symlink(log_dir() / "missing", link);

    source_file_check_result result = check_source_file(link);

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("symbolic link"), std::string::npos) << result.error_message;
}

// A directory is rejected.
TEST_F(log_sender_test, check_source_file_rejects_a_directory) {
    boost::filesystem::path const dir = log_dir() / "blob";
    boost::filesystem::create_directory(dir);

    source_file_check_result result = check_source_file(dir);

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("not a regular file"), std::string::npos) << result.error_message;
}

// A missing file is rejected.
TEST_F(log_sender_test, check_source_file_rejects_a_missing_file) {
    source_file_check_result result = check_source_file(log_dir() / "missing");

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("file not found"), std::string::npos) << result.error_message;
}

// A file is rejected when its status cannot be obtained because the parent directory cannot be searched.
TEST_F(log_sender_test, check_source_file_rejects_a_file_whose_status_cannot_be_obtained) {
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root can search a directory without the permission";
    }
    boost::filesystem::path const dir = log_dir() / "blob";
    boost::filesystem::create_directory(dir);
    write_file(dir / "1.blob", "content");
    ASSERT_EQ(::chmod(dir.c_str(), 0), 0);

    source_file_check_result result = check_source_file(dir / "1.blob");
    // Restores the permission so that TearDown() can remove the directory
    ASSERT_EQ(::chmod(dir.c_str(), 0700), 0);

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("cannot get the status of the file"), std::string::npos)
        << result.error_message;
}

// run() returns the exit code of a failure when the log directory does not exist.
TEST_F(log_sender_test, run_fails_when_the_log_directory_does_not_exist) {
    log_sender sender{settings_without_daemon(boost::filesystem::path{base_location} / "missing")};

    EXPECT_EQ(sender.run(), log_sender::exit_code_failure);
}

// run() returns the exit code of a failure when the path of the log directory is a regular file, not a
// directory.
TEST_F(log_sender_test, run_fails_when_the_log_directory_is_a_regular_file) {
    boost::filesystem::path const file = boost::filesystem::path{base_location} / "file";
    write_file(file, "content");
    log_sender sender{settings_without_daemon(file)};

    EXPECT_EQ(sender.run(), log_sender::exit_code_failure);
}

// run() returns the exit code of a failure when the log directory is not readable.
TEST_F(log_sender_test, run_fails_when_the_log_directory_is_not_readable) {
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root can read a directory without the permission";
    }
    manifest::create_initial(log_dir());
    ASSERT_EQ(::chmod(log_dir().c_str(), 0), 0);
    log_sender sender{settings_without_daemon(log_dir())};

    int const exit_code = sender.run();
    // Restores the permission so that TearDown() can remove the directory
    ASSERT_EQ(::chmod(log_dir().c_str(), 0700), 0);

    EXPECT_EQ(exit_code, log_sender::exit_code_failure);
}

// run() returns the exit code of a failure when the log directory has no manifest file.
TEST_F(log_sender_test, run_fails_when_the_manifest_does_not_exist) {
    log_sender sender{settings_without_daemon(log_dir())};

    EXPECT_EQ(sender.run(), log_sender::exit_code_failure);
}

// run() returns the exit code of a failure when another holder has the lock of the manifest file.
TEST_F(log_sender_test, run_fails_when_the_manifest_is_locked) {
    manifest::create_initial(log_dir());
    int const lock_fd = manifest::acquire_lock(log_dir());
    ASSERT_NE(lock_fd, -1);
    log_sender sender{settings_without_daemon(log_dir())};

    int const exit_code = sender.run();
    ::close(lock_fd);

    EXPECT_EQ(exit_code, log_sender::exit_code_failure);
}

// run() returns the exit code of a failure when the manifest file cannot be opened (for a reason other than
// another holder of the lock).
TEST_F(log_sender_test, run_fails_when_the_manifest_cannot_be_opened) {
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root can open a file without the permission";
    }
    manifest::create_initial(log_dir());
    boost::filesystem::path const manifest_path = log_dir() / std::string{manifest::file_name};
    ASSERT_EQ(::chmod(manifest_path.c_str(), 0), 0);
    log_sender sender{settings_without_daemon(log_dir())};

    EXPECT_EQ(sender.run(), log_sender::exit_code_failure);
}

// Listening fails when no handshake daemon is listening, and run() returns the exit code of a failure.
// The lock of the manifest file is released after run() returns.
TEST_F(log_sender_test, run_fails_when_no_handshake_daemon_is_listening_and_releases_the_lock) {
    manifest::create_initial(log_dir());
    log_sender sender{settings_without_daemon(log_dir())};

    EXPECT_EQ(sender.run(), log_sender::exit_code_failure);

    int const lock_fd = manifest::acquire_lock(log_dir());
    EXPECT_NE(lock_fd, -1);
    if (lock_fd != -1) {
        ::close(lock_fd);
    }
}

} // namespace limestone::testing

#endif // LIMESTONE_ENABLE_RDMA
