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
#include <cerrno>
#include <string>
#include <vector>

#include <boost/filesystem.hpp>
#include <boost/system/error_code.hpp>

#include <gtest/gtest.h>

#include <limestone/api/limestone_exception.h>

#include <file_operations.h>
#include <remote_recovery/remote_recovery_marker.h>

namespace limestone::testing {

using limestone::api::limestone_exception;
using limestone::api::limestone_io_exception;
using limestone::internal::real_file_operations;
using limestone::internal::remote_recovery_marker;

namespace {

constexpr const char* test_location = "/tmp/remote_recovery_marker_test";

// Makes the selected operations fail, and records the directories passed to fsync_directory
class failing_file_operations : public real_file_operations {
public:
    int fsync(int fd) override {
        if (fail_fsync_) {
            errno = EIO;
            return -1;
        }
        return real_file_operations::fsync(fd);
    }
    int fclose(FILE* stream) override {
        int result = real_file_operations::fclose(stream);
        if (fail_fclose_) {
            errno = EIO;
            return EOF;
        }
        return result;
    }
    int fsync_directory(const boost::filesystem::path& dir) override {
        synced_directories_.emplace_back(dir);
        if (fail_fsync_directory_) {
            errno = EIO;
            return -1;
        }
        return real_file_operations::fsync_directory(dir);
    }
    bool exists(const boost::filesystem::path& p, boost::system::error_code& ec) override {
        if (fail_exists_) {
            ec = boost::system::errc::make_error_code(boost::system::errc::permission_denied);
            return false;
        }
        return real_file_operations::exists(p, ec);
    }

    bool fail_fsync_{false};
    bool fail_fclose_{false};
    bool fail_fsync_directory_{false};
    bool fail_exists_{false};
    std::vector<boost::filesystem::path> synced_directories_{};
};

} // namespace

class remote_recovery_marker_test : public ::testing::Test {
public:
    void SetUp() override {
        boost::filesystem::remove_all(log_dir_);
        boost::filesystem::create_directories(log_dir_);
    }

    void TearDown() override {
        boost::filesystem::remove_all(log_dir_);
    }

protected:
    boost::filesystem::path log_dir_{test_location};
    boost::filesystem::path marker_path_{log_dir_ / "remote_recovery_in_progress"};
    failing_file_operations ops_{};
};

// The marker file is remote_recovery_in_progress directly under the log directory.
TEST_F(remote_recovery_marker_test, path_is_directly_under_the_log_directory) {
    EXPECT_EQ(remote_recovery_marker::file_name, "remote_recovery_in_progress");
    EXPECT_EQ(remote_recovery_marker::path_in(log_dir_), marker_path_);
}

// create() makes an empty file and fsyncs the log directory.
TEST_F(remote_recovery_marker_test, create_makes_an_empty_file_and_syncs_the_log_directory) {
    remote_recovery_marker::create(log_dir_, ops_);

    ASSERT_TRUE(boost::filesystem::is_regular_file(marker_path_));
    EXPECT_EQ(boost::filesystem::file_size(marker_path_), 0U);
    ASSERT_EQ(ops_.synced_directories_.size(), 1U);
    EXPECT_EQ(ops_.synced_directories_.front(), log_dir_);
}

// create() fails with EEXIST if the marker file already exists.
TEST_F(remote_recovery_marker_test, create_fails_if_the_marker_file_already_exists) {
    remote_recovery_marker::create(log_dir_, ops_);

    try {
        remote_recovery_marker::create(log_dir_, ops_);
        FAIL() << "create() did not throw";
    } catch (const limestone_io_exception& e) {
        EXPECT_EQ(e.error_code(), EEXIST);
        EXPECT_NE(std::string(e.what()).find(marker_path_.string()), std::string::npos) << e.what();
    }
    EXPECT_TRUE(boost::filesystem::exists(marker_path_));
}

// create() fails if the log directory does not exist.
TEST_F(remote_recovery_marker_test, create_fails_if_the_log_directory_does_not_exist) {
    boost::filesystem::remove_all(log_dir_);

    try {
        remote_recovery_marker::create(log_dir_, ops_);
        FAIL() << "create() did not throw";
    } catch (const limestone_io_exception& e) {
        EXPECT_EQ(e.error_code(), ENOENT);
    }
}

// create() fails with the error code of fsync if the fsync of the file fails.
TEST_F(remote_recovery_marker_test, create_fails_if_fsync_of_the_file_fails) {
    ops_.fail_fsync_ = true;

    try {
        remote_recovery_marker::create(log_dir_, ops_);
        FAIL() << "create() did not throw";
    } catch (const limestone_io_exception& e) {
        EXPECT_EQ(e.error_code(), EIO);
    }
    EXPECT_TRUE(ops_.synced_directories_.empty());
    EXPECT_TRUE(boost::filesystem::exists(marker_path_));  // the marker file remains after the failure
}

// create() fails if the close of the file fails.
TEST_F(remote_recovery_marker_test, create_fails_if_close_of_the_file_fails) {
    ops_.fail_fclose_ = true;

    EXPECT_THROW(remote_recovery_marker::create(log_dir_, ops_), limestone_io_exception);
    EXPECT_TRUE(ops_.synced_directories_.empty());
    EXPECT_TRUE(boost::filesystem::exists(marker_path_));  // the marker file remains after the failure
}

// create() fails if the fsync of the log directory fails.
TEST_F(remote_recovery_marker_test, create_fails_if_fsync_of_the_log_directory_fails) {
    ops_.fail_fsync_directory_ = true;

    EXPECT_THROW(remote_recovery_marker::create(log_dir_, ops_), limestone_io_exception);
    EXPECT_TRUE(boost::filesystem::exists(marker_path_));  // the marker file remains after the failure
}

// remove() deletes the marker file and fsyncs the log directory.
TEST_F(remote_recovery_marker_test, remove_deletes_the_file_and_syncs_the_log_directory) {
    remote_recovery_marker::create(log_dir_, ops_);
    ops_.synced_directories_.clear();

    remote_recovery_marker::remove(log_dir_, ops_);

    EXPECT_FALSE(boost::filesystem::exists(marker_path_));
    ASSERT_EQ(ops_.synced_directories_.size(), 1U);
    EXPECT_EQ(ops_.synced_directories_.front(), log_dir_);
}

// remove() fails with ENOENT if the marker file does not exist.
TEST_F(remote_recovery_marker_test, remove_fails_if_the_marker_file_does_not_exist) {
    try {
        remote_recovery_marker::remove(log_dir_, ops_);
        FAIL() << "remove() did not throw";
    } catch (const limestone_io_exception& e) {
        EXPECT_EQ(e.error_code(), ENOENT);
        EXPECT_NE(std::string(e.what()).find(marker_path_.string()), std::string::npos) << e.what();
    }
    EXPECT_TRUE(ops_.synced_directories_.empty());
}

// remove() fails if the fsync of the log directory fails.
TEST_F(remote_recovery_marker_test, remove_fails_if_fsync_of_the_log_directory_fails) {
    remote_recovery_marker::create(log_dir_, ops_);
    ops_.fail_fsync_directory_ = true;

    EXPECT_THROW(remote_recovery_marker::remove(log_dir_, ops_), limestone_io_exception);
}

// verify_absent() returns without doing anything if the marker file does not exist.
TEST_F(remote_recovery_marker_test, verify_absent_returns_if_the_marker_file_does_not_exist) {
    EXPECT_NO_THROW(remote_recovery_marker::verify_absent(log_dir_, ops_));
}

// verify_absent() also returns without doing anything if the log directory does not exist.
TEST_F(remote_recovery_marker_test, verify_absent_returns_if_the_log_directory_does_not_exist) {
    boost::filesystem::remove_all(log_dir_);

    EXPECT_NO_THROW(remote_recovery_marker::verify_absent(log_dir_, ops_));
}

// verify_absent() fails if the marker file exists. The exception is not the one of an I/O error, and its message
// contains the path of the marker file and what the operator should do.
TEST_F(remote_recovery_marker_test, verify_absent_fails_if_the_marker_file_exists) {
    remote_recovery_marker::create(log_dir_, ops_);

    try {
        remote_recovery_marker::verify_absent(log_dir_, ops_);
        FAIL() << "verify_absent() did not throw";
    } catch (const limestone_io_exception& e) {
        FAIL() << "unexpected I/O exception: " << e.what();
    } catch (const limestone_exception& e) {
        std::string message = e.what();
        EXPECT_NE(message.find(marker_path_.string()), std::string::npos) << message;
        EXPECT_NE(message.find("Remove the contents of the log directory"), std::string::npos) << message;
    }
}

// verify_absent() fails with the exception of an I/O error if the existence of the marker file cannot be checked.
TEST_F(remote_recovery_marker_test, verify_absent_fails_if_the_existence_cannot_be_checked) {
    ops_.fail_exists_ = true;

    try {
        remote_recovery_marker::verify_absent(log_dir_, ops_);
        FAIL() << "verify_absent() did not throw";
    } catch (const limestone_io_exception& e) {
        EXPECT_EQ(e.error_code(), EACCES);
    }
}

} // namespace limestone::testing
