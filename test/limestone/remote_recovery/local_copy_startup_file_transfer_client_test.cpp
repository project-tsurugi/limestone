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
#include <atomic>
#include <chrono>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <remote_recovery/startup_file_transfer_client_base.h>

#include "datastore_impl.h"
#include "local_copy_startup_file_transfer_client.h"

namespace limestone::testing {

using limestone::internal::remote_file_entry;
using limestone::internal::startup_file_transfer_client_base;

class local_copy_startup_file_transfer_client_test : public ::testing::Test {
protected:
    static constexpr const char* base_location = "/tmp/local_copy_startup_file_transfer_client_test";

    void SetUp() override {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(source_dir());
        boost::filesystem::create_directories(log_dir());
    }

    void TearDown() override {
        boost::filesystem::remove_all(base_location);
    }

    static boost::filesystem::path source_dir() {
        return boost::filesystem::path{base_location} / "source";
    }

    static boost::filesystem::path log_dir() {
        return boost::filesystem::path{base_location} / "log";
    }

    static void write_source_file(boost::filesystem::path const& relative_path, std::string const& content) {
        boost::filesystem::path const path = source_dir() / relative_path;
        boost::filesystem::create_directories(path.parent_path());
        std::ofstream out{path.string(), std::ios::binary};
        out << content;
    }

    static std::string read_file(boost::filesystem::path const& path) {
        std::ifstream in{path.string(), std::ios::binary};
        return std::string{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
    }

    // Lists to the end and returns the received entries in the order received
    static std::vector<remote_file_entry> list_all(
            startup_file_transfer_client_base& client, boost::filesystem::path const& remote_dir, bool recursive) {
        std::vector<remote_file_entry> received{};
        startup_file_transfer_client_base::operation_result result = client.list_files(
            remote_dir, recursive, [&received](std::vector<remote_file_entry> const& entries) {
                received.insert(received.end(), entries.begin(), entries.end());
                return true;
            });
        EXPECT_TRUE(result.success) << result.error_message;
        return received;
    }

    local_copy_transfer_control control_{};
    local_copy_startup_file_transfer_client client_{source_dir(), log_dir(), control_};
};

// connect() succeeds if source_dir exists.
TEST_F(local_copy_startup_file_transfer_client_test, connect_succeeds) {
    startup_file_transfer_client_base::operation_result result = client_.connect();

    EXPECT_TRUE(result.success) << result.error_message;
}

// With the injection by fail_connect(), connect() fails with the injected message.
TEST_F(local_copy_startup_file_transfer_client_test, connect_fails_when_injected) {
    control_.fail_connect("injected connect failure");

    startup_file_transfer_client_base::operation_result result = client_.connect();

    EXPECT_FALSE(result.success);
    EXPECT_EQ(result.error_message, "injected connect failure");
}

// connect() fails if source_dir does not exist (it stands for the case where the source server side
// is not listening).
TEST_F(local_copy_startup_file_transfer_client_test, connect_fails_when_source_dir_is_missing) {
    boost::filesystem::remove_all(source_dir());

    startup_file_transfer_client_base::operation_result result = client_.connect();

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
}

// Before connect(), both list_files() and pull() fail, and no file is copied.
TEST_F(local_copy_startup_file_transfer_client_test, operations_fail_before_connect) {
    write_source_file("a", "data");

    startup_file_transfer_client_base::operation_result list_result =
        client_.list_files(".", false, [](std::vector<remote_file_entry> const&) { return true; });
    startup_file_transfer_client_base::operation_result pull_result = client_.pull("a", "a");

    EXPECT_FALSE(list_result.success);
    EXPECT_FALSE(pull_result.success);
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "a"));
}

// If recursive is false, only the files directly under the directory are returned, in the order of
// the paths, with their sizes.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_non_recursive_returns_only_the_files_directly_under) {
    write_source_file("b", "22");
    write_source_file("a", "1");
    write_source_file("sub/c", "333");
    ASSERT_TRUE(client_.connect().success);

    std::vector<remote_file_entry> entries = list_all(client_, ".", false);

    ASSERT_EQ(entries.size(), 2U);
    EXPECT_EQ(entries[0].path, boost::filesystem::path{"a"});
    EXPECT_EQ(entries[0].size, 1U);
    EXPECT_EQ(entries[1].path, boost::filesystem::path{"b"});
    EXPECT_EQ(entries[1].size, 2U);
}

// If recursive is true, the files under the subdirectories are returned as well. The paths are relative
// to source_dir, not to remote_dir.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_recursive_returns_paths_relative_to_the_source_dir) {
    write_source_file("blob/dir_00/x", "1");
    write_source_file("blob/dir_01/y", "22");
    write_source_file("top", "333");
    ASSERT_TRUE(client_.connect().success);

    std::vector<remote_file_entry> entries = list_all(client_, "blob", true);

    ASSERT_EQ(entries.size(), 2U);
    EXPECT_EQ(entries[0].path, boost::filesystem::path{"blob/dir_00/x"});
    EXPECT_EQ(entries[0].size, 1U);
    EXPECT_EQ(entries[1].path, boost::filesystem::path{"blob/dir_01/y"});
    EXPECT_EQ(entries[1].size, 2U);
}

// The listing is passed to the callback in chunks of the size set by set_list_chunk_size() (5 entries
// in chunks of 2 are passed as 2, 2 and 1).
TEST_F(local_copy_startup_file_transfer_client_test, list_files_passes_the_entries_in_chunks) {
    for (char name = 'a'; name <= 'e'; ++name) {
        write_source_file(std::string{name}, "x");
    }
    control_.set_list_chunk_size(2);
    ASSERT_TRUE(client_.connect().success);
    std::vector<std::size_t> chunk_sizes{};

    startup_file_transfer_client_base::operation_result result = client_.list_files(
        ".", false, [&chunk_sizes](std::vector<remote_file_entry> const& entries) {
            chunk_sizes.push_back(entries.size());
            return true;
        });

    EXPECT_TRUE(result.success) << result.error_message;
    EXPECT_EQ(chunk_sizes, (std::vector<std::size_t>{2U, 2U, 1U}));
}

// The callback is called on a thread other than the one that called list_files().
TEST_F(local_copy_startup_file_transfer_client_test, list_files_calls_the_callback_on_another_thread) {
    write_source_file("a", "x");
    ASSERT_TRUE(client_.connect().success);
    std::thread::id callback_thread{};

    startup_file_transfer_client_base::operation_result result = client_.list_files(
        ".", false, [&callback_thread](std::vector<remote_file_entry> const&) {
            callback_thread = std::this_thread::get_id();
            return true;
        });

    EXPECT_TRUE(result.success) << result.error_message;
    EXPECT_NE(callback_thread, std::thread::id{});
    EXPECT_NE(callback_thread, std::this_thread::get_id());
}

// When the callback returns false, the listing stops without passing the remaining chunks, and
// list_files() returns a failure.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_stops_and_fails_when_the_callback_returns_false) {
    for (char name = 'a'; name <= 'e'; ++name) {
        write_source_file(std::string{name}, "x");
    }
    control_.set_list_chunk_size(2);
    ASSERT_TRUE(client_.connect().success);
    std::size_t call_count = 0;

    startup_file_transfer_client_base::operation_result result = client_.list_files(
        ".", false, [&call_count](std::vector<remote_file_entry> const&) {
            ++call_count;
            return false;
        });

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
    EXPECT_EQ(call_count, 1U);
}

// If there is no entry, it succeeds without calling the callback.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_does_not_call_the_callback_for_an_empty_dir) {
    ASSERT_TRUE(client_.connect().success);
    std::size_t call_count = 0;

    startup_file_transfer_client_base::operation_result result = client_.list_files(
        ".", true, [&call_count](std::vector<remote_file_entry> const&) {
            ++call_count;
            return true;
        });

    EXPECT_TRUE(result.success) << result.error_message;
    EXPECT_EQ(call_count, 0U);
}

// list_files() for the directory injected by fail_list_files() fails with the injected message without
// calling the callback. It does not affect the other directories.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_fails_when_injected) {
    write_source_file("blob/x", "1");
    write_source_file("a", "1");
    control_.fail_list_files("blob", "injected list failure");
    ASSERT_TRUE(client_.connect().success);
    std::size_t call_count = 0;

    startup_file_transfer_client_base::operation_result result = client_.list_files(
        "blob", true, [&call_count](std::vector<remote_file_entry> const&) {
            ++call_count;
            return true;
        });

    EXPECT_FALSE(result.success);
    EXPECT_EQ(result.error_message, "injected list failure");
    EXPECT_EQ(call_count, 0U);
    // A directory that is not the target of the injection succeeds
    EXPECT_EQ(list_all(client_, ".", false).size(), 1U);
}

// When the listing finds a symbolic link, the whole listing fails, even if the target is a regular file.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_fails_when_a_symbolic_link_is_found) {
    write_source_file("pwal_0000", "0123456789");
    write_source_file("blob/1.blob", "abc");
    boost::filesystem::create_symlink(source_dir() / "pwal_0000", source_dir() / "blob" / "link");
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result flat =
        client_.list_files("blob", false, [](std::vector<remote_file_entry> const&) { return true; });
    startup_file_transfer_client_base::operation_result recursive =
        client_.list_files(".", true, [](std::vector<remote_file_entry> const&) { return true; });

    EXPECT_FALSE(flat.success);
    EXPECT_NE(flat.error_message.find("neither a regular file nor a directory"), std::string::npos)
        << flat.error_message;
    EXPECT_FALSE(recursive.success);
}

// When remote_dir itself is a symbolic link, the listing fails, even if the target is a directory.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_fails_when_the_dir_is_a_symbolic_link) {
    write_source_file("blob/1.blob", "abc");
    boost::filesystem::create_symlink(source_dir() / "blob", source_dir() / "blob_link");
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result result =
        client_.list_files("blob_link", false, [](std::vector<remote_file_entry> const&) { return true; });

    EXPECT_FALSE(result.success);
    EXPECT_NE(result.error_message.find("not a directory"), std::string::npos) << result.error_message;
}

// The listing fails when remote_dir is empty or an absolute path. It also fails when the callback is empty.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_fails_with_an_invalid_argument) {
    write_source_file("pwal_0000", "0123456789");
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result empty_dir =
        client_.list_files("", false, [](std::vector<remote_file_entry> const&) { return true; });
    startup_file_transfer_client_base::operation_result absolute_dir =
        client_.list_files(source_dir(), false, [](std::vector<remote_file_entry> const&) { return true; });
    startup_file_transfer_client_base::operation_result empty_callback =
        client_.list_files(".", false, startup_file_transfer_client_base::entries_callback_type{});

    EXPECT_FALSE(empty_dir.success);
    EXPECT_NE(empty_dir.error_message.find("remote_dir must be a relative path"), std::string::npos)
        << empty_dir.error_message;
    EXPECT_FALSE(absolute_dir.success);
    EXPECT_NE(absolute_dir.error_message.find("remote_dir must be a relative path"), std::string::npos)
        << absolute_dir.error_message;
    EXPECT_FALSE(empty_callback.success);
    EXPECT_NE(empty_callback.error_message.find("callback is empty"), std::string::npos)
        << empty_callback.error_message;
}

// pull of a symbolic link fails even if its target is a regular file, and creates no file.
TEST_F(local_copy_startup_file_transfer_client_test, pull_fails_for_a_symbolic_link) {
    write_source_file("pwal_0000", "0123456789");
    boost::filesystem::create_symlink(source_dir() / "pwal_0000", source_dir() / "link");
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result result = client_.pull("link", "link");

    EXPECT_FALSE(result.success);
    EXPECT_NE(result.error_message.find("not a regular file"), std::string::npos) << result.error_message;
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "link"));
}

// list_files() fails if remote_dir does not exist.
TEST_F(local_copy_startup_file_transfer_client_test, list_files_fails_when_the_dir_is_missing) {
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result result =
        client_.list_files("missing", false, [](std::vector<remote_file_entry> const&) { return true; });

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
}

// pull() copies the content of the file (a file larger than the buffer of the read and write) and
// records the completion.
TEST_F(local_copy_startup_file_transfer_client_test, pull_copies_the_file) {
    std::string const content(200000, 'z');
    write_source_file("pwal_0000", content);
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result result = client_.pull("pwal_0000", "pwal_0000");

    EXPECT_TRUE(result.success) << result.error_message;
    EXPECT_EQ(read_file(log_dir() / "pwal_0000"), content);
    EXPECT_EQ(control_.completed_pulls(), (std::vector<boost::filesystem::path>{"pwal_0000"}));
}

// pull() creates the parent directories of the destination. local_path may differ from remote_path.
TEST_F(local_copy_startup_file_transfer_client_test, pull_creates_the_parent_dirs_and_accepts_a_different_local_path) {
    write_source_file("blob/dir_00/x", "blob data");
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result result = client_.pull("blob/dir_00/x", "other/dir/y");

    EXPECT_TRUE(result.success) << result.error_message;
    EXPECT_EQ(read_file(log_dir() / "other/dir/y"), "blob data");
}

// pull() for the file injected by fail_pull() fails with the injected message without copying. It does
// not affect the other files and is not recorded as completed.
TEST_F(local_copy_startup_file_transfer_client_test, pull_fails_when_injected) {
    write_source_file("a", "data");
    write_source_file("b", "data");
    control_.fail_pull("a", "injected pull failure");
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result failed = client_.pull("a", "a");
    startup_file_transfer_client_base::operation_result succeeded = client_.pull("b", "b");

    EXPECT_FALSE(failed.success);
    EXPECT_EQ(failed.error_message, "injected pull failure");
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "a"));
    EXPECT_TRUE(succeeded.success) << succeeded.error_message;
    EXPECT_EQ(control_.completed_pulls(), (std::vector<boost::filesystem::path>{"b"}));
}

// pull() fails if the source file does not exist, and it is not recorded as completed.
TEST_F(local_copy_startup_file_transfer_client_test, pull_fails_when_the_source_file_is_missing) {
    ASSERT_TRUE(client_.connect().success);

    startup_file_transfer_client_base::operation_result result = client_.pull("missing", "missing");

    EXPECT_FALSE(result.success);
    EXPECT_FALSE(result.error_message.empty());
    EXPECT_TRUE(control_.completed_pulls().empty());
}

// pull() for the file injected by delay_pull() does not end earlier than the given time.
TEST_F(local_copy_startup_file_transfer_client_test, delay_pull_delays_the_pull) {
    write_source_file("a", "data");
    control_.delay_pull("a", std::chrono::milliseconds{200});
    ASSERT_TRUE(client_.connect().success);

    std::chrono::steady_clock::time_point const begin = std::chrono::steady_clock::now();
    startup_file_transfer_client_base::operation_result result = client_.pull("a", "a");
    std::chrono::steady_clock::duration const elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_TRUE(result.success) << result.error_message;
    EXPECT_GE(elapsed, std::chrono::milliseconds{200});
}

// The pull() held by hold_pull() does not copy until release_pull(). Meanwhile, pull() for another
// file completes first.
TEST_F(local_copy_startup_file_transfer_client_test, hold_pull_decides_the_order_of_completion) {
    write_source_file("a", "data");
    write_source_file("b", "data");
    control_.hold_pull("a");
    ASSERT_TRUE(client_.connect().success);
    startup_file_transfer_client_base::operation_result result_a{};
    std::thread thread_a{[this, &result_a] { result_a = client_.pull("a", "a"); }};
    ASSERT_TRUE(control_.wait_for_pull_start("a", std::chrono::seconds{10}));

    // b completes while a is held
    startup_file_transfer_client_base::operation_result result_b = client_.pull("b", "b");
    EXPECT_TRUE(result_b.success) << result_b.error_message;
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "a"));

    control_.release_pull("a");
    thread_a.join();

    EXPECT_TRUE(result_a.success) << result_a.error_message;
    EXPECT_EQ(control_.completed_pulls(), (std::vector<boost::filesystem::path>{"b", "a"}));
}

// A pull() beyond max_concurrent_pulls() does not start until a slot is released, and starts when one is.
TEST_F(local_copy_startup_file_transfer_client_test, pulls_beyond_max_concurrent_pulls_wait_for_a_slot) {
    write_source_file("a", "data");
    write_source_file("b", "data");
    write_source_file("c", "data");
    control_.set_max_concurrent_pulls(2);
    control_.hold_pull("a");
    control_.hold_pull("b");
    ASSERT_TRUE(client_.connect().success);
    EXPECT_EQ(client_.max_concurrent_pulls(), 2U);
    startup_file_transfer_client_base::operation_result result_a{};
    startup_file_transfer_client_base::operation_result result_b{};
    startup_file_transfer_client_base::operation_result result_c{};
    std::thread thread_a{[this, &result_a] { result_a = client_.pull("a", "a"); }};
    std::thread thread_b{[this, &result_b] { result_b = client_.pull("b", "b"); }};
    ASSERT_TRUE(control_.wait_for_pull_start("a", std::chrono::seconds{10}));
    ASSERT_TRUE(control_.wait_for_pull_start("b", std::chrono::seconds{10}));

    // c does not start because both slots are taken
    std::thread thread_c{[this, &result_c] { result_c = client_.pull("c", "c"); }};
    EXPECT_FALSE(control_.wait_for_pull_start("c", std::chrono::milliseconds{200}));

    // c starts when a ends and a slot is released
    control_.release_pull("a");
    EXPECT_TRUE(control_.wait_for_pull_start("c", std::chrono::seconds{10}));
    control_.release_pull("b");
    thread_a.join();
    thread_b.join();
    thread_c.join();

    EXPECT_TRUE(result_a.success) << result_a.error_message;
    EXPECT_TRUE(result_b.success) << result_b.error_message;
    EXPECT_TRUE(result_c.success) << result_c.error_message;
}

// disconnect() makes both the held pull() and the pull() waiting for a slot return failures. Neither
// file is copied.
TEST_F(local_copy_startup_file_transfer_client_test, disconnect_fails_the_pulls_in_progress_and_waiting) {
    write_source_file("a", "data");
    write_source_file("b", "data");
    control_.set_max_concurrent_pulls(1);
    control_.hold_pull("a");
    ASSERT_TRUE(client_.connect().success);
    startup_file_transfer_client_base::operation_result result_a{};
    startup_file_transfer_client_base::operation_result result_b{};
    // a is held, and b is waiting for a slot to be released
    std::thread thread_a{[this, &result_a] { result_a = client_.pull("a", "a"); }};
    ASSERT_TRUE(control_.wait_for_pull_start("a", std::chrono::seconds{10}));
    std::thread thread_b{[this, &result_b] { result_b = client_.pull("b", "b"); }};
    EXPECT_FALSE(control_.wait_for_pull_start("b", std::chrono::milliseconds{200}));

    startup_file_transfer_client_base::operation_result disconnect_result = client_.disconnect();
    thread_a.join();
    thread_b.join();

    EXPECT_TRUE(disconnect_result.success) << disconnect_result.error_message;
    EXPECT_FALSE(result_a.success);
    EXPECT_FALSE(result_b.success);
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "a"));
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "b"));
    EXPECT_TRUE(control_.completed_pulls().empty());
}

// After disconnect(), both list_files() and pull() fail.
TEST_F(local_copy_startup_file_transfer_client_test, operations_fail_after_disconnect) {
    write_source_file("a", "data");
    ASSERT_TRUE(client_.connect().success);
    ASSERT_TRUE(client_.disconnect().success);

    startup_file_transfer_client_base::operation_result list_result =
        client_.list_files(".", false, [](std::vector<remote_file_entry> const&) { return true; });
    startup_file_transfer_client_base::operation_result pull_result = client_.pull("a", "a");

    EXPECT_FALSE(list_result.success);
    EXPECT_FALSE(pull_result.success);
}

// While the factory is alive, datastore_impl creates the implementation for tests. When it is
// destroyed, the default implementation is restored.
TEST_F(local_copy_startup_file_transfer_client_test, factory_replaces_the_client_the_datastore_creates) {
    write_source_file("a", "data");
    {
        local_copy_startup_file_transfer_client_factory factory{source_dir(), control_};

        std::unique_ptr<startup_file_transfer_client_base> client =
            limestone::api::datastore_impl::create_startup_file_transfer_client(log_dir(), {});

        ASSERT_NE(client, nullptr);
        ASSERT_NE(dynamic_cast<local_copy_startup_file_transfer_client*>(client.get()), nullptr);
        ASSERT_TRUE(client->connect().success);
        EXPECT_TRUE(client->pull("a", "a").success);
        EXPECT_EQ(read_file(log_dir() / "a"), "data");
    }

    // When the factory is destroyed, the default is restored
    std::unique_ptr<startup_file_transfer_client_base> client =
        limestone::api::datastore_impl::create_startup_file_transfer_client(log_dir(), {});

    ASSERT_NE(client, nullptr);
    EXPECT_EQ(dynamic_cast<local_copy_startup_file_transfer_client*>(client.get()), nullptr);
}

} // namespace limestone::testing
