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
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/filesystem.hpp>

#include <gtest/gtest.h>

#include <limestone/api/limestone_exception.h>

#include <file_operations.h>
#include <input_file_queue.h>
#include <logdir_file_registry.h>
#include <log_entry/file_write_state.h>
#include <remote_recovery/remote_recovery.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/transfer_target.h>

#include "local_copy_startup_file_transfer_client.h"

namespace limestone::testing {

using limestone::api::limestone_exception;
using limestone::api::limestone_io_exception;
using limestone::internal::file_write_state;
using limestone::internal::real_file_operations;
using limestone::internal::remote_file_entry;
using limestone::internal::remote_recovery;
using limestone::internal::scan_input;
using limestone::internal::startup_file_transfer_client_base;
using limestone::internal::transfer_targets;

namespace {

constexpr const char* base_location = "/tmp/remote_recovery_test";

// The limit of waiting for a condition to hold. It returns at once when the condition holds
constexpr std::chrono::milliseconds wait_limit{5000};

// The time after which something is considered to be waiting: if no result comes within it, it is waiting
constexpr std::chrono::milliseconds wait_check_time{100};

// A client that can hold list_files() before the callback of a given chunk, and inject failures and exceptions.
// The operations are passed to the inner client
class injecting_client : public startup_file_transfer_client_base {
public:
    explicit injecting_client(startup_file_transfer_client_base& inner) : inner_(inner) {}

    // Holds before the callback of the chunk of chunk_index (0-based), until release_listing() or the
    // disconnection
    void hold_listing_before_chunk(std::size_t chunk_index) {
        std::lock_guard<std::mutex> lock{mutex_};
        held_chunk_ = chunk_index;
    }

    void release_listing() {
        {
            std::lock_guard<std::mutex> lock{mutex_};
            held_chunk_.reset();
        }
        changed_.notify_all();
    }

    // Waits until the listing reaches the position to hold
    [[nodiscard]] bool wait_for_listing_held(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock{mutex_};
        return changed_.wait_for(lock, timeout, [this] { return holding_; });
    }

    // Makes list_files() throw an exception derived from std::exception
    void throw_exception_in_list_files() {
        throw_exception_in_list_files_ = true;
    }

    // Makes list_files() throw an exception not derived from std::exception
    void throw_non_exception_in_list_files() {
        throw_non_exception_in_list_files_ = true;
    }

    // Makes disconnect() return a failure after disconnecting
    void fail_disconnect() {
        fail_disconnect_ = true;
    }

    [[nodiscard]] int disconnect_count() const {
        return disconnect_count_.load();
    }

    [[nodiscard]] operation_result connect() override {
        return inner_.connect();
    }

    [[nodiscard]] operation_result list_files(
            boost::filesystem::path const& remote_dir, bool recursive, entries_callback_type const& callback) override {
        if (throw_exception_in_list_files_) {
            throw std::runtime_error("injected exception in list_files");
        }
        if (throw_non_exception_in_list_files_) {
            throw 1;  // NOLINT(hicpp-exception-baseclass)
        }
        std::size_t chunk_index = 0;
        return inner_.list_files(remote_dir, recursive,
                [this, &callback, &chunk_index](std::vector<remote_file_entry> const& entries) {
                    wait_before_chunk(chunk_index);
                    ++chunk_index;
                    return callback(entries);
                });
    }

    [[nodiscard]] operation_result pull(
            boost::filesystem::path const& remote_path, boost::filesystem::path const& local_path) override {
        return inner_.pull(remote_path, local_path);
    }

    [[nodiscard]] std::size_t max_concurrent_pulls() const override {
        return inner_.max_concurrent_pulls();
    }

    [[nodiscard]] operation_result disconnect() override {
        ++disconnect_count_;
        {
            std::lock_guard<std::mutex> lock{mutex_};
            disconnected_ = true;
        }
        changed_.notify_all();
        operation_result result = inner_.disconnect();
        if (fail_disconnect_) {
            return {false, "injected disconnect failure"};
        }
        return result;
    }

private:
    void wait_before_chunk(std::size_t chunk_index) {
        std::unique_lock<std::mutex> lock{mutex_};
        if (! held_chunk_ || *held_chunk_ != chunk_index) {
            return;
        }
        holding_ = true;
        changed_.notify_all();
        changed_.wait(lock, [this, chunk_index] {
            return ! held_chunk_ || *held_chunk_ != chunk_index || disconnected_;
        });
        holding_ = false;
    }

    startup_file_transfer_client_base& inner_;
    std::mutex mutex_{};
    std::condition_variable changed_{};
    std::optional<std::size_t> held_chunk_{};
    bool holding_{false};
    bool disconnected_{false};
    std::atomic_bool throw_exception_in_list_files_{false};
    std::atomic_bool throw_non_exception_in_list_files_{false};
    std::atomic_bool fail_disconnect_{false};
    std::atomic_int disconnect_count_{0};
};

// Makes the selected operations fail
class failing_file_operations : public real_file_operations {
public:
    size_t fwrite(const void* ptr, size_t size, size_t count, FILE* stream) override {
        if (throw_in_fwrite_) {
            throw 1;  // NOLINT(hicpp-exception-baseclass)
        }
        if (fail_fwrite_) {
            errno = ENOSPC;
            return 0;
        }
        return real_file_operations::fwrite(ptr, size, count, stream);
    }
    ssize_t pread(int fd, void* buf, size_t count, off_t offset) override {
        if (throw_in_pread_) {
            throw 1;  // NOLINT(hicpp-exception-baseclass)
        }
        if (fail_pread_) {
            errno = EIO;
            return -1;
        }
        return real_file_operations::pread(fd, buf, count, offset);
    }

    std::atomic_bool fail_fwrite_{false};
    std::atomic_bool fail_pread_{false};
    // throw an exception not derived from std::exception
    std::atomic_bool throw_in_fwrite_{false};
    std::atomic_bool throw_in_pread_{false};
};

// Counts the calls of fclose()
class fclose_counting_file_operations : public real_file_operations {
public:
    int fclose(FILE* stream) override {
        ++fclose_count_;
        return real_file_operations::fclose(stream);
    }

    std::atomic_int fclose_count_{0};
};

const boost::filesystem::path epoch_file{"epoch"};
const boost::filesystem::path manifest_file{"limestone-manifest.json"};
const boost::filesystem::path wal_a{"pwal_0000.0001"};
const boost::filesystem::path wal_b{"pwal_0001.0001"};
const boost::filesystem::path locator{"pwal_0000.compacted.locator"};
const boost::filesystem::path compacted{"pwal_0000.compacted"};
const boost::filesystem::path blob_a{"blob/dir_00/0000000000000001.blob"};
const boost::filesystem::path blob_b{"blob/dir_01/0000000000000002.blob"};
const boost::filesystem::path blob_c{"blob/dir_02/0000000000000003.blob"};
const boost::filesystem::path not_blob{"blob/dir_00/note.txt"};

} // namespace

class remote_recovery_test : public ::testing::Test {
protected:
    void SetUp() override {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(source_dir() / "blob");
        boost::filesystem::create_directories(log_dir() / "blob");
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

    static void write_source_file(boost::filesystem::path const& relative_path, std::size_t size) {
        boost::filesystem::path const path = source_dir() / relative_path;
        boost::filesystem::create_directories(path.parent_path());
        std::ofstream out{path.string(), std::ios::binary};
        out << std::string(size, 'x');
    }

    // Puts two WAL files, a locator file, a compacted WAL file, three BLOB files and one file that is not a BLOB
    // file on the source side. Each BLOB file has 10 bytes
    static void write_all_source_files() {
        write_source_file(wal_a, 1);
        write_source_file(wal_b, 1);
        write_source_file(locator, 1);
        write_source_file(compacted, 1);
        write_source_file(blob_a, 10);
        write_source_file(blob_b, 10);
        write_source_file(blob_c, 10);
        write_source_file(not_blob, 10);
    }

    static transfer_targets all_targets() {
        transfer_targets targets{};
        targets.ok = true;
        targets.wal_files = {{wal_a, 1}, {wal_b, 1}};
        targets.locator_files = {{locator, 1}};
        targets.compacted_files = {{compacted, 1}};
        return targets;
    }

    // Waits until the condition holds. Returns true if it holds by the limit
    static bool wait_for(std::function<bool()> const& condition) {
        std::chrono::steady_clock::time_point const deadline = std::chrono::steady_clock::now() + wait_limit;
        while (! condition()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    bool wait_for_completed_pull(boost::filesystem::path const& path) {
        return wait_for([this, &path] {
            std::vector<boost::filesystem::path> const completed = control_.completed_pulls();
            return std::find(completed.begin(), completed.end(), path) != completed.end();
        });
    }

    // Checks the recorded failure. For the cause, checks that it contains cause_part
    static void expect_failure(remote_recovery const& recovery, std::string const& operation,
                               boost::filesystem::path const& target, std::string const& cause_part) {
        std::optional<limestone::internal::transfer_failure> const failure = recovery.failure();
        ASSERT_TRUE(failure.has_value());
        EXPECT_EQ(failure->operation, operation);
        EXPECT_EQ(failure->target, target);
        EXPECT_NE(failure->cause.find(cause_part), std::string::npos) << failure->cause;
    }

    static constexpr std::uint64_t large_capacity = 1000;

    local_copy_transfer_control control_{};
    local_copy_startup_file_transfer_client local_client_{source_dir(), log_dir(), control_};
    // The client to pass to remote_recovery. After it is passed, the tests still touch it through client_ for the
    // injection (only while remote_recovery holds it)
    std::unique_ptr<injecting_client> owned_client_{std::make_unique<injecting_client>(local_client_)};
    injecting_client& client_{*owned_client_};
    real_file_operations real_ops_{};
    limestone::internal::logdir_file_registry registry_{};
};

// The files of all the kinds arrive, and the transfer completes successfully. The WAL files enter the input queue,
// and the queue is closed. The state of the compacted WAL files becomes written. The file that is not a BLOB file
// is not pulled. stop() after the success changes neither the queue nor the state.
TEST_F(remote_recovery_test, pulls_the_files_of_all_kinds) {
    write_all_source_files();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_FALSE(recovery.failure().has_value());
    for (boost::filesystem::path const& path : {wal_a, wal_b, locator, compacted, blob_a, blob_b, blob_c}) {
        EXPECT_TRUE(boost::filesystem::exists(log_dir() / path)) << path.string();
    }
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / not_blob));
    EXPECT_EQ(control_.completed_pulls().size(), 7U);
    // the files other than the BLOB files are registered in the registry of the files in the log directory
    EXPECT_EQ(registry_.files(), (std::set<boost::filesystem::path>{log_dir() / wal_a, log_dir() / wal_b,
                                                                    log_dir() / locator, log_dir() / compacted}));

    std::set<boost::filesystem::path> queued{};
    while (std::optional<scan_input> input = recovery.wal_file_queue().pop()) {
        queued.emplace(input->path());
    }
    EXPECT_EQ(queued, (std::set<boost::filesystem::path>{log_dir() / wal_a, log_dir() / wal_b}));
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::written);

    recovery.stop();
    recovery.stop();
    // stop() after the success does not disconnect
    EXPECT_EQ(client_.disconnect_count(), 0);
    EXPECT_FALSE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::written);
    EXPECT_FALSE(recovery.failure().has_value());
}

// The files are pulled in the order of the kinds (the WAL files, the locator file, the compacted WAL file, the
// BLOB files). Within a kind, they are pulled in the given order. Checked with one pull at a time.
TEST_F(remote_recovery_test, pulls_in_the_order_of_the_kinds) {
    write_all_source_files();
    control_.set_max_concurrent_pulls(1);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_EQ(control_.completed_pulls(),
              (std::vector<boost::filesystem::path>{wal_a, wal_b, locator, compacted, blob_a, blob_b, blob_c}));
}

// A WAL file enters the input queue only after its pull succeeds. The queue is not closed until all the WAL files
// have entered it.
TEST_F(remote_recovery_test, wal_file_enters_the_queue_only_after_its_pull_succeeds) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    std::optional<scan_input> first = recovery.wal_file_queue().pop();
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->path(), log_dir() / wal_b);

    // the pull of wal_a is held. The queue is empty and not closed, so pop waits
    std::future<std::optional<scan_input>> waiting =
            std::async(std::launch::async, [&recovery] { return recovery.wal_file_queue().pop(); });
    EXPECT_EQ(waiting.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(wal_a);

    std::optional<scan_input> second = waiting.get();
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->path(), log_dir() / wal_a);
    EXPECT_FALSE(recovery.wal_file_queue().pop().has_value());
    EXPECT_FALSE(recovery.wal_file_queue().aborted());
    EXPECT_TRUE(recovery.wait_until_finished());
}

// If there is no WAL file, the input queue is closed at start_pulls() (without waiting for the other pulls).
TEST_F(remote_recovery_test, queue_is_closed_at_the_start_if_there_is_no_wal_file) {
    write_all_source_files();
    control_.hold_pull(compacted);
    transfer_targets targets = all_targets();
    targets.wal_files.clear();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(targets, large_capacity);

    EXPECT_FALSE(recovery.wal_file_queue().pop().has_value());
    EXPECT_FALSE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::writing);

    control_.release_pull(compacted);
    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::written);
}

// If there is no compacted WAL file, the state becomes written at start_pulls().
TEST_F(remote_recovery_test, state_becomes_written_at_the_start_if_there_is_no_compacted_file) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    transfer_targets targets = all_targets();
    targets.locator_files.clear();
    targets.compacted_files.clear();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::writing);
    recovery.start_blob_listing();
    recovery.start_pulls(targets, large_capacity);

    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::written);

    control_.release_pull(wal_a);
    EXPECT_TRUE(recovery.wait_until_finished());
}

// If there are multiple compacted WAL files, the state stays writing until all their pulls succeed.
TEST_F(remote_recovery_test, state_stays_writing_until_all_the_compacted_files_are_pulled) {
    boost::filesystem::path const second_compacted{"pwal_0001.compacted"};
    write_all_source_files();
    write_source_file(second_compacted, 1);
    control_.hold_pull(second_compacted);
    transfer_targets targets = all_targets();
    targets.compacted_files.push_back({second_compacted, 1});
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(targets, large_capacity);

    ASSERT_TRUE(wait_for_completed_pull(compacted));
    ASSERT_TRUE(control_.wait_for_pull_start(second_compacted, wait_limit));
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::writing);

    control_.release_pull(second_compacted);
    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::written);
}

// wait_for_locator_files() waits until the pulls of the locator files succeed. It does not wait for the pull of
// the compacted WAL file.
TEST_F(remote_recovery_test, wait_for_locator_files_waits_until_the_locator_files_are_pulled) {
    write_all_source_files();
    control_.hold_pull(locator);
    control_.hold_pull(compacted);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    std::future<bool> waited =
        std::async(std::launch::async, [&recovery] { return recovery.wait_for_locator_files(); });
    EXPECT_TRUE(control_.wait_for_pull_start(locator, wait_limit));
    EXPECT_EQ(waited.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(locator);
    ASSERT_EQ(waited.wait_for(wait_limit), std::future_status::ready);
    EXPECT_TRUE(waited.get());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::writing);

    control_.release_pull(compacted);
    EXPECT_TRUE(recovery.wait_until_finished());
}

// wait_for_compacted_files() waits until the pulls of the compacted WAL files succeed.
TEST_F(remote_recovery_test, wait_for_compacted_files_waits_until_the_compacted_files_are_pulled) {
    write_all_source_files();
    control_.hold_pull(compacted);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    std::future<bool> waited =
        std::async(std::launch::async, [&recovery] { return recovery.wait_for_compacted_files(); });
    EXPECT_TRUE(control_.wait_for_pull_start(compacted, wait_limit));
    EXPECT_EQ(waited.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(compacted);
    ASSERT_EQ(waited.wait_for(wait_limit), std::future_status::ready);
    EXPECT_TRUE(waited.get());
    EXPECT_TRUE(recovery.wait_until_finished());
}

// If there is no locator file and no compacted WAL file to transfer, the waiting functions return true at once.
TEST_F(remote_recovery_test, wait_functions_return_at_once_if_there_is_no_file_to_wait_for) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    transfer_targets targets = all_targets();
    targets.locator_files.clear();
    targets.compacted_files.clear();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(targets, large_capacity);

    EXPECT_TRUE(recovery.wait_for_locator_files());
    EXPECT_TRUE(recovery.wait_for_compacted_files());

    control_.release_pull(wal_a);
    EXPECT_TRUE(recovery.wait_until_finished());
}

// If the transfer is cancelled before the pulls succeed, the waiting functions return false.
TEST_F(remote_recovery_test, wait_functions_return_false_if_the_transfer_is_cancelled) {
    write_all_source_files();
    control_.set_max_concurrent_pulls(1);
    control_.fail_pull(locator, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_for_locator_files());
    EXPECT_FALSE(recovery.wait_for_compacted_files());
    expect_failure(recovery, "pull", locator, "injected pull failure");
}

// Even if the transfer is cancelled after the pulls of a kind have succeeded, the waiting function of that kind
// returns true.
TEST_F(remote_recovery_test, wait_for_locator_files_returns_true_if_the_transfer_is_cancelled_after_their_pulls) {
    write_all_source_files();
    control_.set_max_concurrent_pulls(1);
    control_.fail_pull(compacted, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    EXPECT_TRUE(recovery.wait_for_locator_files());
    EXPECT_FALSE(recovery.wait_for_compacted_files());
}

// cancelled() returns false during the transfer and after it has succeeded.
TEST_F(remote_recovery_test, cancelled_returns_false_during_and_after_a_successful_transfer) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    EXPECT_FALSE(recovery.cancelled());
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    ASSERT_TRUE(control_.wait_for_pull_start(wal_a, wait_limit));
    EXPECT_FALSE(recovery.cancelled());

    control_.release_pull(wal_a);
    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_FALSE(recovery.cancelled());

    // stop() after the success is not a cancellation
    recovery.stop();
    EXPECT_FALSE(recovery.cancelled());
}

// cancelled() returns true after a failure has cancelled the transfer.
TEST_F(remote_recovery_test, cancelled_returns_true_after_a_failure) {
    write_all_source_files();
    control_.fail_pull(wal_a, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    EXPECT_TRUE(recovery.cancelled());
    EXPECT_TRUE(recovery.failure().has_value());
}

// cancelled() returns true after stop() before the completion has cancelled the transfer. No failure is
// recorded.
TEST_F(remote_recovery_test, cancelled_returns_true_after_stop_before_the_completion) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    ASSERT_TRUE(control_.wait_for_pull_start(wal_a, wait_limit));

    recovery.stop();

    EXPECT_TRUE(recovery.cancelled());
    EXPECT_FALSE(recovery.failure().has_value());
}

// The BLOB files are pulled without waiting for the listing to complete.
TEST_F(remote_recovery_test, blob_files_are_pulled_before_the_listing_completes) {
    write_all_source_files();
    control_.set_list_chunk_size(1);
    client_.hold_listing_before_chunk(1);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    // the listing is held after passing one chunk. The BLOB file in that chunk arrives
    ASSERT_TRUE(client_.wait_for_listing_held(wait_limit));
    EXPECT_TRUE(wait_for_completed_pull(blob_a));
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / blob_c));

    client_.release_listing();
    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / blob_c));
}

// If a pull fails, the transfer is cancelled: the input queue is aborted, the state becomes failed, and the
// remaining files are not pulled.
TEST_F(remote_recovery_test, pull_failure_cancels_the_transfer) {
    write_all_source_files();
    control_.set_max_concurrent_pulls(1);
    control_.fail_pull(wal_b, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", wal_b, "injected pull failure");
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
    EXPECT_FALSE(recovery.wal_file_queue().pop().has_value());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
    EXPECT_EQ(control_.completed_pulls(), (std::vector<boost::filesystem::path>{wal_a}));
}

// The state becomes failed also by a failure after the pull of the compacted WAL file has succeeded.
TEST_F(remote_recovery_test, failure_after_the_compacted_file_is_pulled_makes_the_state_failed) {
    write_all_source_files();
    control_.set_max_concurrent_pulls(1);
    control_.fail_pull(blob_b, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", blob_b, "injected pull failure");
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
}

// If the listing fails, the transfer is cancelled. The pull threads also stop.
TEST_F(remote_recovery_test, listing_failure_cancels_the_transfer) {
    write_all_source_files();
    control_.fail_list_files("blob", "injected listing failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "list", "blob", "injected listing failure");
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
}

// If the total size of the BLOB files received so far exceeds the capacity at start_pulls(), start_pulls() throws
// and cancels the transfer.
TEST_F(remote_recovery_test, start_pulls_throws_if_the_blob_files_already_exceed_the_capacity) {
    write_all_source_files();
    control_.set_list_chunk_size(1);
    client_.hold_listing_before_chunk(2);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    // wait until two chunks, which include one BLOB file (10 bytes), have been received
    ASSERT_TRUE(client_.wait_for_listing_held(wait_limit));

    EXPECT_THROW(recovery.start_pulls(all_targets(), 9), limestone_exception);

    expect_failure(recovery, "list", "blob", "exceeds the capacity");
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
    EXPECT_TRUE(control_.completed_pulls().empty());
}

// If the BLOB files received after start_pulls() make the total size exceed the capacity, the transfer is
// cancelled.
TEST_F(remote_recovery_test, blob_files_exceeding_the_capacity_after_the_start_cancel_the_transfer) {
    write_all_source_files();
    client_.hold_listing_before_chunk(0);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    ASSERT_TRUE(client_.wait_for_listing_held(wait_limit));
    // the three BLOB files have 30 bytes in total. The capacity is one byte less
    recovery.start_pulls(all_targets(), 29);
    client_.release_listing();

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "list", "blob", "exceeds the capacity");
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / blob_c));
}

// If the total size is exactly the capacity, the transfer succeeds.
TEST_F(remote_recovery_test, blob_files_of_exactly_the_capacity_are_pulled) {
    write_all_source_files();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), 30);

    EXPECT_TRUE(recovery.wait_until_finished());
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / blob_c));
}

// If appending to the list file of the BLOB files fails, the transfer is cancelled.
TEST_F(remote_recovery_test, failure_of_appending_to_the_blob_list_file_cancels_the_transfer) {
    write_all_source_files();
    failing_file_operations ops{};
    ops.fail_fwrite_ = true;
    remote_recovery recovery(std::move(owned_client_), log_dir(), ops, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "list", "blob", "Failed to write");
}

// If reading the list file of the BLOB files fails (an exception inside a pull thread), the transfer is cancelled.
TEST_F(remote_recovery_test, failure_of_reading_the_blob_list_file_cancels_the_transfer) {
    write_all_source_files();
    failing_file_operations ops{};
    ops.fail_pread_ = true;
    remote_recovery recovery(std::move(owned_client_), log_dir(), ops, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", "", "Failed to read");
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
}

// stop() before the completion cancels the rest of the transfer and waits for the threads to end. It is not
// recorded as a failure.
TEST_F(remote_recovery_test, stop_before_the_completion_cancels_the_transfer) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    ASSERT_TRUE(control_.wait_for_pull_start(wal_a, wait_limit));

    recovery.stop();

    EXPECT_FALSE(recovery.wait_until_finished());
    EXPECT_FALSE(recovery.failure().has_value());
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / wal_a));
}

// stop() before start_pulls() cancels the listing and waits for the listing thread to end.
TEST_F(remote_recovery_test, stop_before_start_pulls_cancels_the_listing) {
    write_all_source_files();
    client_.hold_listing_before_chunk(0);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    ASSERT_TRUE(client_.wait_for_listing_held(wait_limit));

    recovery.stop();

    EXPECT_FALSE(recovery.failure().has_value());
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
}

// stop() of an object that is not connected does nothing (it does not disconnect either).
TEST_F(remote_recovery_test, stop_without_connect_does_nothing) {
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);

    recovery.stop();

    EXPECT_EQ(client_.disconnect_count(), 0);
    EXPECT_FALSE(recovery.failure().has_value());
    EXPECT_FALSE(recovery.wal_file_queue().aborted());
}

// stop() of an object that is only connected disconnects.
TEST_F(remote_recovery_test, stop_after_connect_disconnects) {
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.stop();

    EXPECT_EQ(client_.disconnect_count(), 1);
    EXPECT_FALSE(recovery.failure().has_value());
}

// Even if the object is destroyed without stop(), the destructor cancels the transfer and waits for the threads
// to end.
TEST_F(remote_recovery_test, destructor_stops_the_threads) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    std::shared_ptr<std::atomic<file_write_state>> state{};
    {
        remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
        recovery.connect();
        state = recovery.compacted_file_state();
        recovery.start_blob_listing();
        recovery.start_pulls(all_targets(), large_capacity);
        ASSERT_TRUE(control_.wait_for_pull_start(wal_a, wait_limit));
    }

    EXPECT_EQ(state->load(), file_write_state::failed);
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / wal_a));
}

// If the list file of the BLOB files already exists, start_blob_listing() throws. No thread is started.
TEST_F(remote_recovery_test, start_blob_listing_throws_if_the_blob_list_file_exists) {
    {
        std::ofstream existing((log_dir() / "blob" / "remote_recovery_blob_list").string());
        existing << "existing";
    }
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    EXPECT_THROW(recovery.start_blob_listing(), limestone_io_exception);
}

// A failure of the connection throws, and the failure is recorded.
TEST_F(remote_recovery_test, connect_failure_is_recorded) {
    control_.fail_connect("injected connect failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);

    EXPECT_THROW(recovery.connect(), limestone_exception);

    expect_failure(recovery, "connect", "", "injected connect failure");
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
    // not connected, so it does not disconnect
    EXPECT_EQ(client_.disconnect_count(), 0);
}

// list_root_files() returns only the files directly under the log directory.
TEST_F(remote_recovery_test, list_root_files_returns_the_files_directly_under_the_log_directory) {
    write_all_source_files();
    write_source_file(epoch_file, 1);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    std::vector<remote_file_entry> const entries = recovery.list_root_files();

    std::set<boost::filesystem::path> paths{};
    for (remote_file_entry const& entry : entries) {
        paths.emplace(entry.path);
    }
    EXPECT_EQ(paths, (std::set<boost::filesystem::path>{epoch_file, wal_a, wal_b, locator, compacted}));
    EXPECT_FALSE(recovery.failure().has_value());
}

// A failure of listing the files directly under the log directory throws, the failure is recorded, and the client
// is disconnected.
TEST_F(remote_recovery_test, failure_of_listing_the_root_is_recorded) {
    control_.fail_list_files(".", "injected listing failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    EXPECT_THROW((void) recovery.list_root_files(), limestone_exception);

    expect_failure(recovery, "list", ".", "injected listing failure");
    EXPECT_EQ(client_.disconnect_count(), 1);
}

// pull_control_files() pulls the control files in the given order.
TEST_F(remote_recovery_test, pull_control_files_pulls_the_files_in_the_given_order) {
    write_source_file(epoch_file, 1);
    write_source_file(manifest_file, 1);
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.pull_control_files({{manifest_file, 1}, {epoch_file, 1}});

    EXPECT_EQ(control_.completed_pulls(), (std::vector<boost::filesystem::path>{manifest_file, epoch_file}));
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / manifest_file));
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / epoch_file));
    EXPECT_FALSE(recovery.failure().has_value());
    // the control files are also registered in the registry of the files in the log directory
    EXPECT_EQ(registry_.files(),
              (std::set<boost::filesystem::path>{log_dir() / manifest_file, log_dir() / epoch_file}));
}

// A failure of the pull of a control file throws, and the failure is recorded. The remaining files are not pulled.
TEST_F(remote_recovery_test, failure_of_pulling_a_control_file_is_recorded) {
    write_source_file(epoch_file, 1);
    write_source_file(manifest_file, 1);
    control_.fail_pull(manifest_file, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    EXPECT_THROW(recovery.pull_control_files({{manifest_file, 1}, {epoch_file, 1}}), limestone_exception);

    expect_failure(recovery, "pull", manifest_file, "injected pull failure");
    EXPECT_TRUE(control_.completed_pulls().empty());
    // the file whose pull failed is not registered
    EXPECT_TRUE(registry_.files().empty());
    EXPECT_EQ(client_.disconnect_count(), 1);
}

// A failure of the pull of a locator file is recorded.
TEST_F(remote_recovery_test, failure_of_pulling_a_locator_file_is_recorded) {
    write_all_source_files();
    control_.fail_pull(locator, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", locator, "injected pull failure");
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
}

// A failure of the pull of a compacted WAL file is recorded.
TEST_F(remote_recovery_test, failure_of_pulling_a_compacted_file_is_recorded) {
    write_all_source_files();
    control_.fail_pull(compacted, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", compacted, "injected pull failure");
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::failed);
}

// Even if failures follow, only the first one is recorded. The disconnection by the first failure makes the pull
// in progress fail too, but that is not recorded.
TEST_F(remote_recovery_test, only_the_first_failure_is_recorded) {
    write_all_source_files();
    control_.hold_pull(wal_a);
    control_.hold_pull(wal_b);
    control_.fail_pull(wal_a, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    ASSERT_TRUE(control_.wait_for_pull_start(wal_a, wait_limit));
    ASSERT_TRUE(control_.wait_for_pull_start(wal_b, wait_limit));

    // the pull of wal_a fails, and the disconnection makes the held pull of wal_b fail too
    control_.release_pull(wal_a);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", wal_a, "injected pull failure");
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / wal_b));
}

// Even if the disconnection fails, the cancellation of the transfer completes, and the recorded failure stays the
// original one.
TEST_F(remote_recovery_test, failure_of_the_disconnection_does_not_replace_the_recorded_failure) {
    write_all_source_files();
    client_.fail_disconnect();
    control_.fail_pull(wal_a, "injected pull failure");
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", wal_a, "injected pull failure");
    EXPECT_TRUE(recovery.wal_file_queue().aborted());
}

// Even if list_files() throws, the listing thread catches it and records it as a failure.
TEST_F(remote_recovery_test, exception_in_the_listing_thread_is_recorded) {
    write_all_source_files();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    client_.throw_exception_in_list_files();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "list", "blob", "injected exception in list_files");
}

// Even if list_files() throws an exception not derived from std::exception, the listing thread catches it and
// records it as a failure.
TEST_F(remote_recovery_test, non_standard_exception_in_the_listing_thread_is_recorded) {
    write_all_source_files();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    client_.throw_non_exception_in_list_files();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "list", "blob", "unknown exception");
}

// An exception not derived from std::exception inside the callback of the listing is also caught by the callback
// and recorded as a failure.
TEST_F(remote_recovery_test, non_standard_exception_in_the_listing_callback_is_recorded) {
    write_all_source_files();
    failing_file_operations ops{};
    ops.throw_in_fwrite_ = true;
    remote_recovery recovery(std::move(owned_client_), log_dir(), ops, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "list", "blob", "unknown exception");
}

// An exception not derived from std::exception inside a pull thread is also caught by the thread and recorded as
// a failure.
TEST_F(remote_recovery_test, non_standard_exception_in_a_pull_thread_is_recorded) {
    write_all_source_files();
    failing_file_operations ops{};
    ops.throw_in_pread_ = true;
    remote_recovery recovery(std::move(owned_client_), log_dir(), ops, registry_);
    recovery.connect();

    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);

    EXPECT_FALSE(recovery.wait_until_finished());
    expect_failure(recovery, "pull", "", "unknown exception");
}

// disconnect() after the transfer has completed successfully disconnects. stop() after that only waits, and does
// not disconnect again
TEST_F(remote_recovery_test, disconnect_disconnects_after_the_transfer_completes) {
    write_all_source_files();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    ASSERT_TRUE(recovery.wait_until_finished());
    EXPECT_EQ(client_.disconnect_count(), 0);

    recovery.disconnect();

    EXPECT_EQ(client_.disconnect_count(), 1);
    recovery.stop();
    EXPECT_EQ(client_.disconnect_count(), 1);
    EXPECT_FALSE(recovery.cancelled());
    EXPECT_FALSE(recovery.failure().has_value());
    EXPECT_EQ(recovery.compacted_file_state()->load(), file_write_state::written);
}

// If the disconnection fails, disconnect() throws an exception with the cause. It is not recorded as a failure of
// the transfer
TEST_F(remote_recovery_test, disconnect_throws_if_the_disconnection_fails) {
    write_all_source_files();
    client_.fail_disconnect();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    ASSERT_TRUE(recovery.wait_until_finished());

    try {
        recovery.disconnect();
        FAIL() << "disconnect() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected disconnect failure"), std::string::npos) << message;
    }

    EXPECT_FALSE(recovery.cancelled());
    EXPECT_FALSE(recovery.failure().has_value());
}

// close_blob_list_file() after the transfer has completed successfully closes the list file of the BLOB files. It
// does not remove the file. The second call and the destruction after that do not close it again
TEST_F(remote_recovery_test, close_blob_list_file_closes_the_list_file_after_the_transfer_completes) {
    write_all_source_files();
    fclose_counting_file_operations ops{};
    boost::filesystem::path const list_file =
        log_dir() / "blob" / std::string(remote_recovery::blob_list_file_name);
    {
        remote_recovery recovery(std::move(owned_client_), log_dir(), ops, registry_);
        recovery.connect();
        recovery.start_blob_listing();
        recovery.start_pulls(all_targets(), large_capacity);
        ASSERT_TRUE(recovery.wait_until_finished());
        int const count_before = ops.fclose_count_.load();

        recovery.close_blob_list_file();

        EXPECT_EQ(ops.fclose_count_.load(), count_before + 1);
        EXPECT_TRUE(boost::filesystem::exists(list_file));
        recovery.close_blob_list_file();
        EXPECT_EQ(ops.fclose_count_.load(), count_before + 1);
    }
    EXPECT_EQ(ops.fclose_count_.load(), 1);
}

// disconnect() before the transfer completes aborts with a FATAL log.
TEST_F(remote_recovery_test, disconnect_before_the_transfer_completes_aborts) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    EXPECT_DEATH(recovery.disconnect(), "disconnect\\(\\) is called before the transfer completes");
}

// The second call of start_blob_listing() aborts with a FATAL log.
TEST_F(remote_recovery_test, start_blob_listing_twice_aborts) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    // stop the background threads before the child process starts. The child process removes the same
    // directory in SetUp(), and the removal can fail while the background threads are writing to it
    recovery.stop();

    EXPECT_DEATH(recovery.start_blob_listing(), "start_blob_listing\\(\\) is called twice");
}

// The second call of start_pulls() aborts with a FATAL log.
TEST_F(remote_recovery_test, start_pulls_twice_aborts) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    write_all_source_files();
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();
    recovery.start_blob_listing();
    recovery.start_pulls(all_targets(), large_capacity);
    // stop the background threads before the child process starts. The child process removes the same
    // directory in SetUp(), and the removal can fail while the background threads are writing to it
    recovery.stop();

    EXPECT_DEATH(recovery.start_pulls(all_targets(), large_capacity), "start_pulls\\(\\) is called twice");
}

// start_pulls() before start_blob_listing() aborts with a FATAL log.
TEST_F(remote_recovery_test, start_pulls_before_start_blob_listing_aborts) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    remote_recovery recovery(std::move(owned_client_), log_dir(), real_ops_, registry_);
    recovery.connect();

    EXPECT_DEATH(recovery.start_pulls(all_targets(), large_capacity),
                 "start_pulls\\(\\) is called before start_blob_listing\\(\\)");
}

} // namespace limestone::testing
