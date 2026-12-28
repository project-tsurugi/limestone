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
#include "local_copy_startup_file_transfer_client.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <thread>
#include <utility>

#include <fcntl.h>
#include <unistd.h>

#include "datastore_impl.h"

namespace limestone::testing {

using limestone::internal::remote_file_entry;
using limestone::internal::startup_file_transfer_client_base;

namespace {

// Closes the opened fd at the end of the scope
class fd_closer {
public:
    explicit fd_closer(int fd) noexcept : fd_(fd) {}
    ~fd_closer() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    fd_closer(fd_closer const&) = delete;
    fd_closer& operator=(fd_closer const&) = delete;
    fd_closer(fd_closer&&) = delete;
    fd_closer& operator=(fd_closer&&) = delete;

    [[nodiscard]] int get() const noexcept { return fd_; }

private:
    int fd_;
};

std::string errno_message(std::string const& what, boost::filesystem::path const& path, int error_number) {
    return what + " failed: " + path.string() + ": " + std::strerror(error_number);
}

// Copies source to destination and fsyncs it. Returns the message if it fails
std::optional<std::string> copy_and_fsync(
        boost::filesystem::path const& source, boost::filesystem::path const& destination) {
    fd_closer in{::open(source.c_str(), O_RDONLY | O_CLOEXEC)};
    if (in.get() < 0) {
        return errno_message("open", source, errno);
    }
    fd_closer out{::open(destination.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644)};
    if (out.get() < 0) {
        return errno_message("open", destination, errno);
    }
    std::array<char, 65536> buffer{};
    while (true) {
        ssize_t const read_size = ::read(in.get(), buffer.data(), buffer.size());
        if (read_size < 0) {
            if (errno == EINTR) {
                continue;
            }
            return errno_message("read", source, errno);
        }
        if (read_size == 0) {
            break;
        }
        std::size_t written = 0;
        while (written < static_cast<std::size_t>(read_size)) {
            ssize_t const write_size =
                ::write(out.get(), buffer.data() + written, static_cast<std::size_t>(read_size) - written);
            if (write_size < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return errno_message("write", destination, errno);
            }
            written += static_cast<std::size_t>(write_size);
        }
    }
    if (::fsync(out.get()) != 0) {
        return errno_message("fsync", destination, errno);
    }
    return std::nullopt;
}

struct collected_entries {
    std::string error_message{};              // the reason of the failure; empty on success
    std::vector<remote_file_entry> entries{};
};

// Collects the regular files in dir in the order of the paths. The paths are made relative to base_dir
collected_entries collect_entries(
        boost::filesystem::path const& dir, bool recursive, boost::filesystem::path const& base_dir) {
    collected_entries collected{};
    // The given directory itself is also checked. A link fails even if its target is a directory
    if (! boost::filesystem::is_directory(boost::filesystem::symlink_status(dir))) {
        collected.error_message = "not a directory: " + dir.string();
        return collected;
    }
    // Adds path to the entries if it is a regular file. If it is neither a regular file nor a directory (a
    // symbolic link, for example), records the reason of the failure and returns false. The RDMA implementation
    // fails the whole listing when it finds such an entry
    auto add_entry = [&collected, &base_dir](boost::filesystem::path const& path) {
        boost::filesystem::file_status const status = boost::filesystem::symlink_status(path);
        if (boost::filesystem::is_regular_file(status)) {
            collected.entries.push_back(
                {boost::filesystem::relative(path, base_dir), boost::filesystem::file_size(path)});
            return true;
        }
        if (boost::filesystem::is_directory(status)) {
            return true;
        }
        collected.error_message = "neither a regular file nor a directory: " + path.string();
        return false;
    };
    if (recursive) {
        for (boost::filesystem::recursive_directory_iterator it{dir}, end{}; it != end; ++it) {
            if (! add_entry(it->path())) {
                return collected;
            }
        }
    } else {
        for (boost::filesystem::directory_iterator it{dir}, end{}; it != end; ++it) {
            if (! add_entry(it->path())) {
                return collected;
            }
        }
    }
    std::sort(collected.entries.begin(), collected.entries.end(),
        [](remote_file_entry const& a, remote_file_entry const& b) { return a.path < b.path; });
    return collected;
}

} // namespace

// ---- local_copy_transfer_control ----

void local_copy_transfer_control::fail_connect(std::string message) {
    std::lock_guard<std::mutex> lock{mutex_};
    connect_failure_ = std::move(message);
}

void local_copy_transfer_control::fail_list_files(boost::filesystem::path const& remote_dir, std::string message) {
    std::lock_guard<std::mutex> lock{mutex_};
    list_files_failures_[remote_dir.string()] = std::move(message);
}

void local_copy_transfer_control::hold_list_files(boost::filesystem::path const& remote_dir) {
    std::lock_guard<std::mutex> lock{mutex_};
    held_list_files_.insert(remote_dir.string());
}

void local_copy_transfer_control::release_list_files(boost::filesystem::path const& remote_dir) {
    std::lock_guard<std::mutex> lock{mutex_};
    held_list_files_.erase(remote_dir.string());
    state_changed_.notify_all();
}

void local_copy_transfer_control::fail_pull(boost::filesystem::path const& remote_path, std::string message) {
    std::lock_guard<std::mutex> lock{mutex_};
    pull_failures_[remote_path.string()] = std::move(message);
}

void local_copy_transfer_control::delay_pull(
        boost::filesystem::path const& remote_path, std::chrono::milliseconds delay) {
    std::lock_guard<std::mutex> lock{mutex_};
    pull_delays_[remote_path.string()] = delay;
}

void local_copy_transfer_control::hold_pull(boost::filesystem::path const& remote_path) {
    std::lock_guard<std::mutex> lock{mutex_};
    held_pulls_.insert(remote_path.string());
}

void local_copy_transfer_control::release_pull(boost::filesystem::path const& remote_path) {
    std::lock_guard<std::mutex> lock{mutex_};
    held_pulls_.erase(remote_path.string());
    state_changed_.notify_all();
}

bool local_copy_transfer_control::wait_for_pull_start(
        boost::filesystem::path const& remote_path, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock{mutex_};
    std::string const key = remote_path.string();
    return state_changed_.wait_for(lock, timeout, [this, &key] { return started_pulls_.count(key) > 0; });
}

void local_copy_transfer_control::set_max_concurrent_pulls(std::size_t count) {
    std::lock_guard<std::mutex> lock{mutex_};
    max_concurrent_pulls_ = count;
}

void local_copy_transfer_control::set_list_chunk_size(std::size_t count) {
    std::lock_guard<std::mutex> lock{mutex_};
    list_chunk_size_ = count;
}

std::vector<boost::filesystem::path> local_copy_transfer_control::completed_pulls() const {
    std::lock_guard<std::mutex> lock{mutex_};
    return completed_pulls_;
}

std::optional<std::string> local_copy_transfer_control::connect_failure() const {
    std::lock_guard<std::mutex> lock{mutex_};
    return connect_failure_;
}

std::optional<std::string> local_copy_transfer_control::enter_list_files(
        boost::filesystem::path const& remote_dir, std::atomic_bool const& disconnected) {
    std::unique_lock<std::mutex> lock{mutex_};
    std::string const key = remote_dir.string();
    state_changed_.wait(lock, [this, &key, &disconnected] {
        return held_list_files_.count(key) == 0 || disconnected.load();
    });
    if (disconnected.load()) {
        return "disconnected during listing: " + key;
    }
    std::map<std::string, std::string>::const_iterator const found = list_files_failures_.find(key);
    if (found == list_files_failures_.end()) {
        return std::nullopt;
    }
    return found->second;
}

std::optional<std::string> local_copy_transfer_control::enter_pull(
        boost::filesystem::path const& remote_path, std::atomic_bool const& disconnected) {
    std::unique_lock<std::mutex> lock{mutex_};
    std::string const key = remote_path.string();
    started_pulls_.insert(key);
    state_changed_.notify_all();

    std::map<std::string, std::chrono::milliseconds>::const_iterator const delay = pull_delays_.find(key);
    if (delay != pull_delays_.end()) {
        state_changed_.wait_for(lock, delay->second, [&disconnected] { return disconnected.load(); });
    }
    state_changed_.wait(lock, [this, &key, &disconnected] {
        return held_pulls_.count(key) == 0 || disconnected.load();
    });
    if (disconnected.load()) {
        return "disconnected during pull: " + key;
    }
    std::map<std::string, std::string>::const_iterator const failure = pull_failures_.find(key);
    if (failure != pull_failures_.end()) {
        return failure->second;
    }
    return std::nullopt;
}

void local_copy_transfer_control::record_completed_pull(boost::filesystem::path const& remote_path) {
    std::lock_guard<std::mutex> lock{mutex_};
    completed_pulls_.push_back(remote_path);
}

void local_copy_transfer_control::wake_waiters() {
    // A waiter checks the flag while holding mutex_. Notifying after taking mutex_ prevents the
    // notification from passing between the check and the start of the wait
    std::lock_guard<std::mutex> lock{mutex_};
    state_changed_.notify_all();
}

std::size_t local_copy_transfer_control::max_concurrent_pulls() const {
    std::lock_guard<std::mutex> lock{mutex_};
    return max_concurrent_pulls_;
}

std::size_t local_copy_transfer_control::list_chunk_size() const {
    std::lock_guard<std::mutex> lock{mutex_};
    return list_chunk_size_;
}

// ---- local_copy_startup_file_transfer_client ----

local_copy_startup_file_transfer_client::local_copy_startup_file_transfer_client(
        boost::filesystem::path source_dir,
        boost::filesystem::path log_dir,
        local_copy_transfer_control& control)
    : source_dir_(std::move(source_dir)), log_dir_(std::move(log_dir)), control_(control) {}

startup_file_transfer_client_base::operation_result local_copy_startup_file_transfer_client::connect() {
    std::optional<std::string> failure = control_.connect_failure();
    if (failure) {
        return {false, *failure};
    }
    boost::system::error_code ec{};
    if (! boost::filesystem::is_directory(source_dir_, ec)) {
        return {false, "source directory is not available: " + source_dir_.string()};
    }
    std::lock_guard<std::mutex> lock{mutex_};
    connected_ = true;
    return {true, ""};
}

std::optional<std::string> local_copy_startup_file_transfer_client::check_usable() const {
    if (disconnected_.load()) {
        return "disconnected";
    }
    std::lock_guard<std::mutex> lock{mutex_};
    if (! connected_) {
        return "not connected";
    }
    return std::nullopt;
}

startup_file_transfer_client_base::operation_result local_copy_startup_file_transfer_client::list_files(
        boost::filesystem::path const& remote_dir,
        bool recursive,
        entries_callback_type const& callback) {
    std::optional<std::string> failure = check_usable();
    if (! failure) {
        failure = control_.enter_list_files(remote_dir, disconnected_);
    }
    if (failure) {
        return {false, *failure};
    }
    // As in the RDMA implementation, an empty callback and an empty or absolute remote_dir fail
    if (! callback) {
        return {false, "callback is empty"};
    }
    if (remote_dir.empty() || remote_dir.is_absolute()) {
        return {false, "remote_dir must be a relative path: " + remote_dir.string()};
    }
    boost::filesystem::path const target_dir = source_dir_ / remote_dir;

    // Call the callback on a thread other than the calling one. The thread ends within this function
    operation_result result{};
    std::thread worker{[this, &result, &target_dir, recursive, &callback] {
        result = list_files_on_internal_thread(target_dir, recursive, callback);
    }};
    worker.join();
    return result;
}

startup_file_transfer_client_base::operation_result
local_copy_startup_file_transfer_client::list_files_on_internal_thread(
        boost::filesystem::path const& target_dir,
        bool recursive,
        entries_callback_type const& callback) const {
    collected_entries collected{};
    try {
        collected = collect_entries(target_dir, recursive, source_dir_);
    } catch (boost::filesystem::filesystem_error const& e) {
        return {false, std::string{"listing failed: "} + e.what()};
    }
    if (! collected.error_message.empty()) {
        return {false, "listing failed: " + collected.error_message};
    }
    std::vector<remote_file_entry> const& entries = collected.entries;
    std::size_t const chunk_size = control_.list_chunk_size();
    for (std::size_t begin = 0; begin < entries.size(); begin += chunk_size) {
        if (disconnected_.load()) {
            return {false, "disconnected during list_files"};
        }
        std::size_t const end = std::min(begin + chunk_size, entries.size());
        std::vector<remote_file_entry> const chunk{
            entries.begin() + static_cast<std::ptrdiff_t>(begin), entries.begin() + static_cast<std::ptrdiff_t>(end)};
        if (! callback(chunk)) {
            return {false, "listing was aborted by the callback"};
        }
    }
    return {true, ""};
}

startup_file_transfer_client_base::operation_result local_copy_startup_file_transfer_client::pull(
        boost::filesystem::path const& remote_path,
        boost::filesystem::path const& local_path) {
    std::optional<std::string> failure = check_usable();
    if (failure) {
        return {false, *failure};
    }
    {
        // Wait for a slot of the concurrency to be released
        std::unique_lock<std::mutex> lock{mutex_};
        slot_released_.wait(lock, [this] {
            return active_pulls_ < control_.max_concurrent_pulls() || disconnected_.load();
        });
        if (disconnected_.load()) {
            return {false, "disconnected while waiting for a pull slot"};
        }
        ++active_pulls_;
    }
    operation_result result = pull_in_slot(remote_path, local_path);
    {
        std::lock_guard<std::mutex> lock{mutex_};
        --active_pulls_;
        slot_released_.notify_all();
    }
    return result;
}

startup_file_transfer_client_base::operation_result local_copy_startup_file_transfer_client::pull_in_slot(
        boost::filesystem::path const& remote_path,
        boost::filesystem::path const& local_path) {
    std::optional<std::string> failure = control_.enter_pull(remote_path, disconnected_);
    if (failure) {
        return {false, *failure};
    }
    // As tglogsender does, a file that is not a regular file (a symbolic link included) is not sent
    boost::filesystem::path const source = source_dir_ / remote_path;
    boost::system::error_code status_ec{};
    boost::filesystem::file_status const source_status = boost::filesystem::symlink_status(source, status_ec);
    if (boost::filesystem::exists(source_status) && ! boost::filesystem::is_regular_file(source_status)) {
        return {false, "not a regular file: " + source.string()};
    }
    boost::filesystem::path const destination = log_dir_ / local_path;
    boost::system::error_code ec{};
    boost::filesystem::create_directories(destination.parent_path(), ec);
    if (ec) {
        return {false, "create_directories failed: " + destination.parent_path().string() + ": " + ec.message()};
    }
    failure = copy_and_fsync(source, destination);
    if (failure) {
        return {false, *failure};
    }
    control_.record_completed_pull(remote_path);
    return {true, ""};
}

std::size_t local_copy_startup_file_transfer_client::max_concurrent_pulls() const {
    return control_.max_concurrent_pulls();
}

startup_file_transfer_client_base::operation_result local_copy_startup_file_transfer_client::disconnect() {
    disconnected_.store(true);
    {
        // A waiter checks the flag while holding mutex_. Notifying after taking mutex_ prevents the
        // notification from passing between the check and the start of the wait
        std::lock_guard<std::mutex> lock{mutex_};
        slot_released_.notify_all();
    }
    control_.wake_waiters();
    return {true, ""};
}

// ---- local_copy_startup_file_transfer_client_factory ----

local_copy_startup_file_transfer_client_factory::local_copy_startup_file_transfer_client_factory(
        boost::filesystem::path source_dir, local_copy_transfer_control& control)
    : source_dir_(std::move(source_dir)), control_(control) {
    limestone::api::datastore_impl::set_startup_file_transfer_client_factory_for_test(this);
}

local_copy_startup_file_transfer_client_factory::~local_copy_startup_file_transfer_client_factory() {
    limestone::api::datastore_impl::set_startup_file_transfer_client_factory_for_test(nullptr);
}

std::unique_ptr<startup_file_transfer_client_base> local_copy_startup_file_transfer_client_factory::create(
        boost::filesystem::path const& log_dir,
        limestone::internal::startup_file_transfer_settings const& /*settings*/) {
    return std::make_unique<local_copy_startup_file_transfer_client>(source_dir_, log_dir, control_);
}

} // namespace limestone::testing
