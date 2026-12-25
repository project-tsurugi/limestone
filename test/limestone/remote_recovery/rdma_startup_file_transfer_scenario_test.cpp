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
// The rdma mode implementation and tglogsender are built only on a build with RDMA support
#ifdef LIMESTONE_ENABLE_RDMA

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <future>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <sys/stat.h>
#include <unistd.h>

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <limestone/api/configuration.h>
#include <limestone/api/cursor.h>
#include <limestone/api/datastore.h>
#include <limestone/api/log_channel.h>
#include <limestone/api/snapshot.h>

#include <locator/locator_format.h>
#include <manifest.h>
#include <remote_recovery/log_sender.h>
#include <remote_recovery/log_sender_settings.h>
#include <remote_recovery/rdma_startup_file_transfer_client.h>
#include <remote_recovery/remote_recovery_marker.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_settings.h>

#include "limestone/replication/rdma_daemon_process.h"
#include "test_log_transfer_environment.h"
#include "test_root.h"

namespace limestone::testing {

using limestone::internal::log_sender;
using limestone::internal::log_sender_settings;
using limestone::internal::manifest;
using limestone::internal::rdma_startup_file_transfer_client;
using limestone::internal::remote_file_entry;
using limestone::internal::startup_file_transfer_client_base;
using limestone::internal::startup_file_transfer_settings;

// Connects the rdma mode implementation (the starting server side, this process) and tglogsender (the source
// server side, a child process) over the mock RDMA, and verifies the behavior after the connection is
// established.
//
// The two handshake daemons are started only once for the whole test suite and shared by all tests. Each test
// uses its own service_id, so the sessions are not mixed up. Starting them per test would use up the endpoint
// slots of the mock RDMA (64 at most; the slots of a terminated process do not come back until the run ends)
// every time the daemons are stopped
class rdma_startup_file_transfer_scenario_test : public ::testing::Test {
protected:
    using operation_result = startup_file_transfer_client_base::operation_result;

    static constexpr const char* base_location = "/tmp/rdma_startup_file_transfer_scenario_test";
    static constexpr const char* handshake_timeout_arg = "--handshake-timeout=2000";
    // The service_id of the first test. Incremented by 1 for each test
    static constexpr std::uint64_t first_service_id = 6100U;
    // The number of transfer channels given to tglogsender. It differs from the default of the library (4) to
    // verify that the value is passed
    static constexpr std::size_t sender_channel_count = 2;
    // The time to wait for the exit, longer than the interval at which tglogsender checks the disconnection
    // (1 second)
    static constexpr std::chrono::milliseconds sender_exit_timeout{10000};
    // The size of the file that pull_writes_the_file_in_order_without_extending_it_first transfers
    static constexpr std::size_t pull_in_order_file_size = 64U * 1024U * 1024U + 123U;
    // The BLOB file that create_source_log_directory() places
    static constexpr const char* source_blob_file = "blob/dir_00/0000000000000001.blob";

    static void SetUpTestSuite() {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(daemon_dir());
        next_service_id_ = first_service_id;
        start_daemons();
    }

    static void TearDownTestSuite() {
        client_daemon_.reset();
        server_daemon_.reset();
        boost::filesystem::remove_all(base_location);
    }

    void SetUp() override {
        ASSERT_TRUE(server_daemon_ && client_daemon_) << "the handshake daemons are not running";
        service_id_ = next_service_id_++;
        boost::filesystem::remove_all(work_dir());
        boost::filesystem::create_directories(source_dir());
        boost::filesystem::create_directories(destination_dir());
        boost::filesystem::create_directories(control_dir());
        manifest::create_initial(source_dir());
    }

    void TearDown() override {
        // Closes the connecting side first. tglogsender detects the disconnection and exits (if it remains, it
        // is stopped at the destruction)
        client_.reset();
        sender_.reset();
        holding_peer_.reset();
        limestone::testing::enable_exception_throwing = false;
        boost::filesystem::remove_all(work_dir());
    }

    // The directory for the sockets and the connection information of the daemons. Used for the whole test suite
    static boost::filesystem::path daemon_dir() {
        return boost::filesystem::path{base_location} / "daemons";
    }

    // The directory recreated for each test
    static boost::filesystem::path work_dir() {
        return boost::filesystem::path{base_location} / "work";
    }

    static boost::filesystem::path source_dir() {
        return work_dir() / "source";
    }

    static boost::filesystem::path destination_dir() {
        return work_dir() / "destination";
    }

    static boost::filesystem::path control_dir() {
        return work_dir() / "control";
    }

    static std::string server_socket_path() {
        return (daemon_dir() / "server.sock").string();
    }

    static std::string client_socket_path() {
        return (daemon_dir() / "client.sock").string();
    }

    // Creates a file in the log directory of the source. Creates the parent directories if they do not exist
    static void write_source_file(boost::filesystem::path const& relative_path, std::string const& content) {
        boost::filesystem::path const path = source_dir() / relative_path;
        boost::filesystem::create_directories(path.parent_path());
        std::ofstream stream{path.string(), std::ios::binary};
        stream << content;
    }

    static std::string read_file(boost::filesystem::path const& path) {
        std::ifstream stream{path.string(), std::ios::binary};
        return std::string{std::istreambuf_iterator<char>{stream}, std::istreambuf_iterator<char>{}};
    }

    // Reads the part of the file that has arrived at the time of the call (up to its size at that time). Returns
    // an empty string if the file does not exist. It reads in one call of read(), to read a large file repeatedly
    // in the middle of the transfer
    static std::string read_arrived_part(boost::filesystem::path const& path) {
        std::ifstream stream{path.string(), std::ios::binary | std::ios::ate};
        if (! stream) {
            return {};
        }
        std::streamsize const size = stream.tellg();
        std::string content(static_cast<std::size_t>(size), '\0');
        stream.seekg(0);
        stream.read(content.data(), size);
        content.resize(static_cast<std::size_t>(stream.gcount()));
        return content;
    }

    // Builds a string of size bytes whose content varies by the position. seed varies the content per file
    static std::string patterned_content(std::size_t size, std::size_t seed) {
        std::string content(size, '\0');
        for (std::size_t i = 0; i < size; ++i) {
            content[i] = static_cast<char>('a' + ((i * 7 + seed) % 26));
        }
        return content;
    }

    // Creates the log directory of the source by a normal startup. It has a compacted WAL file and its locator
    // file, a WAL file and a BLOB file. Returns the entries written
    static std::map<std::string, std::string> create_source_log_directory() {
        constexpr int entries_per_session = 100;
        std::map<std::string, std::string> entries{};
        limestone::api::configuration conf{};
        conf.set_data_location(source_dir().string());
        limestone::api::datastore_test source{conf};
        limestone::api::log_channel& channel = source.create_channel();
        source.ready();
        limestone::api::epoch_id_type epoch = 1;
        source.switch_epoch(epoch);
        for (std::string const prefix : {"c", "w"}) {
            channel.begin_session();
            for (int i = 0; i < entries_per_session; ++i) {
                std::string const key = prefix + "_key_" + std::to_string(1000 + i);
                std::string const value = prefix + "_value_" + std::to_string(i);
                channel.add_entry(1, key, value, {epoch, static_cast<std::uint64_t>(i)});
                entries[key] = value;
            }
            channel.end_session();
            ++epoch;
            source.switch_epoch(epoch);
            if (prefix == "c") {
                // perform a compaction after the first session. The compaction waits for the epoch to advance
                // inside the rotation of the log files. The epoch is advanced after the rotation is told to
                // have started waiting
                std::promise<void> rotation_waiting{};
                std::atomic<bool> notified{false};
                source.on_rotate_log_files_callback = [&rotation_waiting, &notified] {
                    if (! notified.exchange(true)) {
                        rotation_waiting.set_value();
                    }
                };
                std::future<void> compaction =
                    std::async(std::launch::async, [&source] { source.compact_with_online(); });
                rotation_waiting.get_future().wait();
                ++epoch;
                source.switch_epoch(epoch);
                compaction.get();
                source.on_rotate_log_files_callback = nullptr;
                source.wait_for_blob_file_garbace_collector();
            }
        }
        source.shutdown();
        write_source_file(source_blob_file, "blob");
        return entries;
    }

    // Returns the set of the regular files under dir. The paths are relative to dir
    static std::set<boost::filesystem::path> files_under(boost::filesystem::path const& dir) {
        std::set<boost::filesystem::path> files{};
        for (boost::filesystem::recursive_directory_iterator it{dir}, end{}; it != end; ++it) {
            if (boost::filesystem::is_regular_file(it->path())) {
                files.insert(boost::filesystem::relative(it->path(), dir));
            }
        }
        return files;
    }

    // Starts the two handshake daemons: the accepting side (for tglogsender) and the connecting side (for this
    // process)
    static void start_daemons() {
        std::string const conn_info_path = (daemon_dir() / "conn.info").string();
        server_daemon_ = std::make_unique<daemon_process>(std::vector<std::string>{
            "--export-conn-info=" + conn_info_path,
            "--rdma-port=0",
            "--listen=" + server_socket_path(),
            handshake_timeout_arg,
        });
        ASSERT_TRUE(server_daemon_->started());
        ASSERT_TRUE(server_daemon_->wait_for_log("exported connection-info"))
            << "server daemon did not export the connection-info file in time";

        client_daemon_ = std::make_unique<daemon_process>(std::vector<std::string>{
            "--import-conn-info=" + conn_info_path,
            "--rdma-port=0",
            "--listen=" + client_socket_path(),
            handshake_timeout_arg,
        });
        ASSERT_TRUE(client_daemon_->started());

        ASSERT_TRUE(server_daemon_->wait_for_log("listening for local applications on " + server_socket_path()))
            << "server daemon did not start listening in time";
        ASSERT_TRUE(client_daemon_->wait_for_log("listening for local applications on " + client_socket_path()))
            << "client daemon did not start listening in time";
    }

    // The log that the accepting daemon writes when it receives the registration of the service_id of this test
    [[nodiscard]] std::string registration_log() const {
        return "for service " + std::to_string(service_id_) + "; registering session (a_await_start)";
    }

    // Starts tglogsender and waits for its registration to the accepting daemon. The connecting side does not
    // retry, so it connects after the registration
    void start_sender() {
        sender_ = std::make_unique<daemon_process>(
            std::vector<std::string>{source_dir().string()}, TGLOGSENDER_BIN,
            std::vector<std::string>{
                "TSURUGI_LOG_TRANSFER_MODE=remote-recovery-rdma",
                "TSURUGI_RDMA_HANDSHAKE_SOCKET=" + server_socket_path(),
                "TSURUGI_RDMA_SERVICE_ID=" + std::to_string(service_id_),
                "TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB=1",
                "TSURUGI_RDMA_RECOVERY_CHANNELS=" + std::to_string(sender_channel_count),
            });
        ASSERT_TRUE(sender_->started());
        ASSERT_TRUE(sender_->wait_for_log("waiting for the connection"))
            << "tglogsender did not reach listening in time";
        ASSERT_TRUE(server_daemon_->wait_for_log(registration_log()))
            << "the registration of tglogsender did not reach the server daemon";
    }

    // Starts the peer for tests (the sender) with channel_count transfer channels, and waits for its registration
    // to the accepting daemon
    void start_holding_peer(std::size_t channel_count) {
        holding_peer_ = std::make_unique<daemon_process>(
            std::vector<std::string>{
                "holding-sender", server_socket_path(), std::to_string(service_id_), source_dir().string(),
                control_dir().string(), std::to_string(channel_count)},
            FILE_TRANSFER_TEST_PEER_BIN);
        ASSERT_TRUE(holding_peer_->started());
        ASSERT_TRUE(holding_peer_->wait_for_log("waiting for the connection"))
            << "the holding peer did not reach listening in time";
        ASSERT_TRUE(server_daemon_->wait_for_log(registration_log()))
            << "the registration of the holding peer did not reach the server daemon";
    }

    // Creates the rdma mode implementation with the settings that point to the connecting daemon
    void create_client() {
        startup_file_transfer_settings settings{};
        settings.handshake_socket = client_socket_path();
        settings.service_id = service_id_;
        client_ = std::make_unique<rdma_startup_file_transfer_client>(destination_dir(), settings);
    }

    // Prepares tglogsender and the rdma mode implementation, and connects
    void start_and_connect() {
        ASSERT_NO_FATAL_FAILURE(start_sender());
        create_client();
        operation_result const connected = client_->connect();
        ASSERT_TRUE(connected.success) << connected.error_message;
    }

    // Disconnects, and verifies that tglogsender exits with 0 and logs the number of files sent
    void disconnect_and_expect_sender_exit(std::size_t expected_sent_files) {
        operation_result const disconnected = client_->disconnect();
        EXPECT_TRUE(disconnected.success) << disconnected.error_message;
        ASSERT_TRUE(sender_->wait_exit(sender_exit_timeout)) << "tglogsender did not exit after the disconnection";
        ASSERT_TRUE(sender_->exit_code().has_value());
        EXPECT_EQ(*sender_->exit_code(), 0);
        EXPECT_TRUE(sender_->wait_for_log(
            "disconnected: the number of files sent = " + std::to_string(expected_sent_files)));
    }

    // Gets a listing and collects it into a map from the path (string) to the size
    struct listing {
        operation_result result{};
        std::map<std::string, std::uint64_t> entries{};
        std::size_t callback_count{0};
    };

    listing list(boost::filesystem::path const& remote_dir, bool recursive) {
        listing listed{};
        listed.result = client_->list_files(remote_dir, recursive,
            [&listed](std::vector<remote_file_entry> const& entries) {
                ++listed.callback_count;
                for (remote_file_entry const& entry : entries) {
                    listed.entries[entry.path.generic_string()] = entry.size;
                }
                return true;
            });
        return listed;
    }

    // NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables)
    static inline std::unique_ptr<daemon_process> server_daemon_{};
    static inline std::unique_ptr<daemon_process> client_daemon_{};
    static inline std::uint64_t next_service_id_{first_service_id};
    // NOLINTEND(cppcoreguidelines-avoid-non-const-global-variables)

    std::uint64_t service_id_{0};
    std::unique_ptr<daemon_process> sender_{};
    std::unique_ptr<daemon_process> holding_peer_{};
    std::unique_ptr<rdma_startup_file_transfer_client> client_{};
};

// The connection succeeds. max_concurrent_pulls() after the connection equals the number of transfer channels
// of tglogsender. The second connect() fails. After the disconnection, tglogsender exits with 0.
TEST_F(rdma_startup_file_transfer_scenario_test, connects_and_reports_the_channel_count_of_the_sender) {
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    EXPECT_EQ(client_->max_concurrent_pulls(), sender_channel_count);
    EXPECT_TRUE(sender_->wait_for_log(":serve connected"));

    operation_result const second = client_->connect();
    EXPECT_FALSE(second.success);
    EXPECT_NE(second.error_message.find("already connected"), std::string::npos) << second.error_message;

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(0));
}

// A listing returns the paths relative to the log directory of the source, and the sizes. Without recursion,
// it contains only the entries directly under the directory. With recursion, it also contains the directories
// below.
TEST_F(rdma_startup_file_transfer_scenario_test, lists_files_with_relative_paths_and_sizes) {
    write_source_file("pwal_0000", "0123456789");
    write_source_file("epoch", "");
    write_source_file("blob/1.blob", "abc");
    write_source_file("blob/sub/2.blob", "abcde");
    std::uint64_t const manifest_size =
        boost::filesystem::file_size(source_dir() / std::string{manifest::file_name});
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    listing const top = list(".", false);
    listing const all = list(".", true);
    listing const blob = list("blob", false);
    listing const blob_all = list("blob", true);

    std::string const manifest_name{manifest::file_name};
    EXPECT_TRUE(top.result.success) << top.result.error_message;
    EXPECT_EQ(top.entries, (std::map<std::string, std::uint64_t>{
        {"epoch", 0U}, {manifest_name, manifest_size}, {"pwal_0000", 10U}}));
    EXPECT_TRUE(all.result.success) << all.result.error_message;
    EXPECT_EQ(all.entries, (std::map<std::string, std::uint64_t>{
        {"blob/1.blob", 3U}, {"blob/sub/2.blob", 5U}, {"epoch", 0U}, {manifest_name, manifest_size},
        {"pwal_0000", 10U}}));
    EXPECT_TRUE(blob.result.success) << blob.result.error_message;
    EXPECT_EQ(blob.entries, (std::map<std::string, std::uint64_t>{{"blob/1.blob", 3U}}));
    EXPECT_TRUE(blob_all.result.success) << blob_all.result.error_message;
    EXPECT_EQ(blob_all.entries, (std::map<std::string, std::uint64_t>{{"blob/1.blob", 3U}, {"blob/sub/2.blob", 5U}}));

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(0));
}

// A listing of an empty directory succeeds without calling the callback. A listing of a missing directory
// fails. A listing fails when the callback returns false. A listing with an empty callback also fails.
TEST_F(rdma_startup_file_transfer_scenario_test, list_files_handles_empty_missing_and_cancelled) {
    boost::filesystem::create_directories(source_dir() / "empty");
    write_source_file("pwal_0000", "0123456789");
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    listing const empty = list("empty", true);
    listing const missing = list("missing", true);
    std::size_t cancelled_callback_count = 0;
    operation_result const cancelled = client_->list_files(".", true,
        [&cancelled_callback_count](std::vector<remote_file_entry> const&) {
            ++cancelled_callback_count;
            return false;
        });

    EXPECT_TRUE(empty.result.success) << empty.result.error_message;
    EXPECT_EQ(empty.callback_count, 0U);
    EXPECT_FALSE(missing.result.success);
    EXPECT_NE(missing.result.error_message.find("list_files failed: file_read_error (remote)"), std::string::npos)
        << missing.result.error_message;
    EXPECT_EQ(missing.callback_count, 0U);
    EXPECT_FALSE(cancelled.success);
    EXPECT_NE(cancelled.error_message.find("list_files failed: list_files_cancelled (local)"), std::string::npos)
        << cancelled.error_message;
    EXPECT_EQ(cancelled_callback_count, 1U);
    operation_result const empty_callback =
        client_->list_files(".", true, startup_file_transfer_client_base::entries_callback_type{});
    EXPECT_FALSE(empty_callback.success);
    EXPECT_NE(empty_callback.error_message.find("list_files failed: callback is empty"), std::string::npos)
        << empty_callback.error_message;

    // The connection is usable after a failed listing
    listing const after = list(".", false);
    EXPECT_TRUE(after.result.success) << after.result.error_message;

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(0));
}

// pull copies the content of a file as it is, to local_path relative to the log directory. It also copies an
// empty file, a file in a directory below (creating the parent directories that do not exist), and a file larger
// than the receive buffer (1 MiB). tglogsender logs the number of files sent.
TEST_F(rdma_startup_file_transfer_scenario_test, pulls_files_with_identical_content) {
    std::string const large_content = patterned_content(3U * 1024U * 1024U + 123U, 1);
    write_source_file("pwal_0000", "0123456789");
    write_source_file("epoch", "");
    write_source_file("blob/sub/2.blob", "abcde");
    write_source_file("large", large_content);
    ASSERT_FALSE(boost::filesystem::exists(destination_dir() / "blob"));
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    operation_result const small = client_->pull("pwal_0000", "pwal_0000");
    operation_result const empty = client_->pull("epoch", "epoch");
    operation_result const nested = client_->pull("blob/sub/2.blob", "blob/sub/2.blob");
    operation_result const large = client_->pull("large", "large");

    EXPECT_TRUE(small.success) << small.error_message;
    EXPECT_EQ(read_file(destination_dir() / "pwal_0000"), "0123456789");
    EXPECT_TRUE(empty.success) << empty.error_message;
    EXPECT_TRUE(boost::filesystem::exists(destination_dir() / "epoch"));
    EXPECT_EQ(boost::filesystem::file_size(destination_dir() / "epoch"), 0U);
    EXPECT_TRUE(nested.success) << nested.error_message;
    EXPECT_EQ(read_file(destination_dir() / "blob" / "sub" / "2.blob"), "abcde");
    EXPECT_TRUE(large.success) << large.error_message;
    EXPECT_TRUE(read_file(destination_dir() / "large") == large_content);

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(4));
}

// pull of a missing file fails. The connection is usable after the failure.
TEST_F(rdma_startup_file_transfer_scenario_test, pull_of_a_missing_file_fails) {
    write_source_file("pwal_0000", "0123456789");
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    operation_result const missing = client_->pull("missing", "missing");
    operation_result const after = client_->pull("pwal_0000", "pwal_0000");

    EXPECT_FALSE(missing.success);
    EXPECT_NE(missing.error_message.find("pull failed: file_read_error (remote)"), std::string::npos)
        << missing.error_message;
    EXPECT_FALSE(boost::filesystem::exists(destination_dir() / "missing"));
    EXPECT_TRUE(after.success) << after.error_message;
    EXPECT_EQ(read_file(destination_dir() / "pwal_0000"), "0123456789");

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(1));
}

// Pulls from many threads at the same time all succeed, and the contents match.
TEST_F(rdma_startup_file_transfer_scenario_test, pulls_in_parallel_with_identical_content) {
    constexpr std::size_t file_count = 8;
    std::vector<std::string> contents{};
    for (std::size_t i = 0; i < file_count; ++i) {
        contents.push_back(patterned_content(300U * 1024U + i, i));
        write_source_file("pwal_" + std::to_string(i), contents.back());
    }
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    std::vector<std::future<operation_result>> futures{};
    for (std::size_t i = 0; i < file_count; ++i) {
        futures.push_back(std::async(std::launch::async, [this, i]() {
            std::string const name = "pwal_" + std::to_string(i);
            return client_->pull(name, name);
        }));
    }
    for (std::size_t i = 0; i < file_count; ++i) {
        operation_result const result = futures[i].get();
        EXPECT_TRUE(result.success) << "file " << i << ": " << result.error_message;
        EXPECT_TRUE(read_file(destination_dir() / ("pwal_" + std::to_string(i))) == contents[i]) << "file " << i;
    }

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(file_count));
}

// pull of a symbolic link fails even if its target is a regular file, and tglogsender logs the reason of the
// rejection. A listing of a directory that contains a link fails.
TEST_F(rdma_startup_file_transfer_scenario_test, symbolic_links_are_rejected) {
    write_source_file("pwal_0000", "0123456789");
    write_source_file("links/target", "abc");
    boost::filesystem::create_symlink(source_dir() / "links" / "target", source_dir() / "links" / "link");
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    operation_result const pulled = client_->pull("links/link", "link");
    listing const listed = list("links", false);
    operation_result const target = client_->pull("links/target", "target");

    EXPECT_FALSE(pulled.success);
    EXPECT_NE(pulled.error_message.find("pull failed: rejected_by_hook (remote)"), std::string::npos)
        << pulled.error_message;
    EXPECT_TRUE(sender_->wait_for_log("rejected to send a file: symbolic link is not allowed"));
    EXPECT_FALSE(listed.result.success);
    EXPECT_NE(listed.result.error_message.find("list_files failed: unsupported_file_type (remote)"), std::string::npos)
        << listed.result.error_message;
    // The regular file of the target itself can be pulled
    EXPECT_TRUE(target.success) << target.error_message;
    EXPECT_EQ(read_file(destination_dir() / "target"), "abc");

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(1));
}

// pull that the receiver cannot write (the destination path is an existing directory) fails, and tglogsender
// logs the failure of the send with the file name. A failed pull is not counted in the number of files sent.
TEST_F(rdma_startup_file_transfer_scenario_test, sender_logs_a_failed_send) {
    write_source_file("pwal_0000", "0123456789");
    boost::filesystem::create_directories(destination_dir() / "existing_dir");
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    operation_result const result = client_->pull("pwal_0000", "existing_dir");

    EXPECT_FALSE(result.success);
    EXPECT_NE(result.error_message.find("pull failed: file_write_error"), std::string::npos) << result.error_message;
    EXPECT_TRUE(sender_->wait_for_log("failed to send a file: " + (source_dir() / "pwal_0000").string()));

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(0));
}

// After disconnect(), both listing and pull fail. disconnect() succeeds no matter how many times it is called.
// max_concurrent_pulls() returns the value at the connection even after the disconnection.
TEST_F(rdma_startup_file_transfer_scenario_test, operations_after_disconnect_fail) {
    write_source_file("pwal_0000", "0123456789");
    ASSERT_NO_FATAL_FAILURE(start_and_connect());
    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(0));

    listing const listed = list(".", false);
    operation_result const pulled = client_->pull("pwal_0000", "pwal_0000");
    operation_result const again = client_->disconnect();
    EXPECT_EQ(client_->max_concurrent_pulls(), sender_channel_count);

    EXPECT_FALSE(listed.result.success);
    EXPECT_NE(listed.result.error_message.find("list_files failed: not_running (local)"), std::string::npos)
        << listed.result.error_message;
    EXPECT_EQ(listed.callback_count, 0U);
    EXPECT_FALSE(pulled.success);
    EXPECT_NE(pulled.error_message.find("pull failed: not_running (local)"), std::string::npos)
        << pulled.error_message;
    EXPECT_FALSE(boost::filesystem::exists(destination_dir() / "pwal_0000"));
    EXPECT_TRUE(again.success) << again.error_message;
}

// While tglogsender is running, the lock of the manifest file in the log directory of the source cannot be
// acquired. It can be acquired after tglogsender exits.
TEST_F(rdma_startup_file_transfer_scenario_test, sender_holds_the_manifest_lock_while_running) {
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    int const fd_while_running = manifest::acquire_lock(source_dir());
    int const errno_while_running = errno;
    EXPECT_EQ(fd_while_running, -1);
    EXPECT_EQ(errno_while_running, EWOULDBLOCK);
    if (fd_while_running != -1) {
        ::close(fd_while_running);
    }

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(0));

    int const fd_after_exit = manifest::acquire_lock(source_dir());
    EXPECT_NE(fd_after_exit, -1);
    if (fd_after_exit != -1) {
        ::close(fd_after_exit);
    }
}

// A pull beyond the number of transfer channels does not fail but waits on the sender for a free channel.
// The peer is an executable for tests with one transfer channel. Three pulls are issued while the first transfer
// is held in the hook before reading. No pull returns while it is held. After the release, all three succeed.
TEST_F(rdma_startup_file_transfer_scenario_test, pulls_beyond_the_channel_count_wait_on_the_sender) {
    constexpr std::size_t file_count = 3;
    std::vector<std::string> contents{};
    for (std::size_t i = 0; i < file_count; ++i) {
        contents.push_back(patterned_content(1000U + i, i));
        write_source_file("pwal_" + std::to_string(i), contents.back());
    }
    { std::ofstream hold{(control_dir() / "hold").string()}; }
    ASSERT_NO_FATAL_FAILURE(start_holding_peer(1));
    create_client();
    operation_result const connected = client_->connect();
    ASSERT_TRUE(connected.success) << connected.error_message;
    EXPECT_EQ(client_->max_concurrent_pulls(), 1U);

    std::vector<std::future<operation_result>> futures{};
    for (std::size_t i = 0; i < file_count; ++i) {
        futures.push_back(std::async(std::launch::async, [this, i]() {
            std::string const name = "pwal_" + std::to_string(i);
            return client_->pull(name, name);
        }));
    }
    // Waits for the peer to enter the hook before reading in the first transfer
    bool held = false;
    for (int i = 0; i < 500 && ! held; ++i) {
        held = boost::filesystem::exists(control_dir() / "held");
        if (! held) {
            std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
    }
    EXPECT_TRUE(held) << "the holding peer did not enter the read hook";
    // No pull returns even after the time for the other two requests to reach the peer (if a request failed
    // without waiting, it would return here)
    std::this_thread::sleep_for(std::chrono::milliseconds{300});
    for (std::size_t i = 0; i < file_count; ++i) {
        EXPECT_EQ(futures[i].wait_for(std::chrono::milliseconds{0}), std::future_status::timeout)
            << "pull " << i << " returned while the only transfer channel is held";
    }

    boost::filesystem::remove(control_dir() / "hold");

    for (std::size_t i = 0; i < file_count; ++i) {
        ASSERT_EQ(futures[i].wait_for(std::chrono::seconds{10}), std::future_status::ready) << "pull " << i;
        operation_result const result = futures[i].get();
        EXPECT_TRUE(result.success) << "pull " << i << ": " << result.error_message;
        EXPECT_TRUE(read_file(destination_dir() / ("pwal_" + std::to_string(i))) == contents[i]) << "pull " << i;
    }

    operation_result const disconnected = client_->disconnect();
    EXPECT_TRUE(disconnected.success) << disconnected.error_message;
    EXPECT_TRUE(holding_peer_->wait_exit(sender_exit_timeout)) << "the holding peer did not exit";
}

// When disconnect() is called in parallel with a pull in progress, the pull returns a failure and disconnect()
// returns a success.
// The peer is an executable for tests that holds the transfer in the hook before reading. The test disconnects
// after verifying that the peer has entered the hook, so the pull is certainly in progress.
TEST_F(rdma_startup_file_transfer_scenario_test, disconnect_fails_a_pull_in_progress) {
    write_source_file("pwal_0000", "0123456789");
    { std::ofstream hold{(control_dir() / "hold").string()}; }
    ASSERT_NO_FATAL_FAILURE(start_holding_peer(4));
    create_client();
    operation_result const connected = client_->connect();
    ASSERT_TRUE(connected.success) << connected.error_message;

    std::future<operation_result> pulling = std::async(std::launch::async, [this]() {
        return client_->pull("pwal_0000", "pwal_0000");
    });
    // Waits for the peer to enter the hook before reading
    bool held = false;
    for (int i = 0; i < 500 && ! held; ++i) {
        held = boost::filesystem::exists(control_dir() / "held");
        if (! held) {
            std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
    }
    EXPECT_TRUE(held) << "the holding peer did not enter the read hook";
    EXPECT_EQ(pulling.wait_for(std::chrono::milliseconds{0}), std::future_status::timeout)
        << "the pull returned although the peer holds the transfer";

    operation_result const disconnected = client_->disconnect();
    std::future_status const status = pulling.wait_for(std::chrono::seconds{10});
    // Releases the hook. It is released here even if the pull has not returned, so that the test does not stay
    // blocked
    boost::filesystem::remove(control_dir() / "hold");

    EXPECT_TRUE(disconnected.success) << disconnected.error_message;
    ASSERT_EQ(status, std::future_status::ready) << "the pull did not return after disconnect()";
    operation_result const pulled = pulling.get();
    EXPECT_FALSE(pulled.success);
    EXPECT_NE(pulled.error_message.find("pull failed: transfer_aborted_by_shutdown (local)"), std::string::npos)
        << pulled.error_message;

    EXPECT_TRUE(holding_peer_->wait_exit(sender_exit_timeout)) << "the holding peer did not exit";
}

// pull writes the destination file in order from the beginning, and does not extend it first. The test reads the
// destination file repeatedly during the transfer, and checks that all of what was read is the same as the head
// of the source file of the same length (if the implementation extended the file first, or did not write in
// order, the part not written yet would be read as zeros and would not match). It also checks that the file was
// observed in the middle of the transfer at least once.
TEST_F(rdma_startup_file_transfer_scenario_test, pull_writes_the_file_in_order_without_extending_it_first) {
    std::string const content = patterned_content(pull_in_order_file_size, 3);
    write_source_file("large", content);
    ASSERT_NO_FATAL_FAILURE(start_and_connect());

    std::future<operation_result> pulling =
        std::async(std::launch::async, [this]() { return client_->pull("large", "large"); });
    std::size_t observations_in_progress = 0;
    bool every_observation_matched = true;
    while (every_observation_matched && pulling.wait_for(std::chrono::milliseconds{0}) == std::future_status::timeout) {
        std::string const arrived = read_arrived_part(destination_dir() / "large");
        if (arrived.size() > content.size() || content.compare(0, arrived.size(), arrived) != 0) {
            every_observation_matched = false;
            ADD_FAILURE() << "the destination file does not match the head of the source file: read "
                          << arrived.size() << " bytes of " << content.size();
        }
        if (! arrived.empty() && arrived.size() < content.size()) {
            ++observations_in_progress;
        }
    }

    operation_result const pulled = pulling.get();
    EXPECT_TRUE(pulled.success) << pulled.error_message;
    EXPECT_TRUE(read_arrived_part(destination_dir() / "large") == content);
    EXPECT_GT(observations_in_progress, 0U) << "the destination file was never observed in the middle of the pull";

    ASSERT_NO_FATAL_FAILURE(disconnect_and_expect_sender_exit(1));
}

// A datastore starts with the remote recovery from tglogsender. The flow from the constructor to
// wait_for_transfer_completion() runs on the rdma mode implementation. The entries read with a cursor are the
// same as those written to the source. After the completion, the log directory has only the files transferred
// from the source, and the snapshot file and its locator file, and has no marker file. tglogsender exits with 0
// when the processing of the completion disconnects.
TEST_F(rdma_startup_file_transfer_scenario_test, datastore_starts_with_the_remote_recovery_from_tglogsender) {
    // receive a failure of the startup as an exception instead of the termination of the process
    limestone::testing::enable_exception_throwing = true;
    std::map<std::string, std::string> const expected = create_source_log_directory();
    ASSERT_NO_FATAL_FAILURE(start_sender());
    test_log_transfer_environment environment{};
    environment.log_transfer_mode = "remote-recovery-rdma";
    environment.rdma_handshake_socket = client_socket_path();
    environment.rdma_service_id = std::to_string(service_id_);
    limestone::api::configuration conf{};
    conf.set_data_location(destination_dir().string());

    limestone::api::datastore_test datastore{conf};
    datastore.ready();
    std::map<std::string, std::string> entries{};
    {
        std::unique_ptr<limestone::api::snapshot> const snapshot = datastore.get_snapshot();
        std::unique_ptr<limestone::api::cursor> const cursor = snapshot->get_cursor();
        while (cursor->next()) {
            std::string key{};
            std::string value{};
            cursor->key(key);
            cursor->value(value);
            entries[key] = value;
        }
    }
    datastore.wait_for_transfer_completion();

    EXPECT_EQ(entries, expected);
    EXPECT_EQ(entries.size(), 200U);
    boost::filesystem::path const epoch_file{"epoch"};
    boost::filesystem::path const snapshot_file =
        boost::filesystem::path{std::string(limestone::api::snapshot::subdirectory_name_)}
        / std::string(limestone::api::snapshot::file_name_);
    boost::filesystem::path compacted_file{};
    for (boost::filesystem::path const& file : files_under(source_dir())) {
        std::string const name = file.string();
        if (name.find("compacted") != std::string::npos && name.find(".loc") == std::string::npos) {
            compacted_file = file;
        }
    }
    ASSERT_FALSE(compacted_file.empty()) << "no compacted WAL file in the log directory of the source";
    std::set<boost::filesystem::path> const transferred{
        "limestone-manifest.json", "compaction_catalog", "compaction_catalog.back", epoch_file, "pwal_0000",
        compacted_file, limestone::internal::locator_format::locator_file_path(compacted_file), source_blob_file};
    std::set<boost::filesystem::path> files_expected = transferred;
    files_expected.insert(snapshot_file);
    files_expected.insert(limestone::internal::locator_format::locator_file_path(snapshot_file));
    EXPECT_EQ(files_under(destination_dir()), files_expected);
    for (boost::filesystem::path const& file : transferred) {
        if (file == epoch_file) {
            // it does not match that of the source, because ready() appends the durable epoch to it
            continue;
        }
        EXPECT_TRUE(read_file(destination_dir() / file) == read_file(source_dir() / file)) << file.string();
    }
    EXPECT_FALSE(boost::filesystem::exists(
        limestone::internal::remote_recovery_marker::path_in(destination_dir())));
    ASSERT_TRUE(sender_->wait_exit(sender_exit_timeout)) << "tglogsender did not exit after the completion";
    ASSERT_TRUE(sender_->exit_code().has_value());
    EXPECT_EQ(*sender_->exit_code(), 0);

    datastore.shutdown();
}

// Even if the starting server terminates abnormally without disconnecting, log_sender::run() detects by
// keepalive that the peer is gone, and returns the exit code of a success.
// This test swaps the roles. log_sender runs on a thread of this process (to shorten the keepalive times by
// the settings). The connecting side is an executable for tests that stays connected without doing anything,
// and is terminated with a signal.
TEST_F(rdma_startup_file_transfer_scenario_test, log_sender_returns_when_the_peer_dies_without_disconnecting) {
    log_sender_settings settings{};
    settings.log_dir = source_dir();
    settings.connection.handshake_socket = server_socket_path();
    settings.connection.service_id = service_id_;
    settings.keepalive_interval = std::chrono::milliseconds{100};
    settings.keepalive_ack_timeout = std::chrono::milliseconds{300};

    // What the thread uses is held by shared pointers, so that the thread can be detached to end the test when
    // run() does not return
    std::shared_ptr<log_sender> const sender = std::make_shared<log_sender>(settings);
    std::shared_ptr<std::promise<int>> const exit_code = std::make_shared<std::promise<int>>();
    std::future<int> exit_code_future = exit_code->get_future();
    std::thread runner{[sender, exit_code]() { exit_code->set_value(sender->run()); }};

    bool const registered = server_daemon_->wait_for_log(registration_log());
    std::unique_ptr<daemon_process> receiver{};
    bool connected = false;
    if (registered) {
        receiver = std::make_unique<daemon_process>(
            std::vector<std::string>{
                "idle-receiver", client_socket_path(), std::to_string(service_id_), destination_dir().string()},
            FILE_TRANSFER_TEST_PEER_BIN);
        connected = receiver->started() && receiver->wait_for_log("file_transfer_test_peer: connected");
    }
    if (connected) {
        // After the connection, run() does not return while the peer is alive
        EXPECT_EQ(exit_code_future.wait_for(std::chrono::milliseconds{1500}), std::future_status::timeout)
            << "run() returned although the peer is alive";
        // It does not handle SIGTERM, so it ends without disconnecting
        receiver->terminate();
        EXPECT_TRUE(receiver->wait_exit());
    }

    std::future_status const status =
        connected ? exit_code_future.wait_for(std::chrono::seconds{10}) : std::future_status::timeout;
    if (status == std::future_status::ready) {
        runner.join();
    } else {
        // run() does not return until the peer connects or the peer is gone. Detaches the thread so that the
        // test does not stay blocked
        runner.detach();
    }

    ASSERT_TRUE(registered) << "the registration of log_sender did not reach the server daemon";
    ASSERT_TRUE(connected) << "the idle receiver did not connect";
    ASSERT_EQ(status, std::future_status::ready) << "run() did not return after the peer died";
    EXPECT_EQ(exit_code_future.get(), log_sender::exit_code_success);
}

} // namespace limestone::testing

#endif // LIMESTONE_ENABLE_RDMA
