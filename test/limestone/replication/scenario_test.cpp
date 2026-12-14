/*
 * Copyright 2025-2026 Project Tsurugi.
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
#include <limestone/api/log_channel.h>
#include <pthread.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <boost/filesystem.hpp>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "blob_file_resolver.h"
#include "internal.h"
#include "replication/replica_server.h"
#include "replication/replication_endpoint.h"
#include "replication_test_helper.h"
#include "test_root.h"
#include <limestone/api/storage_id_type.h>
#include "test_log_transfer_environment.h"

namespace limestone::testing {

using namespace limestone::replication;
using limestone::api::log_channel;
using limestone::api::datastore;
using limestone::internal::epoch_file_name;
using limestone::internal::last_durable_epoch;
using limestone::api::storage_id_type;

static constexpr const char* base_location = "/tmp/scenario_test";
static constexpr const char* master_location = "/tmp/scenario_test/master";
static constexpr const char* replica_location = "/tmp/scenario_test/replica";

// File-local: keep this struct out of external linkage to avoid ODR collision
// with similarly-shaped parametrization structs that other replication test
// files define in the same namespace.
namespace {

struct scenario_param {
    std::string name;
    bool execute_as_process;
};

inline std::ostream& operator<<(std::ostream& os, scenario_param const& param) {
    return os << param.name;
}

} // namespace


struct snapshot_entry {
    std::string key;
    std::string value;
    storage_id_type storage_id;
};

std::string read_file(boost::filesystem::path const& path) {
    std::ifstream ifs(path.string(), std::ios::binary);
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return oss.str();
}


class scenario_test : public ::testing::Test, public ::testing::WithParamInterface<scenario_param> {
protected:
    // The copy of the values of the environment variables given to the datastore (instead of setenv)
    limestone::testing::test_log_transfer_environment log_transfer_environment_{};

    void SetUp() override {
        pthread_setname_np(pthread_self(), "master_main");

        // prepare test directories
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(master_location);
        boost::filesystem::create_directories(replica_location);

        auto param = GetParam();
        setenv("GLOG_logtostderr", "1", 1);
        setenv("GLOG_logbufsecs", "0", 1);

        // start replica server
        uint16_t port = get_free_port();
        log_transfer_environment_.log_transfer_mode = "replication-tcp";
        log_transfer_environment_.tcp_endpoint = "tcp://127.0.0.1:" + std::to_string(port);
        if (param.execute_as_process) {
            start_replica_as_process();
        } else {
            int result = start_replica_as_thread();
            ASSERT_EQ(result, 0) << "Failed to start replica thread";
        }
    }

    void TearDown() override {
        // stop replica server
        stop_replica();

        // cleanup datastore
        ds.reset();

        // cleanup environment variable. This is done after the background threads of the replica and the master
        // stop (unsetenv called while they run races with the getenv in the log output)
        unsetenv("GLOG_logtostderr");
        unsetenv("GLOG_logbufsecs");

        // cleanup test directories
        boost::filesystem::remove_all(base_location);
    }

    void start_replica_as_process() {
        int out_pipe[2]{-1, -1};
        int err_pipe[2]{-1, -1};
        if (pipe(out_pipe) != 0) {
            FAIL() << "Failed to create stdout pipe";
        }
        if (pipe(err_pipe) != 0) {
            ::close(out_pipe[0]);
            ::close(out_pipe[1]);
            FAIL() << "Failed to create stderr pipe";
        }

        // The child process (tgreplica) reads the settings from the environment variables. setenv cannot be called
        // after fork, so the environment variables and the arguments given to the child process are built before
        // fork
        // Even if this process has variables of the same names, the child process gets the values given here
        // (getenv returns the first matching entry)
        std::string const mode_name{"TSURUGI_LOG_TRANSFER_MODE="};
        std::string const endpoint_name{"TSURUGI_TCP_ENDPOINT="};
        std::vector<std::string> child_environment{
            mode_name + log_transfer_environment_.log_transfer_mode.value(),
            endpoint_name + log_transfer_environment_.tcp_endpoint.value(),
        };
        for (char** entry = environ; *entry != nullptr; ++entry) {
            std::string inherited{*entry};
            if (inherited.compare(0, mode_name.size(), mode_name) == 0
                || inherited.compare(0, endpoint_name.size(), endpoint_name) == 0) {
                continue;
            }
            child_environment.push_back(std::move(inherited));
        }
        std::vector<char*> child_envp{};
        for (std::string& entry : child_environment) {
            child_envp.push_back(entry.data());
        }
        child_envp.push_back(nullptr);
        std::string child_program{"../src/tgreplica"};
        std::string child_log_dir{replica_location};
        std::vector<char*> child_argv{child_program.data(), child_log_dir.data(), nullptr};

        process_pid_ = fork();
        ASSERT_NE(process_pid_, -1) << "Failed to fork replica process";

        if (process_pid_ == 0) {
            ::close(out_pipe[0]);
            ::close(err_pipe[0]);
            ::dup2(out_pipe[1], STDOUT_FILENO);
            ::dup2(err_pipe[1], STDERR_FILENO);
            ::close(out_pipe[1]);
            ::close(err_pipe[1]);

            execve(child_program.c_str(), child_argv.data(), child_envp.data());
            std::perror("execve");
            _exit(127);
        }

        ::close(out_pipe[1]);
        ::close(err_pipe[1]);
        out_stream_ = fdopen(out_pipe[0], "r");
        if (out_stream_ == nullptr) {
            ::close(out_pipe[0]);
            ::close(err_pipe[0]);
            FAIL() << "Failed to open stdout stream";
        }
        err_stream_ = fdopen(err_pipe[0], "r");
        if (err_stream_ == nullptr) {
            fclose(out_stream_);
            out_stream_ = nullptr;
            ::close(err_pipe[0]);
            FAIL() << "Failed to open stderr stream";
        }
        // The thread only uses this promise while start_replica_as_process() is blocked
        // on wait_initialized.wait_for(), so the reference does not outlive this scope.
        std::promise<void> initialized;
        std::future<void> wait_initialized = initialized.get_future();

        out_thread_ = std::thread([&initialized, this]() {
            pthread_setname_np(pthread_self(), "out_thread");
            std::string out_line;
            char* line = nullptr;
            size_t capacity = 0;
            while (::getline(&line, &capacity, out_stream_) != -1) {
                out_line.assign(line);
                if (!out_line.empty() && out_line.back() == '\n') {
                    out_line.pop_back();
                }
                std::cout << "tgreplica> " << out_line << std::endl;

                if (out_line.find("initialized and listening") != std::string::npos) {
                    try {
                        initialized.set_value();
                    } catch (...) {
                    }
                }
            }
            free(line);
        });

        err_thread_ = std::thread([this]() {
            pthread_setname_np(pthread_self(), "err_thread");
            std::string err_line;
            char* line = nullptr;
            size_t capacity = 0;
            while (::getline(&line, &capacity, err_stream_) != -1) {
                err_line.assign(line);
                if (!err_line.empty() && err_line.back() == '\n') {
                    err_line.pop_back();
                }
                std::cerr << "tgreplica> " << err_line << std::endl;
            }
            free(line);
        });

        if (wait_initialized.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
            FAIL() << "Timed out waiting for replica initialization";
        }
    }

    int start_replica_as_thread() {
        boost::filesystem::path log_dir_path(replica_location);
        limestone::replication::replication_endpoint endpoint{log_transfer_environment_.tcp_endpoint};

        server.initialize(log_dir_path);
        if (!server.start_listener(endpoint.get_sockaddr())) {
            return 1;
        }
        replica_thread_ = std::thread([this]() {
            pthread_setname_np(pthread_self(), "replica_main");
            server.accept_loop();
        });
        return 0;
    }

    void stop_replica() {
        if (! GetParam().execute_as_process) {
            if (replica_thread_.joinable()) {
                server.shutdown();
                replica_thread_.join();
            }
        } else {
            if (process_pid_ > 0) {
                if (kill(process_pid_, SIGTERM) != 0 && errno != ESRCH) {
                    int error_num = errno;
                    FAIL() << "Failed to terminate replica process: "
                           << std::strerror(error_num) << " (errno=" << error_num << ")";
                }
                waitpid(process_pid_, nullptr, 0);
                process_pid_ = -1;
            }
            if (out_thread_.joinable()) {
                out_thread_.join();
            }
            if (err_thread_.joinable()) {
                err_thread_.join();
            }
            if (out_stream_ != nullptr) {
                fclose(out_stream_);
                out_stream_ = nullptr;
            }
            if (err_stream_ != nullptr) {
                fclose(err_stream_);
                err_stream_ = nullptr;
            }
        }
    }

    void gen_datastore(const char* location) {
        limestone::api::configuration conf{};
        conf.set_data_location(location);

        ds = std::make_unique<limestone::api::datastore_test>(conf);

        lc0_ = &ds->create_channel();
        lc1_ = &ds->create_channel();
        ds->ready();
    }

    auto get_snapshot_entries() {
        auto snapshot = ds->get_snapshot();
        auto cursor = snapshot->get_cursor();
        std::vector<snapshot_entry> snapshot_entries;
        while (cursor->next()) {
            snapshot_entry entry{};
            cursor->key(entry.key);
            cursor->value(entry.value);
            entry.storage_id = cursor->storage();
            snapshot_entries.emplace_back(entry);
        }
        return snapshot_entries;
    }

    auto read_master_pwal00() { return read_log_file(master_location, "pwal_0000"); }
    auto read_master_pwal01() { return read_log_file(master_location, "pwal_0001"); }
    auto read_replica_pwal00() { return read_log_file(replica_location, "pwal_0000"); }
    auto read_replica_pwal01() { return read_log_file(replica_location, "pwal_0001"); }
    auto get_master_epoch() { return get_epoch(master_location); }
    auto get_replica_epoch() { return get_epoch(replica_location); }

    template<typename Predicate>
    void wait_until(Predicate predicate,
                    std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        auto const deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (predicate()) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(predicate()) << "Timed out waiting for replication result";
    }

private:
    epoch_id_type get_epoch(boost::filesystem::path location) {
        auto epoch = last_durable_epoch(location / std::string(epoch_file_name));
        if (!epoch.has_value()) {
            return -1;
        }
        return epoch.value();
    }

protected:
    // for replica server
    pid_t process_pid_{-1};
    FILE* out_stream_{nullptr};
    FILE* err_stream_{nullptr};
    replica_server server{};
    std::thread replica_thread_;
    std::thread out_thread_;
    std::thread err_thread_;

    // for master
    std::unique_ptr<api::datastore_test> ds;
    log_channel* lc0_{};
    log_channel* lc1_{};
};

TEST_P(scenario_test, minimal_test) {
    // Replica is already initialized in SetUp
    // Start the master
    gen_datastore(master_location);

    ds->switch_epoch(1);

    // Verify that PWAL is transferred to the replica
    lc0_->begin_session();
    lc0_->add_entry(1, "k1", "v1", {1, 0});
    lc0_->end_session();

    {
        auto master_entries = read_master_pwal00();
        ASSERT_EQ(master_entries.size(), 1);
        EXPECT_TRUE(AssertLogEntry(master_entries[0], 1, "k1", "v1", 1, 0, {}, log_entry::entry_type::normal_entry));

        auto replica_entries = read_replica_pwal00();
        ASSERT_EQ(replica_entries.size(), 1);
        EXPECT_TRUE(AssertLogEntry(replica_entries[0], 1, "k1", "v1", 1, 0, {}, log_entry::entry_type::normal_entry));
    }

    // Verify that group commit is transferred
    ds->switch_epoch(2);
    EXPECT_EQ(get_master_epoch(), 1);
    EXPECT_EQ(get_replica_epoch(), 1);

    // Write PWAL in the next epoch
    lc0_->begin_session();
    lc0_->add_entry(1, "k2", "v2", {2, 0});
    lc0_->end_session();

    // Verify that writing PWAL alone does not advance the epoch
    EXPECT_EQ(get_master_epoch(), 1);
    EXPECT_EQ(get_replica_epoch(), 1);

    // Verify that the PWAL write is transferred to the replica
    {
        auto master_entries = read_master_pwal00();
        ASSERT_EQ(master_entries.size(), 2);
        EXPECT_TRUE(AssertLogEntry(master_entries[0], 1, "k1", "v1", 1, 0, {}, log_entry::entry_type::normal_entry));
        EXPECT_TRUE(AssertLogEntry(master_entries[1], 1, "k2", "v2", 2, 0, {}, log_entry::entry_type::normal_entry));

        auto replica_entries = read_replica_pwal00();
        ASSERT_EQ(replica_entries.size(), 2);
        EXPECT_TRUE(AssertLogEntry(replica_entries[0], 1, "k1", "v1", 1, 0, {}, log_entry::entry_type::normal_entry));
        EXPECT_TRUE(AssertLogEntry(replica_entries[1], 1, "k2", "v2", 2, 0, {}, log_entry::entry_type::normal_entry));
    }

    // Verify that group commit is transferred
    ds->switch_epoch(3);
    EXPECT_EQ(get_master_epoch(), 2);
    EXPECT_EQ(get_replica_epoch(), 2);

    // Verify the session markers, which read_log_file() cannot observe: both
    // sides must record the master's session epochs (issue #140).
    {
        std::vector<session_marker> expected_markers{
            {log_entry::entry_type::marker_begin, 1},
            {log_entry::entry_type::marker_end, 1},
            {log_entry::entry_type::marker_begin, 2},
            {log_entry::entry_type::marker_end, 2},
        };
        boost::filesystem::path const master_pwal = boost::filesystem::path{master_location} / "pwal_0000";
        boost::filesystem::path const replica_pwal = boost::filesystem::path{replica_location} / "pwal_0000";
        EXPECT_EQ(read_session_markers(master_pwal), expected_markers);
        EXPECT_EQ(read_session_markers(replica_pwal), expected_markers);

        // The replica's WAL must be byte-identical to the master's.
        expect_files_byte_identical(master_pwal, replica_pwal);
    }

    // Stop the master
    ds.reset();

    // Stop the replica
    stop_replica();

    // Start the master without a replica
    log_transfer_environment_.tcp_endpoint.reset();
    log_transfer_environment_.log_transfer_mode.reset();
    gen_datastore(master_location);

    // Verify the snapshot
    {
        auto snapshot_entries = get_snapshot_entries();
        ASSERT_EQ(snapshot_entries.size(), 2);
        EXPECT_EQ(snapshot_entries[0].key, "k1");
        EXPECT_EQ(snapshot_entries[0].value, "v1");
        EXPECT_EQ(snapshot_entries[0].storage_id, 1);
        EXPECT_EQ(snapshot_entries[1].key, "k2");
        EXPECT_EQ(snapshot_entries[1].value, "v2");
        EXPECT_EQ(snapshot_entries[1].storage_id, 1);
    }
    // Stop the master and restart it with the replica's data
    ds.reset();
    gen_datastore(replica_location);

    // Verify the snapshot again
    {
        auto snapshot_entries = get_snapshot_entries();
        ASSERT_EQ(snapshot_entries.size(), 2);
        EXPECT_EQ(snapshot_entries[0].key, "k1");
        EXPECT_EQ(snapshot_entries[0].value, "v1");
        EXPECT_EQ(snapshot_entries[0].storage_id, 1);
        EXPECT_EQ(snapshot_entries[1].key, "k2");
        EXPECT_EQ(snapshot_entries[1].value, "v2");
        EXPECT_EQ(snapshot_entries[1].storage_id, 1);
    }
}

// The SESSION_END message is sent before finished_epoch_id_ is updated, so its epoch must
// be read from current_epoch_id_; the replica rejects an END whose epoch differs from the
// one the session was begun at.
TEST_P(scenario_test, async_session_close_replicates_session_epoch) {
    log_transfer_environment_.async_session_close = "1";
    gen_datastore(master_location);

    ds->switch_epoch(1);
    lc0_->begin_session();
    lc0_->add_entry(1, "k1", "v1", {1, 0});
    lc0_->end_session();

    ds->switch_epoch(2);
    EXPECT_EQ(get_master_epoch(), 1);
    EXPECT_EQ(get_replica_epoch(), 1);

    {
        std::vector<session_marker> expected_markers{
            {log_entry::entry_type::marker_begin, 1},
            {log_entry::entry_type::marker_end, 1},
        };
        boost::filesystem::path const master_pwal = boost::filesystem::path{master_location} / "pwal_0000";
        boost::filesystem::path const replica_pwal = boost::filesystem::path{replica_location} / "pwal_0000";
        EXPECT_EQ(read_session_markers(master_pwal), expected_markers);
        EXPECT_EQ(read_session_markers(replica_pwal), expected_markers);
        expect_files_byte_identical(master_pwal, replica_pwal);
    }
}

TEST_P(scenario_test, blob_replication_end_to_end) {
    gen_datastore(master_location);

    constexpr blob_id_type blob_id = 9001U;
    std::string blob_content(8192, '\0');
    for (std::size_t i = 0; i < blob_content.size(); ++i) {
        blob_content[i] = static_cast<char>('a' + (i % 26));
    }

    auto master_blob_path = ds->get_blob_file(blob_id).path();
    boost::filesystem::create_directories(master_blob_path.parent_path());
    {
        std::ofstream ofs(master_blob_path.string(), std::ios::binary);
        ofs.write(blob_content.data(), static_cast<std::streamsize>(blob_content.size()));
    }

    ds->switch_epoch(1);

    lc0_->begin_session();
    lc0_->add_entry(1, "blob-key", "blob-value", {1, 0}, {blob_id});
    lc0_->end_session();

    wait_until([this]() {
        auto replica_entries = read_replica_pwal00();
        return replica_entries.size() == 1;
    });

    auto replica_entries = read_replica_pwal00();
    ASSERT_EQ(replica_entries.size(), 1U);
    EXPECT_TRUE(AssertLogEntry(
        replica_entries[0], 1, "blob-key", "blob-value", 1, 0, {blob_id},
        log_entry::entry_type::normal_with_blob));

    limestone::internal::blob_file_resolver replica_blob_resolver{
        boost::filesystem::path(replica_location)};
    auto replica_blob_path = replica_blob_resolver.resolve_path(blob_id);
    wait_until([&replica_blob_path]() {
        return boost::filesystem::exists(replica_blob_path);
    });
    EXPECT_EQ(read_file(replica_blob_path), blob_content);

    ds->switch_epoch(2);
    EXPECT_EQ(get_master_epoch(), 1);
    EXPECT_EQ(get_replica_epoch(), 1);
}

// ending a session in the tcp mode fixes the epoch after the replica has processed the end of the session
TEST_P(scenario_test, end_session_fixes_epoch_after_replica_ack) {
    gen_datastore(master_location);
    ds->switch_epoch(1);

    // the size of the WAL file of the replica when the epoch is fixed (0 if the file does not exist)
    const boost::filesystem::path replica_pwal = boost::filesystem::path{replica_location} / "pwal_0000";
    std::optional<std::uintmax_t> replica_pwal_size_at_epoch_fix;
    ds->on_end_session_finished_epoch_id_store_callback = [&]() {
        boost::system::error_code ec;
        std::uintmax_t size = boost::filesystem::file_size(replica_pwal, ec);
        replica_pwal_size_at_epoch_fix = ec ? 0 : size;
    };
    lc0_->begin_session();
    lc0_->add_entry(1, "k1", "v1", {1, 0});
    lc0_->end_session();
    ds->on_end_session_finished_epoch_id_store_callback = nullptr;

    // the replica returns the ACK after writing up to the end of the session to its WAL file and fsyncing it
    ASSERT_TRUE(replica_pwal_size_at_epoch_fix.has_value());
    EXPECT_GT(replica_pwal_size_at_epoch_fix.value(), 0U);
    EXPECT_EQ(replica_pwal_size_at_epoch_fix.value(), boost::filesystem::file_size(replica_pwal));
    ASSERT_EQ(read_replica_pwal00().size(), 1);
}

// Both thread and process modes run because either may surface distinct bugs
// (process-only catches wire/handshake issues; thread-only catches in-process
// replica_server lifecycle issues and provides a faster dev loop). The RDMA
// (TCP-less) counterpart of this scenario lives in scenario_tcpless_rdma_test.
INSTANTIATE_TEST_SUITE_P(
    variants,
    scenario_test,
    ::testing::Values(
        scenario_param{"tcp_thread", false},
        scenario_param{"tcp_process", true}),
    [](const ::testing::TestParamInfo<scenario_param>& info) {
        return info.param.name;
    });

}  // namespace limestone::testing
