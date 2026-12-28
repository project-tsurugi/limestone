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
#include <cstddef>
#include <fstream>
#include <future>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <boost/filesystem.hpp>

#include <gtest/gtest.h>

#include <limestone/api/configuration.h>
#include <limestone/api/cursor.h>
#include <limestone/api/datastore.h>
#include <limestone/api/limestone_exception.h>
#include <limestone/api/log_channel.h>
#include <limestone/api/snapshot.h>

#include <blob_file_resolver.h>
#include <datastore_impl.h>
#include <file_operations.h>
#include <internal.h>
#include <limestone_exception_helper.h>
#include <locator/locator_format.h>
#include <locator/locator_settings.h>
#include <manifest.h>
#include <remote_recovery/remote_recovery.h>
#include <remote_recovery/remote_recovery_marker.h>

#include "local_copy_startup_file_transfer_client.h"
#include "test_log_transfer_environment.h"
#include "test_root.h"

namespace limestone::testing {

using limestone::api::limestone_exception;
using limestone::internal::remote_recovery;
using limestone::internal::remote_recovery_marker;

namespace {

constexpr const char* base_location = "/tmp/datastore_remote_recovery_test";

const boost::filesystem::path manifest_file{"limestone-manifest.json"};
const boost::filesystem::path catalog_file{"compaction_catalog"};
const boost::filesystem::path epoch_file{"epoch"};
const boost::filesystem::path wal_file{"pwal_0000"};
const boost::filesystem::path blob_file{"blob/dir_00/0000000000000001.blob"};

// The limit of waiting for a condition to hold. It returns at once when the condition holds
constexpr std::chrono::milliseconds wait_limit{5000};

// The time after which something is considered to be waiting: if no result comes within it, it is waiting
constexpr std::chrono::milliseconds wait_check_time{100};

// The number of the entries written in one session
constexpr int entries_per_session = 100;

// An epoch greater than any of the epochs used to create the log directory of the source server
constexpr limestone::api::epoch_id_type epoch_after_source = 1000;

// The file operations that record the fsyncs of directories and the unlinks of files in the order of the calls.
// They can also make the fsync of a specified directory fail. They can be called from multiple threads at the same
// time
class recording_file_operations : public limestone::internal::real_file_operations {
public:
    int fsync_directory(const boost::filesystem::path& dir) override {
        {
            std::scoped_lock<std::mutex> const lock(mutex_);
            events_.emplace_back("fsync " + dir.string());
            if (failing_directory_.has_value() && failing_directory_.value() == dir) {
                errno = EIO;
                return -1;
            }
        }
        return real_file_operations::fsync_directory(dir);
    }

    int unlink(const char* filename) override {
        {
            std::scoped_lock<std::mutex> const lock(mutex_);
            events_.emplace_back(std::string{"unlink "} + filename);
        }
        return real_file_operations::unlink(filename);
    }

    // Makes the fsyncs of dir fail from now on
    void fail_fsync_of(boost::filesystem::path const& dir) {
        std::scoped_lock<std::mutex> const lock(mutex_);
        failing_directory_ = dir;
    }

    [[nodiscard]] std::vector<std::string> events() const {
        std::scoped_lock<std::mutex> const lock(mutex_);
        return events_;
    }

private:
    mutable std::mutex mutex_{};
    std::vector<std::string> events_{};
    std::optional<boost::filesystem::path> failing_directory_{};
};

} // namespace

// The tests of the path of the remote recovery in the constructor of datastore. Another directory created by a
// normal startup stands for the log directory of the source server, and the client for tests copies from it
class datastore_remote_recovery_test : public ::testing::Test {
protected:
    void SetUp() override {
        boost::filesystem::remove_all(base_location);
        boost::filesystem::create_directories(base_location);
        // receive a failure of the startup as an exception instead of the termination of the process
        limestone::testing::enable_exception_throwing = true;
    }

    void TearDown() override {
        datastore_ = nullptr;
        limestone::api::datastore_impl::set_file_operations_for_test(nullptr);
        limestone::testing::enable_exception_throwing = false;
        boost::filesystem::remove_all(base_location);
    }

    static boost::filesystem::path source_dir() {
        return boost::filesystem::path{base_location} / "source";
    }

    static boost::filesystem::path log_dir() {
        return boost::filesystem::path{base_location} / "log";
    }

    // The place for a copy of the log directory of the source server. It is used for the comparison with a
    // normal startup
    static boost::filesystem::path normal_dir() {
        return boost::filesystem::path{base_location} / "normal";
    }

    static limestone::api::configuration configuration_of(boost::filesystem::path const& location) {
        limestone::api::configuration conf{};
        conf.set_data_location(location.string());
        return conf;
    }

    // Creates the log directory of the source server by a normal startup. It has one WAL file and one BLOB file.
    // If rotate_epoch is true, it has only a rotated epoch file as the epoch files
    void create_source(bool rotate_epoch = false) {
        {
            limestone::api::datastore_test source{configuration_of(source_dir())};
            limestone::api::log_channel& channel = source.create_channel();
            source.ready();
            source.switch_epoch(1);
            channel.begin_session();
            channel.add_entry(1, "key", "value", {1, 0});
            channel.end_session();
            source.switch_epoch(2);
            if (rotate_epoch) {
                source.rotate_epoch_file();
            }
            source.shutdown();
        }
        if (rotate_epoch) {
            boost::filesystem::remove(source_dir() / epoch_file);
        }
        std::ofstream blob{(source_dir() / blob_file).string(), std::ios::binary};
        blob << "blob";
    }

    // Creates the log directory of the source server by a normal startup. If with_compacted_file is true, it writes
    // entries and performs a compaction (their keys begin with "c"). If with_wal_file is true, it writes entries
    // after that (their keys begin with "w"). It returns the entries written
    std::map<std::string, std::string> create_source_with(bool with_compacted_file, bool with_wal_file) {
        std::map<std::string, std::string> entries{};
        limestone::api::datastore_test source{configuration_of(source_dir())};
        limestone::api::log_channel& channel = source.create_channel();
        source.ready();
        limestone::api::epoch_id_type epoch = 1;
        source.switch_epoch(epoch);
        if (with_compacted_file) {
            write_entries(channel, "c", epoch, entries);
            ++epoch;
            source.switch_epoch(epoch);
            ++epoch;
            compact(source, epoch);
        }
        if (with_wal_file) {
            write_entries(channel, "w", epoch, entries);
            ++epoch;
            source.switch_epoch(epoch);
        }
        source.shutdown();
        return entries;
    }

    static void write_entries(limestone::api::log_channel& channel, std::string const& prefix,
                              limestone::api::epoch_id_type epoch, std::map<std::string, std::string>& entries) {
        channel.begin_session();
        for (int i = 0; i < entries_per_session; ++i) {
            std::string const key = prefix + "_key_" + std::to_string(1000 + i);
            std::string const value = prefix + "_value_" + std::to_string(i);
            channel.add_entry(1, key, value, {epoch, static_cast<std::uint64_t>(i)});
            entries[key] = value;
        }
        channel.end_session();
    }

    // Performs an online compaction. The compaction waits for the epoch to advance inside the rotation of the log
    // files. The epoch is advanced after the rotation is told to have started waiting (if it is advanced before
    // that, the compaction does not end)
    static void compact(limestone::api::datastore_test& source, limestone::api::epoch_id_type epoch) {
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
        source.switch_epoch(epoch);
        compaction.get();
        source.on_rotate_log_files_callback = nullptr;
        source.wait_for_blob_file_garbace_collector();
    }

    // Returns the name of the compacted WAL file in the log directory of the source server
    static boost::filesystem::path compacted_file_in_source() {
        std::string const locator_extension = ".loc";
        for (boost::filesystem::directory_entry const& entry : boost::filesystem::directory_iterator{source_dir()}) {
            std::string const name = entry.path().filename().string();
            bool const is_locator = name.size() > locator_extension.size()
                && name.compare(name.size() - locator_extension.size(), locator_extension.size(),
                                locator_extension) == 0;
            if (name.find("compacted") != std::string::npos && name.rfind("pwal_", 0) == 0 && ! is_locator) {
                return entry.path().filename();
            }
        }
        ADD_FAILURE() << "no compacted WAL file in " << source_dir().string();
        return {};
    }

    // Waits until ready() of the server being started creates the locator file of the snapshot file
    static bool wait_for_snapshot_locator_file() {
        boost::filesystem::path const snapshot_file =
            log_dir() / std::string(limestone::api::snapshot::subdirectory_name_)
            / std::string(limestone::api::snapshot::file_name_);
        boost::filesystem::path const snapshot_locator_file = locator_file_of(snapshot_file);
        std::chrono::steady_clock::time_point const deadline = std::chrono::steady_clock::now() + wait_limit;
        while (! boost::filesystem::exists(snapshot_locator_file)) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        return true;
    }

    static boost::filesystem::path locator_file_of(boost::filesystem::path const& file) {
        return limestone::internal::locator_format::locator_file_path(file);
    }

    // Reads the whole snapshot of the datastore being started with one cursor
    [[nodiscard]] std::map<std::string, std::string> read_all_with_cursor() const {
        std::unique_ptr<limestone::api::snapshot> const snapshot = datastore_->get_snapshot();
        std::unique_ptr<limestone::api::cursor> const cursor = snapshot->get_cursor();
        return read_all(*cursor);
    }

    // Reads the whole snapshot of the datastore being started with the cursors that share the regions
    [[nodiscard]] std::map<std::string, std::string> read_all_with_partitioned_cursors(std::size_t count) const {
        std::unique_ptr<limestone::api::snapshot> const snapshot = datastore_->get_snapshot();
        std::vector<std::unique_ptr<limestone::api::cursor>> const cursors = snapshot->get_partitioned_cursors(count);
        std::map<std::string, std::string> entries{};
        for (std::unique_ptr<limestone::api::cursor> const& cursor : cursors) {
            for (auto const& [key, value] : read_all(*cursor)) {
                EXPECT_EQ(entries.count(key), 0U) << key;
                entries[key] = value;
            }
        }
        return entries;
    }

    static std::map<std::string, std::string> read_all(limestone::api::cursor& cursor) {
        std::map<std::string, std::string> entries{};
        while (cursor.next()) {
            std::string key{};
            std::string value{};
            cursor.key(key);
            cursor.value(value);
            entries[key] = value;
        }
        return entries;
    }

    // Sets the mode that starts with the remote recovery
    void use_remote_recovery_mode() {
        log_transfer_environment_.log_transfer_mode = "remote-recovery-rdma";
        log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
        log_transfer_environment_.rdma_service_id = "100";
    }

    // Sets the mode back to a normal startup
    void use_normal_mode() {
        log_transfer_environment_.log_transfer_mode.reset();
        log_transfer_environment_.rdma_handshake_socket.reset();
        log_transfer_environment_.rdma_service_id.reset();
    }

    void start_datastore() {
        datastore_ = std::make_unique<limestone::api::datastore_test>(configuration_of(log_dir()));
    }

    // Copies the log directory of the source server to normal_dir(), starts it by a normal startup and shuts it
    // down. It returns the value of last_epoch(). Call it before setting the mode of the remote recovery
    static limestone::api::epoch_id_type start_a_copy_of_the_source_normally() {
        boost::filesystem::create_directories(normal_dir());
        for (boost::filesystem::recursive_directory_iterator it{source_dir()}, end{}; it != end; ++it) {
            boost::filesystem::path const destination =
                normal_dir() / boost::filesystem::relative(it->path(), source_dir());
            if (boost::filesystem::is_directory(it->path())) {
                boost::filesystem::create_directories(destination);
            } else {
                boost::filesystem::copy_file(it->path(), destination);
            }
        }
        limestone::api::datastore_test normal{configuration_of(normal_dir())};
        normal.ready();
        limestone::api::epoch_id_type const epoch = normal.last_epoch();
        normal.shutdown();
        return epoch;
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

    static boost::filesystem::path snapshot_file() {
        return boost::filesystem::path{std::string(limestone::api::snapshot::subdirectory_name_)}
            / std::string(limestone::api::snapshot::file_name_);
    }

    // Performs a normal startup and the remote recovery from the same log directory of the source server, and
    // checks that the snapshot files and their locator files are identical byte for byte. Call it after creating
    // the log directory of the source server
    void expect_the_same_snapshot_file_as_a_normal_startup() {
        start_a_copy_of_the_source_normally();
        use_remote_recovery_mode();
        start_datastore();
        datastore_->ready();
        datastore_->wait_for_transfer_completion();
        datastore_->shutdown();

        for (boost::filesystem::path const& file : {snapshot_file(), locator_file_of(snapshot_file())}) {
            ASSERT_TRUE(boost::filesystem::exists(normal_dir() / file)) << file.string();
            ASSERT_TRUE(boost::filesystem::exists(log_dir() / file)) << file.string();
            EXPECT_TRUE(read_file(log_dir() / file) == read_file(normal_dir() / file)) << file.string();
        }
    }

    // Makes the remote recovery fail by a failure of the pull of a BLOB file, and destroys the datastore. The
    // marker file and the files transferred before the failure remain in the log directory
    void fail_a_remote_recovery() {
        create_source();
        use_remote_recovery_mode();
        control_.hold_pull(blob_file);
        control_.fail_pull(blob_file, "injected pull failure");
        start_datastore();
        datastore_->ready();
        ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
        control_.release_pull(blob_file);
        EXPECT_THROW(datastore_->wait_for_transfer_completion(), limestone_exception);
        datastore_->shutdown();
        datastore_ = nullptr;
        ASSERT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
    }

    // Starts with the specified setting of the BLOB file GC
    void start_datastore_with_blob_gc(bool enabled) {
        limestone::api::configuration conf = configuration_of(log_dir());
        conf.set_blob_gc(enabled);
        datastore_ = std::make_unique<limestone::api::datastore_test>(conf);
    }

    // Makes the datastores created from now on use file_ops_
    void use_recording_file_operations() {
        limestone::api::datastore_impl::set_file_operations_for_test(&file_ops_);
    }

    // Creates the log directory of the source server by a normal startup. An entry of the WAL refers to the BLOB
    // of ID 2. Two BLOB files are placed: ID 1 (referred to from nowhere) and ID 2
    static void create_source_with_an_unreferenced_blob() {
        {
            limestone::api::datastore_test source{configuration_of(source_dir())};
            limestone::api::log_channel& channel = source.create_channel();
            source.ready();
            source.switch_epoch(1);
            channel.begin_session();
            channel.add_entry(1, "key", "value", {1, 0}, {2});
            channel.end_session();
            source.switch_epoch(2);
            source.shutdown();
        }
        limestone::internal::blob_file_resolver const resolver{source_dir()};
        for (limestone::api::blob_id_type const id : {1, 2}) {
            std::ofstream blob{resolver.resolve_path(id).string(), std::ios::binary};
            blob << "blob";
        }
    }

    // Returns the path of a BLOB file in the log directory of the server being started
    static boost::filesystem::path blob_path_in_log_dir(limestone::api::blob_id_type id) {
        limestone::internal::blob_file_resolver const resolver{log_dir()};
        return resolver.resolve_path(id);
    }

    static boost::filesystem::path blob_list_file() {
        return log_dir() / "blob" / std::string(remote_recovery::blob_list_file_name);
    }

    // Waits until path no longer exists
    static bool wait_for_absence(boost::filesystem::path const& path) {
        std::chrono::steady_clock::time_point const deadline = std::chrono::steady_clock::now() + wait_limit;
        while (boost::filesystem::exists(path)) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        return true;
    }

    [[nodiscard]] bool compaction_worker_launched() const {
        return datastore_->get_impl()->get_compaction_worker_launcher()->launched();
    }

    [[nodiscard]] remote_recovery& recovery() const {
        return *datastore_->get_impl()->get_remote_recovery();
    }

    static std::string read_file(boost::filesystem::path const& path) {
        std::ifstream in{path.string(), std::ios::binary};
        return std::string{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
    }

    recording_file_operations file_ops_{};
    test_log_transfer_environment log_transfer_environment_{};
    local_copy_transfer_control control_{};
    local_copy_startup_file_transfer_client_factory factory_{source_dir(), control_};
    std::unique_ptr<limestone::api::datastore_test> datastore_{};
};

// In a build without RDMA, this mode is rejected by the validation of the settings
#ifdef LIMESTONE_ENABLE_RDMA

// Starting into a log directory that does not exist, the constructor returns with the control files received and
// the remaining pulls started. The transfer completes on the background threads. The files received, except the
// BLOB files, are registered in the registry of the files in the log directory
TEST_F(datastore_remote_recovery_test, constructor_returns_with_the_control_files_and_the_pulls_started) {
    create_source();
    use_remote_recovery_mode();
    // hold the pull of the WAL file, to check that the constructor does not wait for it to complete
    control_.hold_pull(wal_file);

    start_datastore();

    for (boost::filesystem::path const& file : {manifest_file, catalog_file, epoch_file}) {
        EXPECT_TRUE(boost::filesystem::exists(log_dir() / file)) << file.string();
        EXPECT_EQ(read_file(log_dir() / file), read_file(source_dir() / file)) << file.string();
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
    EXPECT_TRUE(boost::filesystem::is_directory(log_dir() / "blob" / "dir_00"));
    EXPECT_TRUE(boost::filesystem::is_directory(log_dir() / "blob" / "dir_99"));
    EXPECT_TRUE(control_.wait_for_pull_start(wal_file, std::chrono::milliseconds{5000}));
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / wal_file));

    control_.release_pull(wal_file);
    EXPECT_TRUE(recovery().wait_until_finished());
    EXPECT_FALSE(recovery().failure().has_value());
    EXPECT_EQ(read_file(log_dir() / wal_file), read_file(source_dir() / wal_file));
    EXPECT_EQ(read_file(log_dir() / blob_file), "blob");

    std::set<boost::filesystem::path> const files = datastore_->files();
    EXPECT_EQ(files, (std::set<boost::filesystem::path>{log_dir() / manifest_file, log_dir() / catalog_file,
                                                         log_dir() / epoch_file, log_dir() / wal_file}));
    // the marker file remains until the completion of the transfer is processed
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// It can also start into a log directory that exists and is empty
TEST_F(datastore_remote_recovery_test, starts_into_an_existing_empty_directory) {
    create_source();
    use_remote_recovery_mode();
    boost::filesystem::create_directories(log_dir());

    start_datastore();

    EXPECT_TRUE(recovery().wait_until_finished());
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / wal_file));
}

// Starting into a log directory that is not empty fails. The existing files are not touched, and the marker file
// is not created
TEST_F(datastore_remote_recovery_test, fails_if_the_log_directory_is_not_empty) {
    create_source();
    use_remote_recovery_mode();
    boost::filesystem::create_directories(log_dir());
    { std::ofstream existing{(log_dir() / "existing").string()}; }

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_FALSE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / manifest_file));
    EXPECT_TRUE(control_.completed_pulls().empty());
}

// A log directory that has only a directory is also not empty, and the startup fails
TEST_F(datastore_remote_recovery_test, fails_if_the_log_directory_has_a_directory) {
    create_source();
    use_remote_recovery_mode();
    boost::filesystem::create_directories(log_dir() / "blob");

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_FALSE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the connection settings are insufficient, it fails before touching the log directory
TEST_F(datastore_remote_recovery_test, fails_if_the_connection_settings_are_invalid) {
    create_source();
    use_remote_recovery_mode();
    log_transfer_environment_.rdma_handshake_socket = std::nullopt;

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_FALSE(boost::filesystem::exists(log_dir()));
}

// A failure of the connection is a failure of the startup. The marker file remains
TEST_F(datastore_remote_recovery_test, fails_if_the_connection_fails) {
    create_source();
    use_remote_recovery_mode();
    control_.fail_connect("injected connect failure");

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the log directory of the source server has the marker file, it fails without pulling the control files
TEST_F(datastore_remote_recovery_test, fails_if_the_source_has_the_marker_file) {
    create_source();
    use_remote_recovery_mode();
    { std::ofstream marker{remote_recovery_marker::path_in(source_dir()).string()}; }

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_TRUE(control_.completed_pulls().empty());
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// A failure of the pull of a control file is a failure of the startup
TEST_F(datastore_remote_recovery_test, fails_if_the_pull_of_a_control_file_fails) {
    create_source();
    use_remote_recovery_mode();
    control_.fail_pull(catalog_file, "injected pull failure");

    EXPECT_THROW(start_datastore(), limestone_exception);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the listing of the source server lacks the locator file of the compacted WAL file registered in the catalog,
// the startup fails. The background transfer has not been started
TEST_F(datastore_remote_recovery_test, fails_if_the_source_lacks_a_file_registered_in_the_catalog) {
    create_source_with(true, false);
    boost::filesystem::remove(source_dir() / locator_file_of(compacted_file_in_source()));
    use_remote_recovery_mode();

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "blob" / std::string(remote_recovery::blob_list_file_name)));
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If two or more compacted WAL files are registered in the catalog, the startup fails. The background transfer
// has not been started
TEST_F(datastore_remote_recovery_test, fails_if_the_catalog_has_multiple_compacted_files) {
    create_source_with(true, false);
    // add one more line of a compacted WAL file, with another name, to the catalog of the source server
    std::string catalog_text = read_file(source_dir() / catalog_file);
    std::string const key = "COMPACTED_FILE ";
    std::size_t const line_begin = catalog_text.find(key);
    ASSERT_NE(line_begin, std::string::npos) << catalog_text;
    std::size_t const line_end = catalog_text.find('\n', line_begin);
    ASSERT_NE(line_end, std::string::npos) << catalog_text;
    std::string const line = catalog_text.substr(line_begin, line_end - line_begin);
    std::string const added_line = key + "another_" + line.substr(key.size()) + "\n";
    catalog_text.insert(line_begin, added_line);
    {
        std::ofstream out{(source_dir() / catalog_file).string(), std::ios::binary | std::ios::trunc};
        out << catalog_text;
    }
    use_remote_recovery_mode();

    EXPECT_THROW(start_datastore(), limestone_exception);

    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "blob" / std::string(remote_recovery::blob_list_file_name)));
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// A file in the log directory of the source server whose name matches none of the kinds is not transferred. It
// is not a failure
TEST_F(datastore_remote_recovery_test, file_that_matches_none_of_the_kinds_is_not_transferred) {
    boost::filesystem::path const unclassified_file{"unclassified_file"};
    create_source();
    { std::ofstream unclassified{(source_dir() / unclassified_file).string()}; }
    use_remote_recovery_mode();

    start_datastore();

    EXPECT_TRUE(recovery().wait_until_finished());
    EXPECT_FALSE(recovery().failure().has_value());
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / unclassified_file));
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / wal_file));
}

// If the format version of the source server does not match, it fails without migrating. The background transfer
// has not been started
TEST_F(datastore_remote_recovery_test, fails_if_the_format_version_does_not_match) {
    create_source();
    use_remote_recovery_mode();
    std::string manifest_text = read_file(source_dir() / manifest_file);
    std::string const current = "\"persistent_format_version\":"
        + std::to_string(limestone::internal::manifest::default_persistent_format_version);
    std::size_t const position = manifest_text.find(current);
    ASSERT_NE(position, std::string::npos) << manifest_text;
    manifest_text.replace(
        position, current.size(),
        "\"persistent_format_version\":"
            + std::to_string(limestone::internal::manifest::default_persistent_format_version - 1));
    {
        std::ofstream out{(source_dir() / manifest_file).string(), std::ios::binary | std::ios::trunc};
        out << manifest_text;
    }

    EXPECT_THROW(start_datastore(), limestone_exception);

    // the manifest file received has not been rewritten
    EXPECT_EQ(read_file(log_dir() / manifest_file), manifest_text);
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / wal_file));
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / "blob" / std::string(remote_recovery::blob_list_file_name)));
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the source server has no epoch file but only rotated epoch files, the epoch file after ready() holds the
// durable epoch read from them
TEST_F(datastore_remote_recovery_test, ready_writes_the_durable_epoch_of_the_rotated_epoch_files_to_the_epoch_file) {
    create_source(true);
    use_remote_recovery_mode();
    std::optional<limestone::api::epoch_id_type> source_epoch{};
    for (boost::filesystem::path const& rotated : limestone::internal::filter_epoch_files(source_dir())) {
        std::optional<limestone::api::epoch_id_type> const epoch = limestone::internal::last_durable_epoch(rotated);
        if (epoch.has_value() && (! source_epoch.has_value() || source_epoch.value() < epoch.value())) {
            source_epoch = epoch;
        }
    }
    ASSERT_TRUE(source_epoch.has_value());
    ASSERT_FALSE(boost::filesystem::exists(source_dir() / epoch_file));

    start_datastore();
    datastore_->ready();

    ASSERT_TRUE(boost::filesystem::exists(log_dir() / epoch_file));
    EXPECT_EQ(limestone::internal::last_durable_epoch(log_dir() / epoch_file), source_epoch);
    EXPECT_EQ(datastore_->files().count(log_dir() / epoch_file), 1U);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// shutdown() stops the transfer in progress and waits for the background threads to end. The marker file is not
// removed
TEST_F(datastore_remote_recovery_test, shutdown_stops_the_transfer) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(wal_file);
    start_datastore();
    ASSERT_TRUE(control_.wait_for_pull_start(wal_file, std::chrono::milliseconds{5000}));

    datastore_->shutdown();

    EXPECT_FALSE(recovery().wait_until_finished());
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / wal_file));
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// With WAL files only, ready() returns, and all the entries of the source server can be read
TEST_F(datastore_remote_recovery_test, ready_succeeds_with_wal_files_only) {
    std::map<std::string, std::string> const expected = create_source_with(false, true);
    use_remote_recovery_mode();
    start_datastore();

    datastore_->ready();

    EXPECT_EQ(read_all_with_cursor(), expected);
    EXPECT_EQ(read_all_with_partitioned_cursors(2), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// With no WAL file and no compacted WAL file, ready() returns, and there is no entry to read
TEST_F(datastore_remote_recovery_test, ready_succeeds_with_no_wal_file_and_no_compacted_file) {
    std::map<std::string, std::string> const expected = create_source_with(false, false);
    ASSERT_TRUE(expected.empty());
    use_remote_recovery_mode();
    start_datastore();

    datastore_->ready();

    EXPECT_TRUE(read_all_with_cursor().empty());
    EXPECT_TRUE(read_all_with_partitioned_cursors(2).empty());
    EXPECT_TRUE(recovery().wait_until_finished());
}

// With entries only in the compacted WAL file, ready() returns, and all the entries of the source server can be
// read
TEST_F(datastore_remote_recovery_test, ready_succeeds_with_a_compacted_file_only) {
    std::map<std::string, std::string> const expected = create_source_with(true, false);
    use_remote_recovery_mode();
    start_datastore();

    datastore_->ready();

    EXPECT_EQ(read_all_with_cursor(), expected);
    EXPECT_EQ(read_all_with_partitioned_cursors(2), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// With entries in both the WAL files and the compacted WAL file, ready() returns, and all the entries of the
// source server can be read
TEST_F(datastore_remote_recovery_test, ready_succeeds_with_wal_files_and_a_compacted_file) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    ASSERT_EQ(expected.size(), static_cast<std::size_t>(2 * entries_per_session));
    use_remote_recovery_mode();
    start_datastore();

    datastore_->ready();

    EXPECT_EQ(read_all_with_cursor(), expected);
    EXPECT_EQ(read_all_with_partitioned_cursors(2), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// ready() does not wait for the pull of the compacted WAL file to complete. The cursors that share the regions
// wait for the compacted WAL file that has not arrived, and read all the entries after it arrives
TEST_F(datastore_remote_recovery_test, partitioned_cursors_read_the_compacted_file_being_transferred) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    use_remote_recovery_mode();
    control_.hold_pull(compacted_file);
    start_datastore();

    datastore_->ready();

    ASSERT_TRUE(control_.wait_for_pull_start(compacted_file, wait_limit));
    EXPECT_FALSE(boost::filesystem::exists(log_dir() / compacted_file));
    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [this] { return read_all_with_partitioned_cursors(2); });
    EXPECT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(compacted_file);
    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    EXPECT_EQ(read.get(), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// The cursor that reads the whole files also waits for the compacted WAL file that has not arrived, and reads
// all the entries after it arrives
TEST_F(datastore_remote_recovery_test, cursor_reads_the_compacted_file_being_transferred) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    use_remote_recovery_mode();
    control_.hold_pull(compacted_file);
    start_datastore();

    datastore_->ready();

    ASSERT_TRUE(control_.wait_for_pull_start(compacted_file, wait_limit));
    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [this] { return read_all_with_cursor(); });
    EXPECT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(compacted_file);
    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    EXPECT_EQ(read.get(), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// A cursor of a snapshot obtained by shared_snapshot() also waits for the compacted WAL file that has not
// arrived, and reads all the entries after it arrives
TEST_F(datastore_remote_recovery_test, cursor_of_a_shared_snapshot_reads_the_compacted_file_being_transferred) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    use_remote_recovery_mode();
    control_.hold_pull(compacted_file);
    start_datastore();

    datastore_->ready();

    ASSERT_TRUE(control_.wait_for_pull_start(compacted_file, wait_limit));
    std::shared_ptr<limestone::api::snapshot> const snapshot = datastore_->shared_snapshot();
    std::unique_ptr<limestone::api::cursor> const cursor = snapshot->get_cursor();
    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [&cursor] { return read_all(*cursor); });
    EXPECT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(compacted_file);
    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    EXPECT_EQ(read.get(), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// A snapshot created after the pull has succeeded reads the compacted WAL file as a normal file
TEST_F(datastore_remote_recovery_test, snapshot_after_the_transfer_reads_the_compacted_file_as_a_normal_file) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    use_remote_recovery_mode();
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(recovery().wait_until_finished());

    EXPECT_FALSE(datastore_->get_impl()->get_compacted_file_transfer().has_value());
    EXPECT_EQ(read_all_with_partitioned_cursors(2), expected);
}

// ready() waits for the pull of the locator file of the compacted WAL file to succeed
TEST_F(datastore_remote_recovery_test, ready_waits_for_the_locator_file) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    boost::filesystem::path const locator_file = locator_file_of(compacted_file_in_source());
    use_remote_recovery_mode();
    control_.hold_pull(locator_file);
    start_datastore();

    std::future<void> ready = std::async(std::launch::async, [this] { datastore_->ready(); });
    EXPECT_TRUE(control_.wait_for_pull_start(locator_file, wait_limit));
    // check that ready() does not return even after the snapshot file has been created
    EXPECT_TRUE(wait_for_snapshot_locator_file());
    EXPECT_EQ(ready.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(locator_file);
    ASSERT_EQ(ready.wait_for(wait_limit), std::future_status::ready);
    ready.get();
    EXPECT_EQ(read_all_with_partitioned_cursors(2), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// If the snapshot file becomes the primary file, ready() also waits for the pull of the compacted WAL file to
// succeed. A snapshot after that reads the compacted WAL file as a normal file
TEST_F(datastore_remote_recovery_test, ready_waits_for_the_compacted_file_if_the_snapshot_file_is_primary) {
    std::map<std::string, std::string> const expected = create_source_with(true, true);
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    use_remote_recovery_mode();
    control_.hold_pull(compacted_file);
    start_datastore();
    // make the locator file of the snapshot file have more records than that of the compacted WAL file
    datastore_->get_impl()->set_locator_settings_for_test(limestone::internal::locator_settings{64, 1});

    std::future<void> ready = std::async(std::launch::async, [this] { datastore_->ready(); });
    EXPECT_TRUE(control_.wait_for_pull_start(compacted_file, wait_limit));
    // check that ready() does not return even after the snapshot file has been created
    EXPECT_TRUE(wait_for_snapshot_locator_file());
    EXPECT_EQ(ready.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(compacted_file);
    ASSERT_EQ(ready.wait_for(wait_limit), std::future_status::ready);
    ready.get();
    EXPECT_FALSE(datastore_->get_impl()->get_compacted_file_transfer().has_value());
    EXPECT_EQ(read_all_with_partitioned_cursors(2), expected);
    EXPECT_TRUE(recovery().wait_until_finished());
}

// If the pull of a WAL file fails, ready() fails with an exception that has the first failure
TEST_F(datastore_remote_recovery_test, ready_fails_with_the_cause_if_the_pull_of_a_wal_file_fails) {
    create_source();
    use_remote_recovery_mode();
    control_.fail_pull(wal_file, "injected pull failure");
    start_datastore();

    try {
        datastore_->ready();
        FAIL() << "ready() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected pull failure"), std::string::npos) << message;
        EXPECT_NE(message.find(wal_file.string()), std::string::npos) << message;
        EXPECT_EQ(message.find("corrupted"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If a stop request cancels the transfer while ready() is waiting for a WAL file, ready() fails with an exception
// that says so. It is not treated as a corruption of the log directory
TEST_F(datastore_remote_recovery_test, ready_fails_as_a_cancellation_if_the_transfer_is_stopped) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(wal_file);
    start_datastore();
    std::future<void> ready = std::async(std::launch::async, [this] { datastore_->ready(); });
    EXPECT_TRUE(control_.wait_for_pull_start(wal_file, wait_limit));
    ASSERT_EQ(ready.wait_for(wait_check_time), std::future_status::timeout);

    recovery().stop();

    ASSERT_EQ(ready.wait_for(wait_limit), std::future_status::ready);
    try {
        ready.get();
        FAIL() << "ready() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
        EXPECT_EQ(message.find("corrupted"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the transfer is cancelled while ready() is waiting for the pull of the locator file, ready() fails with an
// exception that tells why the transfer was cancelled
TEST_F(datastore_remote_recovery_test, ready_fails_if_the_transfer_is_cancelled_while_waiting_for_the_locator_file) {
    create_source_with(true, true);
    boost::filesystem::path const locator_file = locator_file_of(compacted_file_in_source());
    use_remote_recovery_mode();
    control_.hold_pull(locator_file);
    start_datastore();
    std::future<void> ready = std::async(std::launch::async, [this] { datastore_->ready(); });
    EXPECT_TRUE(control_.wait_for_pull_start(locator_file, wait_limit));
    // let the snapshot file be created, so that ready() is waiting for the locator file
    EXPECT_TRUE(wait_for_snapshot_locator_file());
    ASSERT_EQ(ready.wait_for(wait_check_time), std::future_status::timeout);

    recovery().stop();

    ASSERT_EQ(ready.wait_for(wait_limit), std::future_status::ready);
    try {
        ready.get();
        FAIL() << "ready() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the transfer is cancelled while ready() is waiting for the pull of the compacted WAL file, in the case where
// the snapshot file becomes the primary file, ready() fails with an exception that tells why the transfer was
// cancelled
TEST_F(datastore_remote_recovery_test, ready_fails_if_the_transfer_is_cancelled_while_waiting_for_the_compacted_file) {
    create_source_with(true, true);
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    use_remote_recovery_mode();
    control_.hold_pull(compacted_file);
    start_datastore();
    // make the locator file of the snapshot file have more records than that of the compacted WAL file
    datastore_->get_impl()->set_locator_settings_for_test(limestone::internal::locator_settings{64, 1});
    std::future<void> ready = std::async(std::launch::async, [this] { datastore_->ready(); });
    EXPECT_TRUE(control_.wait_for_pull_start(compacted_file, wait_limit));
    // let the snapshot file be created, so that ready() is waiting for the compacted WAL file
    EXPECT_TRUE(wait_for_snapshot_locator_file());
    ASSERT_EQ(ready.wait_for(wait_check_time), std::future_status::timeout);

    recovery().stop();

    ASSERT_EQ(ready.wait_for(wait_limit), std::future_status::ready);
    try {
        ready.get();
        FAIL() << "ready() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the pull of the locator file fails, ready() fails with an exception that has the first failure
TEST_F(datastore_remote_recovery_test, ready_fails_with_the_cause_if_the_pull_of_the_locator_file_fails) {
    create_source_with(true, false);
    boost::filesystem::path const locator_file = locator_file_of(compacted_file_in_source());
    use_remote_recovery_mode();
    control_.fail_pull(locator_file, "injected pull failure");
    start_datastore();

    try {
        datastore_->ready();
        FAIL() << "ready() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected pull failure"), std::string::npos) << message;
        EXPECT_NE(message.find(locator_file.string()), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// A cursor waiting for the compacted WAL file that has not arrived throws when the transfer is cancelled
TEST_F(datastore_remote_recovery_test, cursor_waiting_for_the_compacted_file_throws_if_the_transfer_is_cancelled) {
    create_source_with(true, true);
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    use_remote_recovery_mode();
    control_.hold_pull(compacted_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(compacted_file, wait_limit));
    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [this] { return read_all_with_partitioned_cursors(2); });
    ASSERT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);

    datastore_->shutdown();

    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    EXPECT_THROW(read.get(), limestone_exception);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// Even if the upper layer does not call wait_for_transfer_completion(), the completion is processed when the
// transfer ends. The marker file and the list file of the BLOB files are removed, and the received files remain
TEST_F(datastore_remote_recovery_test, completes_without_the_call_of_wait_for_transfer_completion) {
    create_source();
    use_remote_recovery_mode();
    start_datastore();

    datastore_->ready();

    EXPECT_TRUE(wait_for_absence(remote_recovery_marker::path_in(log_dir())));
    EXPECT_FALSE(boost::filesystem::exists(blob_list_file()));
    EXPECT_TRUE(boost::filesystem::exists(log_dir() / wal_file));
    EXPECT_EQ(read_file(log_dir() / blob_file), "blob");
    EXPECT_TRUE(recovery().wait_until_finished());
}

// wait_for_transfer_completion() does not return until the transfer of the BLOB files and the processing of the
// completion end. A call after the completion returns at once
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_waits_for_the_completion) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();

    std::future<void> waited =
        std::async(std::launch::async, [this] { datastore_->wait_for_transfer_completion(); });
    EXPECT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    EXPECT_EQ(waited.wait_for(wait_check_time), std::future_status::timeout);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));

    control_.release_pull(blob_file);

    ASSERT_EQ(waited.wait_for(wait_limit), std::future_status::ready);
    waited.get();
    EXPECT_FALSE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
    EXPECT_FALSE(boost::filesystem::exists(blob_list_file()));
    EXPECT_EQ(read_file(log_dir() / blob_file), "blob");
    datastore_->wait_for_transfer_completion();
}

// The processing of the completion fsyncs the log directory and the subdirectories of the blob directory, and
// then removes the marker file. After that, it fsyncs the log directory once more
TEST_F(datastore_remote_recovery_test, completion_fsyncs_the_directories_before_removing_the_marker_file) {
    create_source();
    use_remote_recovery_mode();
    use_recording_file_operations();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    // exclude the records so far (the fsyncs in the constructor and in ready())
    std::size_t const recorded_before = file_ops_.events().size();

    control_.release_pull(blob_file);
    datastore_->wait_for_transfer_completion();

    std::vector<std::string> const all_events = file_ops_.events();
    std::vector<std::string> const events{
        all_events.begin() + static_cast<std::ptrdiff_t>(recorded_before), all_events.end()};
    std::string const marker_unlink = "unlink " + remote_recovery_marker::path_in(log_dir()).string();
    std::string const log_dir_fsync = "fsync " + log_dir().string();
    std::vector<std::string>::const_iterator const unlinked =
        std::find(events.begin(), events.end(), marker_unlink);
    ASSERT_NE(unlinked, events.end());
    EXPECT_NE(std::find(events.begin(), unlinked, log_dir_fsync), unlinked);
    limestone::internal::blob_file_resolver const resolver{log_dir()};
    EXPECT_EQ(resolver.get_subdirectories().size(), 100U);
    for (boost::filesystem::path const& subdirectory : resolver.get_subdirectories()) {
        EXPECT_NE(std::find(events.begin(), unlinked, "fsync " + subdirectory.string()), unlinked)
            << subdirectory.string();
    }
    EXPECT_NE(std::find(unlinked, events.end(), log_dir_fsync), events.end());
}

// The processing of the completion starts the scans of the BLOB file GC. The BLOB file referred to from nowhere
// is removed
TEST_F(datastore_remote_recovery_test, completion_starts_the_scans_of_the_blob_file_gc) {
    create_source_with_an_unreferenced_blob();
    use_remote_recovery_mode();
    boost::filesystem::path const unreferenced_blob =
        boost::filesystem::relative(blob_path_in_log_dir(1), log_dir());
    control_.hold_pull(unreferenced_blob);
    start_datastore_with_blob_gc(true);
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(unreferenced_blob, wait_limit));
    // if the scans were started in ready(), they would end here without seeing the BLOB file of ID 1, and the
    // file would remain
    datastore_->wait_for_blob_file_garbace_collector();
    control_.release_pull(unreferenced_blob);

    datastore_->wait_for_transfer_completion();
    datastore_->wait_for_blob_file_garbace_collector();

    EXPECT_FALSE(boost::filesystem::exists(blob_path_in_log_dir(1)));
    EXPECT_TRUE(boost::filesystem::exists(blob_path_in_log_dir(2)));
}

// If the BLOB file GC is disabled in the configuration, the processing of the completion does not start the
// scans. The BLOB file that is not referred to also remains
TEST_F(datastore_remote_recovery_test, completion_does_not_start_the_blob_file_gc_if_it_is_disabled) {
    create_source_with_an_unreferenced_blob();
    use_remote_recovery_mode();
    start_datastore_with_blob_gc(false);
    datastore_->ready();

    datastore_->wait_for_transfer_completion();
    datastore_->wait_for_blob_file_garbace_collector();

    EXPECT_TRUE(boost::filesystem::exists(blob_path_in_log_dir(1)));
    EXPECT_TRUE(boost::filesystem::exists(blob_path_in_log_dir(2)));
}

// If the pull of a BLOB file fails, wait_for_transfer_completion() fails with an exception that carries the
// content of the first failure. The marker file remains
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_fails_with_the_cause_if_a_pull_fails) {
    create_source();
    use_remote_recovery_mode();
    // hold the pull, and make it fail after ready() returns (if it failed during ready(), ready() would fail)
    control_.hold_pull(blob_file);
    control_.fail_pull(blob_file, "injected pull failure");
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));

    control_.release_pull(blob_file);

    try {
        datastore_->wait_for_transfer_completion();
        FAIL() << "wait_for_transfer_completion() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected pull failure"), std::string::npos) << message;
        EXPECT_NE(message.find(blob_file.string()), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If an fsync in the processing of the completion fails, wait_for_transfer_completion() fails with an exception.
// The marker file remains
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_fails_if_the_completion_fails) {
    create_source();
    use_remote_recovery_mode();
    use_recording_file_operations();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    file_ops_.fail_fsync_of(log_dir());

    control_.release_pull(blob_file);

    try {
        datastore_->wait_for_transfer_completion();
        FAIL() << "wait_for_transfer_completion() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("fail to fsync directory"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the fsync of a subdirectory of the blob directory in the processing of the completion fails,
// wait_for_transfer_completion() also fails with an exception. The marker file remains
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_fails_if_the_fsync_of_a_blob_subdirectory_fails) {
    create_source();
    use_remote_recovery_mode();
    use_recording_file_operations();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    boost::filesystem::path const subdirectory = (log_dir() / blob_file).parent_path();
    file_ops_.fail_fsync_of(subdirectory);

    control_.release_pull(blob_file);

    try {
        datastore_->wait_for_transfer_completion();
        FAIL() << "wait_for_transfer_completion() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("fail to fsync directory: " + subdirectory.string()), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If shutdown() is called in the middle of the transfer, wait_for_transfer_completion() after that fails as a
// cancellation by a request to stop. The marker file remains
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_fails_after_shutdown_during_the_transfer) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));

    datastore_->shutdown();

    try {
        datastore_->wait_for_transfer_completion();
        FAIL() << "wait_for_transfer_completion() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If shutdown() is called before ready(), wait_for_transfer_completion() after that fails instead of waiting
// forever
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_fails_after_shutdown_before_ready) {
    create_source();
    use_remote_recovery_mode();
    start_datastore();

    datastore_->shutdown();

    try {
        datastore_->wait_for_transfer_completion();
        FAIL() << "wait_for_transfer_completion() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("stopped before it completed"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// When the snapshot and the cursors are destroyed first and the transfer completes later, the compaction worker
// thread starts when the transfer completes
TEST_F(datastore_remote_recovery_test, compaction_worker_starts_at_the_completion_if_the_snapshot_is_released_first) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));

    {
        std::unique_ptr<limestone::api::snapshot> const snapshot = datastore_->get_snapshot();
        std::unique_ptr<limestone::api::cursor> const cursor = snapshot->get_cursor();
        // read only the first entry, because reading to the end would wait for the completion of the transfer
        EXPECT_TRUE(cursor->next());
    }
    EXPECT_FALSE(compaction_worker_launched());

    control_.release_pull(blob_file);
    datastore_->wait_for_transfer_completion();

    EXPECT_TRUE(compaction_worker_launched());
}

// When the transfer completes first and the snapshot and the cursors are destroyed later, the compaction worker
// thread starts when they are destroyed
TEST_F(datastore_remote_recovery_test, compaction_worker_starts_at_the_release_of_the_snapshot_if_completed_first) {
    create_source();
    use_remote_recovery_mode();
    start_datastore();
    datastore_->ready();

    datastore_->wait_for_transfer_completion();
    EXPECT_FALSE(compaction_worker_launched());

    EXPECT_FALSE(read_all_with_cursor().empty());

    EXPECT_TRUE(compaction_worker_launched());
}

// Even if the upper layer does not call wait_for_transfer_completion(), after the partitioned cursors have
// returned all the entries, next() does not return until the transfer of the BLOB files and the processing of the
// completion end. When they end, it returns false
TEST_F(datastore_remote_recovery_test, partitioned_cursors_wait_for_the_completion_at_the_end) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();

    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [this] { return read_all_with_partitioned_cursors(2); });
    EXPECT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    // what is verified is that reading the snapshot to the end does not finish. It is not verified directly that
    // the reading is stopped in next() at the end (this source has no file that is read while it is being
    // transferred, so there is no other place to stop)
    EXPECT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));

    control_.release_pull(blob_file);

    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    std::map<std::string, std::string> const expected{{"key", "value"}};
    EXPECT_EQ(read.get(), expected);
    EXPECT_FALSE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
    // a cursor obtained after the completion does not wait
    EXPECT_EQ(read_all_with_cursor(), expected);
}

// After a cursor of a snapshot obtained by shared_snapshot() has returned all the entries, next() does not return
// either until the transfer of the BLOB files and the processing of the completion end
TEST_F(datastore_remote_recovery_test, cursor_of_a_shared_snapshot_waits_for_the_completion_at_the_end) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    std::shared_ptr<limestone::api::snapshot> const snapshot = datastore_->shared_snapshot();
    std::unique_ptr<limestone::api::cursor> const cursor = snapshot->get_cursor();

    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [&cursor] { return read_all(*cursor); });
    EXPECT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    // what is verified is that reading the snapshot to the end does not finish. It is not verified directly that
    // the reading is stopped in next() at the end (this source has no file that is read while it is being
    // transferred, so there is no other place to stop)
    EXPECT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);

    control_.release_pull(blob_file);

    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    std::map<std::string, std::string> const expected{{"key", "value"}};
    EXPECT_EQ(read.get(), expected);
    EXPECT_FALSE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the pull of a BLOB file fails, the cursor fails, after it has returned all the entries, with an exception
// that carries the content of the first failure
TEST_F(datastore_remote_recovery_test, cursor_fails_at_the_end_with_the_cause_if_a_pull_fails) {
    create_source();
    use_remote_recovery_mode();
    // hold the pull, and make it fail after ready() returns (if it failed during ready(), ready() would fail)
    control_.hold_pull(blob_file);
    control_.fail_pull(blob_file, "injected pull failure");
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));

    control_.release_pull(blob_file);

    try {
        std::map<std::string, std::string> const entries = read_all_with_cursor();
        FAIL() << "next() did not throw. entries = " << entries.size();
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected pull failure"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If shutdown() is called, a cursor waiting at the end for the completion of the transfer fails as a cancellation
// by a request to stop
TEST_F(datastore_remote_recovery_test, cursor_waiting_at_the_end_fails_if_shutdown_is_called_during_the_transfer) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));

    std::future<std::map<std::string, std::string>> read =
        std::async(std::launch::async, [this] { return read_all_with_cursor(); });
    // what is verified is that reading the snapshot to the end does not finish. It is not verified directly that
    // the reading is stopped in next() at the end (this source has no file that is read while it is being
    // transferred, so there is no other place to stop)
    EXPECT_EQ(read.wait_for(wait_check_time), std::future_status::timeout);

    datastore_->shutdown();

    ASSERT_EQ(read.wait_for(wait_limit), std::future_status::ready);
    try {
        read.get();
        FAIL() << "next() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// Even if the upper layer does not call wait_for_transfer_completion(), switch_epoch() neither returns nor
// advances the epoch until the transfer of the BLOB files and the processing of the completion end. A call after
// the completion does not wait
TEST_F(datastore_remote_recovery_test, switch_epoch_waits_for_the_completion) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    std::uint64_t const epoch_before = datastore_->epoch_id_switched();

    std::future<void> switched =
        std::async(std::launch::async, [this] { datastore_->switch_epoch(epoch_after_source); });
    EXPECT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    EXPECT_EQ(switched.wait_for(wait_check_time), std::future_status::timeout);
    EXPECT_EQ(datastore_->epoch_id_switched(), epoch_before);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));

    control_.release_pull(blob_file);

    ASSERT_EQ(switched.wait_for(wait_limit), std::future_status::ready);
    switched.get();
    EXPECT_EQ(datastore_->epoch_id_switched(), epoch_after_source);
    EXPECT_FALSE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
    datastore_->switch_epoch(epoch_after_source + 1);
    EXPECT_EQ(datastore_->epoch_id_switched(), epoch_after_source + 1);
}

// If the pull of a BLOB file fails, switch_epoch() fails with an exception that carries the content of the first
// failure, and does not advance the epoch
TEST_F(datastore_remote_recovery_test, switch_epoch_fails_with_the_cause_if_a_pull_fails) {
    create_source();
    use_remote_recovery_mode();
    // hold the pull, and make it fail after ready() returns (if it failed during ready(), ready() would fail)
    control_.hold_pull(blob_file);
    control_.fail_pull(blob_file, "injected pull failure");
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));
    std::uint64_t const epoch_before = datastore_->epoch_id_switched();

    control_.release_pull(blob_file);

    try {
        datastore_->switch_epoch(epoch_after_source);
        FAIL() << "switch_epoch() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected pull failure"), std::string::npos) << message;
    }
    EXPECT_EQ(datastore_->epoch_id_switched(), epoch_before);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If shutdown() is called, switch_epoch() waiting for the completion of the transfer fails as a cancellation by a
// request to stop. switch_epoch() after that fails in the same way
TEST_F(datastore_remote_recovery_test, switch_epoch_fails_if_shutdown_is_called_during_the_transfer) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();
    datastore_->ready();
    ASSERT_TRUE(control_.wait_for_pull_start(blob_file, wait_limit));

    std::future<void> switched =
        std::async(std::launch::async, [this] { datastore_->switch_epoch(epoch_after_source); });
    EXPECT_EQ(switched.wait_for(wait_check_time), std::future_status::timeout);

    datastore_->shutdown();

    ASSERT_EQ(switched.wait_for(wait_limit), std::future_status::ready);
    try {
        switched.get();
        FAIL() << "switch_epoch() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
    }
    try {
        datastore_->switch_epoch(epoch_after_source);
        FAIL() << "switch_epoch() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("cancelled by a stop request"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// switch_epoch() before ready() returns without waiting for the completion of the transfer (the processing of the
// completion starts after ready())
TEST_F(datastore_remote_recovery_test, switch_epoch_before_ready_does_not_wait) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_pull(blob_file);
    start_datastore();

    std::future<void> switched =
        std::async(std::launch::async, [this] { datastore_->switch_epoch(epoch_after_source); });
    std::future_status const status = switched.wait_for(wait_limit);
    std::uint64_t const epoch_switched = datastore_->epoch_id_switched();
    // end the wait, so that the test ends even if the call is waiting
    datastore_->shutdown();

    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(epoch_switched, epoch_after_source);
}

// After the completion, the log directory has only the files transferred from the source server, and the snapshot
// file and its locator file created on the server being started (the rotated WAL file that has been compacted is
// not transferred). The content of a transferred file is the same as that of the source server. Only the epoch
// file is the same as the one after a normal startup from the same source, because ready() appends the durable
// epoch to it. last_epoch() is also the same as that of the normal startup
TEST_F(datastore_remote_recovery_test, log_directory_after_the_completion_corresponds_to_the_source) {
    create_source_with(true, true);
    {
        std::ofstream blob{(source_dir() / blob_file).string(), std::ios::binary};
        blob << "blob";
    }
    limestone::api::epoch_id_type const last_epoch_of_normal_startup = start_a_copy_of_the_source_normally();
    use_remote_recovery_mode();
    start_datastore_with_blob_gc(false);
    datastore_->ready();

    datastore_->wait_for_transfer_completion();

    EXPECT_EQ(datastore_->last_epoch(), last_epoch_of_normal_startup);
    datastore_->shutdown();
    boost::filesystem::path const compacted_file = compacted_file_in_source();
    std::set<boost::filesystem::path> const transferred{
        manifest_file, catalog_file, boost::filesystem::path{catalog_file.string() + ".back"}, epoch_file, wal_file,
        compacted_file, locator_file_of(compacted_file), blob_file};
    std::set<boost::filesystem::path> expected = transferred;
    expected.insert(snapshot_file());
    expected.insert(locator_file_of(snapshot_file()));
    EXPECT_EQ(files_under(log_dir()), expected);
    for (boost::filesystem::path const& file : transferred) {
        boost::filesystem::path const& origin = (file == epoch_file) ? normal_dir() : source_dir();
        EXPECT_TRUE(read_file(log_dir() / file) == read_file(origin / file)) << file.string();
    }
}

// The snapshot file and its locator file that the remote recovery creates are identical, byte for byte, to those
// that a normal startup from the same source creates. It is checked in the four cases of whether the source has
// WAL files and whether it has a compacted WAL file
TEST_F(datastore_remote_recovery_test, snapshot_file_matches_a_normal_startup_with_wal_files_only) {
    create_source_with(false, true);
    expect_the_same_snapshot_file_as_a_normal_startup();
}

TEST_F(datastore_remote_recovery_test, snapshot_file_matches_a_normal_startup_with_no_wal_file_and_no_compacted_file) {
    create_source_with(false, false);
    expect_the_same_snapshot_file_as_a_normal_startup();
}

TEST_F(datastore_remote_recovery_test, snapshot_file_matches_a_normal_startup_with_a_compacted_file_only) {
    create_source_with(true, false);
    expect_the_same_snapshot_file_as_a_normal_startup();
}

TEST_F(datastore_remote_recovery_test, snapshot_file_matches_a_normal_startup_with_wal_files_and_a_compacted_file) {
    create_source_with(true, true);
    expect_the_same_snapshot_file_as_a_normal_startup();
}

// A normal startup in the same log directory after a failed remote recovery fails because of the marker file
TEST_F(datastore_remote_recovery_test, normal_startup_after_a_failed_remote_recovery_fails) {
    ASSERT_NO_FATAL_FAILURE(fail_a_remote_recovery());
    use_normal_mode();

    try {
        start_datastore();
        FAIL() << "the constructor did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("has not completed (marker file:"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// The remote recovery into the same log directory after a failed remote recovery also fails because of the marker
// file (the check of the marker file comes before the check that the directory is empty). Nothing is pulled
TEST_F(datastore_remote_recovery_test, remote_recovery_after_a_failed_remote_recovery_fails) {
    ASSERT_NO_FATAL_FAILURE(fail_a_remote_recovery());
    std::size_t const pulls_before = control_.completed_pulls().size();

    try {
        start_datastore();
        FAIL() << "the constructor did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("has not completed (marker file:"), std::string::npos) << message;
    }
    EXPECT_EQ(control_.completed_pulls().size(), pulls_before);
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// A failure of the listing of the files directly under the log directory is a failure of the startup. Nothing is
// pulled. The marker file remains
TEST_F(datastore_remote_recovery_test, fails_if_the_listing_of_the_log_directory_fails) {
    create_source();
    use_remote_recovery_mode();
    control_.fail_list_files(".", "injected listing failure");

    try {
        start_datastore();
        FAIL() << "the constructor did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected listing failure"), std::string::npos) << message;
    }
    EXPECT_TRUE(control_.completed_pulls().empty());
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// A failure of the listing of the blob directory cancels the transfer. If it occurs while ready() is waiting for a
// WAL file, ready() fails with an exception that carries the content of the first failure. The marker file remains
TEST_F(datastore_remote_recovery_test, ready_fails_if_the_listing_of_the_blob_directory_fails) {
    create_source();
    use_remote_recovery_mode();
    // hold the pull of the WAL file. ready() cannot end before the cancellation by the failure of the listing
    control_.hold_pull(wal_file);
    control_.fail_list_files("blob", "injected listing failure");
    start_datastore();

    try {
        datastore_->ready();
        FAIL() << "ready() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected listing failure"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// If the listing of the blob directory fails after ready() returns, wait_for_transfer_completion() fails with an
// exception that carries the content of the first failure. The marker file remains
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_fails_if_the_listing_of_the_blob_directory_fails) {
    create_source();
    use_remote_recovery_mode();
    control_.hold_list_files("blob");
    control_.fail_list_files("blob", "injected listing failure");
    start_datastore();
    // ready() does not wait for the listing of the blob directory
    datastore_->ready();

    control_.release_list_files("blob");

    try {
        datastore_->wait_for_transfer_completion();
        FAIL() << "wait_for_transfer_completion() did not throw";
    } catch (limestone_exception const& e) {
        std::string const message = e.what();
        EXPECT_NE(message.find("injected listing failure"), std::string::npos) << message;
    }
    EXPECT_TRUE(boost::filesystem::exists(remote_recovery_marker::path_in(log_dir())));
}

// wait_for_transfer_completion() before ready() writes a FATAL log and aborts
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_before_ready_aborts) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    create_source();
    use_remote_recovery_mode();

    // create the datastore only in the child process. If it were created in the parent process, SetUp() of the
    // child process would remove the same directory while the background threads of the transfer are running
    EXPECT_DEATH(
        {
            start_datastore();
            datastore_->wait_for_transfer_completion();
        },
        "wait_for_transfer_completion\\(\\) is called before ready\\(\\)");
}

#endif // LIMESTONE_ENABLE_RDMA

// In a normal startup, wait_for_transfer_completion() returns without doing anything, both before and after
// ready()
TEST_F(datastore_remote_recovery_test, wait_for_transfer_completion_does_nothing_in_a_normal_startup) {
    start_datastore();
    datastore_->wait_for_transfer_completion();

    datastore_->ready();
    datastore_->wait_for_transfer_completion();

    EXPECT_EQ(datastore_->get_impl()->get_remote_recovery(), nullptr);
}

// A normal startup removes the list file of the BLOB files that the previous remote recovery left
TEST_F(datastore_remote_recovery_test, normal_startup_removes_the_stale_blob_list_file) {
    boost::filesystem::path const list_file =
        log_dir() / "blob" / std::string(remote_recovery::blob_list_file_name);
    { limestone::api::datastore_test first{configuration_of(log_dir())}; }
    { std::ofstream stale{list_file.string()}; }
    ASSERT_TRUE(boost::filesystem::exists(list_file));

    start_datastore();

    EXPECT_FALSE(boost::filesystem::exists(list_file));
    EXPECT_EQ(datastore_->get_impl()->get_remote_recovery(), nullptr);
}

} // namespace limestone::testing
