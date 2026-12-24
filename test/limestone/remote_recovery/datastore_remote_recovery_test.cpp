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

#include <chrono>
#include <cstddef>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <set>
#include <string>

#include <boost/filesystem.hpp>

#include <gtest/gtest.h>

#include <limestone/api/configuration.h>
#include <limestone/api/datastore.h>
#include <limestone/api/limestone_exception.h>
#include <limestone/api/log_channel.h>

#include <datastore_impl.h>
#include <internal.h>
#include <limestone_exception_helper.h>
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
        limestone::testing::enable_exception_throwing = false;
        boost::filesystem::remove_all(base_location);
    }

    static boost::filesystem::path source_dir() {
        return boost::filesystem::path{base_location} / "source";
    }

    static boost::filesystem::path log_dir() {
        return boost::filesystem::path{base_location} / "log";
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

    // Sets the mode that starts with the remote recovery
    void use_remote_recovery_mode() {
        log_transfer_environment_.log_transfer_mode = "remote-recovery-rdma";
        log_transfer_environment_.rdma_handshake_socket = "/tmp/hs.sock";
        log_transfer_environment_.rdma_service_id = "100";
    }

    void start_datastore() {
        datastore_ = std::make_unique<limestone::api::datastore_test>(configuration_of(log_dir()));
    }

    [[nodiscard]] remote_recovery& recovery() const {
        return *datastore_->get_impl()->get_remote_recovery();
    }

    static std::string read_file(boost::filesystem::path const& path) {
        std::ifstream in{path.string(), std::ios::binary};
        return std::string{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
    }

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
}

// A failure of the pull of a control file is a failure of the startup
TEST_F(datastore_remote_recovery_test, fails_if_the_pull_of_a_control_file_fails) {
    create_source();
    use_remote_recovery_mode();
    control_.fail_pull(catalog_file, "injected pull failure");

    EXPECT_THROW(start_datastore(), limestone_exception);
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
}

// If the source server has no epoch file but only rotated epoch files, an epoch file with the durable epoch read
// from them is created
TEST_F(datastore_remote_recovery_test, creates_the_epoch_file_from_the_rotated_epoch_files) {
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

#endif // LIMESTONE_ENABLE_RDMA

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
