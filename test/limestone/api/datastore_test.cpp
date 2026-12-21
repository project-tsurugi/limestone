/*
 * Copyright 2022-2026 Project Tsurugi.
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
#include <functional>
#include <filesystem>
#include <fstream>
#include <sstream>

#include <unistd.h>
#include <stdlib.h>
#include <xmmintrin.h>
#include "test_root.h"
#include "internal.h"
#include "datastore_impl.h"
#include "manifest.h"
#include "remote_recovery/remote_recovery_marker.h"
#include "test_log_transfer_environment.h"
#include "limestone_exception_helper.h"
#include "limestone/log/testdata.h"
#include <limestone/api/limestone_exception.h>

#ifdef ENABLE_ALTIMETER
#include <altimeter/configuration.h>
#include <altimeter/event/constants.h>
#include <altimeter/logger.h>
#endif

namespace limestone::testing {

constexpr const char* data_location = "/tmp/datastore_test/data_location";
constexpr const char* parent_directory = "/tmp/datastore_test";

class datastore_test : public ::testing::Test {
public:
    // The copy of the values of the environment variables given to the datastore (instead of setenv)
    limestone::testing::test_log_transfer_environment log_transfer_environment_{};

    static inline std::atomic<std::size_t> durable_epoch_{0};

    virtual void SetUp() {
        // initialize
        set_durable_epoch(0);
    }

    virtual void TearDown() {
        datastore_ = nullptr;
        limestone::testing::enable_exception_throwing = false;  // in case a test left it set
        if (system("rm -rf /tmp/datastore_test") != 0) {
            std::cerr << "cannot remove directory" << std::endl;
        }
    }

    static std::size_t get_durable_epoch() {
         return durable_epoch_.load(std::memory_order_acquire);
    }

    static void set_durable_epoch(std::size_t n) {
        durable_epoch_.store(n, std::memory_order_release);
    }

protected:
    std::unique_ptr<limestone::api::datastore_test> datastore_{};

    void verify_datastore_initialization(const boost::filesystem::path& data_location_path) {
        std::set<boost::filesystem::path> actual_files;
        actual_files.insert(data_location_path / "compaction_catalog");
        actual_files.insert(data_location_path / "epoch");
        actual_files.insert(data_location_path / "limestone-manifest.json");

        for (const auto& file : actual_files) {
            EXPECT_TRUE(boost::filesystem::exists(file)) << "Expected file not found: " << file.filename();
        }

        // Verify the content of limestone-manifest.json
        boost::filesystem::path manifest_path = data_location_path / "limestone-manifest.json";
        std::ifstream manifest_file(manifest_path.string());
        ASSERT_TRUE(manifest_file.is_open()) << "Unable to open limestone-manifest.json";

        std::stringstream buffer;
        buffer << manifest_file.rdbuf();
        std::string manifest_content = buffer.str();

        std::string expected_content = R"({
    "format_version": "1.0",
    "persistent_format_version": 2
})";

        EXPECT_EQ(manifest_content, expected_content) << "limestone-manifest.json content does not match expected content";

        // Verify that no unexpected files were created
        for (const auto& entry : boost::filesystem::directory_iterator(data_location_path)) {
            EXPECT_TRUE(actual_files.find(entry.path()) != actual_files.end()) << "Unexpected file found: " << entry.path().filename();
        }

        std::set<boost::filesystem::path> files = datastore_->files();
        EXPECT_EQ(files.size(), 3);
        for (const auto& file : files) {
            EXPECT_TRUE(boost::filesystem::exists(file)) << "Expected file not found: " << file.filename();
            std::cerr << "file: " << file << std::endl;
        }
    }
};

#ifdef ENABLE_ALTIMETER
namespace {
class altimeter_test_logger {
public:
    explicit altimeter_test_logger(std::string const& directory) : directory_(directory) {
        altimeter::configuration event_log_cfg;
        event_log_cfg.category(altimeter::event::category);
        event_log_cfg.output(true);
        event_log_cfg.directory(directory_);
        event_log_cfg.level(altimeter::event::level::log_data_store);
        event_log_cfg.file_number(1);
        event_log_cfg.sync(true);
        event_log_cfg.buffer_size(0);
        event_log_cfg.flush_interval(0);
        event_log_cfg.flush_file_size(0);
        event_log_cfg.max_file_size(1024 * 1024);
        configs_.push_back(std::move(event_log_cfg));
        altimeter::logger::start(configs_);
    }

    ~altimeter_test_logger() { altimeter::logger::shutdown(); }

private:
    std::string directory_;
    std::vector<altimeter::configuration> configs_{};
};

[[nodiscard]] std::string read_event_log_contents(std::string const& directory) {
    namespace fs = std::filesystem;
    if (!fs::exists(directory)) {
        return {};
    }
    std::string contents;
    for (const auto& entry : fs::directory_iterator(directory)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        const auto filename = entry.path().filename().string();
        if (filename.rfind("event_", 0) != 0 || entry.path().extension() != ".log") {
            continue;
        }
        std::ifstream file(entry.path());
        if (!file.is_open()) {
            continue;
        }
        std::stringstream buffer;
        buffer << file.rdbuf();
        contents += buffer.str();
    }
    return contents;
}
} // namespace
#endif

TEST_F(datastore_test, add_persistent_callback_test) { // NOLINT
    FLAGS_stderrthreshold = 0;

    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);

    datastore_ = std::make_unique<limestone::api::datastore_test>(conf);

    // register persistent callback
    datastore_->add_persistent_callback(set_durable_epoch);

    // epoch 1
    datastore_->switch_epoch(1);

    // ready
    datastore_->ready();

    // epoch 2
    datastore_->switch_epoch(2);

    for (;;) {
        if (get_durable_epoch() >= 1) {
            break;
        }
        _mm_pause();
#if 1
        // todo remove this block. now, infinite loop at this.
        LOG(INFO);
        sleep(1);
#endif
    }

    // epoch 3
    datastore_->switch_epoch(3);

    for (;;) {
        if (get_durable_epoch() >= 2) {
            break;
        }
        _mm_pause();
    }

}

TEST_F(datastore_test, remove_persistent_callback_test) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);

    datastore_ = std::make_unique<limestone::api::datastore_test>(conf);

    datastore_->add_persistent_callback(set_durable_epoch);

    datastore_->switch_epoch(1);
    datastore_->ready();

    datastore_->switch_epoch(2);
    EXPECT_EQ(1U, get_durable_epoch());

    datastore_->switch_epoch(3);
    EXPECT_EQ(2U, get_durable_epoch());

    datastore_->remove_persistent_callback();
    auto previous_epoch = get_durable_epoch();

    datastore_->switch_epoch(previous_epoch + 1);
    // NOTE: add_persistent_callback_test polls because the API contract does not guarantee
    // switch_epoch() completes after invoking the callback. In this test we must ensure the
    // callback is not invoked after remove_persistent_callback(), which is difficult to prove
    // under an asynchronous implementation. Therefore, the expectations below intentionally rely
    // on the current implementation (and test setup) where switch_epoch() synchronously runs the
    // callback before returning. If that behavior changes, this test will stop being valid.
    EXPECT_EQ(previous_epoch, get_durable_epoch());
}

// constructing with recover_max_parallelism (the number of threads of the sort) below 1 is initialization_failure;
// 1 is accepted
TEST_F(datastore_test, rejects_recover_max_parallelism_below_one) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }
    for (const int threads : {0, -1}) {
        limestone::api::configuration conf{};
        conf.set_data_location(data_location);
        conf.set_recover_max_parallelism(threads);
        try {
            auto ds = std::make_unique<limestone::api::datastore_test>(conf);
            FAIL() << "no exception for recover_max_parallelism " << threads;
        } catch (const limestone_exception& e) {
            EXPECT_EQ(e.type(), exception_type::initialization_failure);
            EXPECT_NE(std::string(e.what()).find("recover_max_parallelism must be at least 1"), std::string::npos)
                << e.what();
        }
    }
    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_recover_max_parallelism(1);
    auto ds = std::make_unique<limestone::api::datastore_test>(conf);
    ds->ready();
    ds->shutdown();
}

// the checks of the settings of the sort: the arena is 1 to 4096 MiB, the merge fan-in is at least 2, and the work
// dir is an existing directory. A violation is initialization_failure; the boundary values are accepted
TEST_F(datastore_test, rejects_invalid_sort_settings) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }
    struct invalid_case {
        std::function<void(limestone::api::configuration&)> apply;
        const char* message;
    };
    const std::vector<invalid_case> cases{
        {[](auto& c) { c.set_sort_arena_size_mb(0); }, "sort_arena_size_mb must be between 1 and 4096: 0"},
        {[](auto& c) { c.set_sort_arena_size_mb(4097); }, "sort_arena_size_mb must be between 1 and 4096: 4097"},
        {[](auto& c) { c.set_sort_merge_fanin(1); }, "sort_merge_fanin must be at least 2: 1"},
        {[](auto& c) { c.set_sort_work_dir("/tmp/datastore_test/missing"); },
         "sort_work_dir is not an existing directory: /tmp/datastore_test/missing"},
    };
    for (const auto& c : cases) {
        limestone::api::configuration conf{};
        conf.set_data_location(data_location);
        c.apply(conf);
        try {
            auto ds = std::make_unique<limestone::api::datastore_test>(conf);
            FAIL() << "no exception: " << c.message;
        } catch (const limestone_exception& e) {
            EXPECT_EQ(e.type(), exception_type::initialization_failure);
            EXPECT_NE(std::string(e.what()).find(c.message), std::string::npos) << e.what();
        }
    }
    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_sort_arena_size_mb(1);
    conf.set_sort_merge_fanin(2);
    conf.set_sort_work_dir(parent_directory);
    auto ds = std::make_unique<limestone::api::datastore_test>(conf);
    ds->ready();
    ds->shutdown();
}

// the work dir given is used by the sort at startup: with a directory that cannot be written, sorting cannot be
// created under it and the startup fails
TEST_F(datastore_test, sort_work_dir_is_used_by_the_sort) { // NOLINT
    if (geteuid() == 0) { GTEST_SKIP() << "skip when run by root"; }
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location /tmp/datastore_test/readonly") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }
    boost::filesystem::permissions("/tmp/datastore_test/readonly",
                                   boost::filesystem::owner_read | boost::filesystem::owner_exe);
    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_sort_work_dir("/tmp/datastore_test/readonly");
    auto ds = std::make_unique<limestone::api::datastore_test>(conf);
    ASSERT_DEATH(ds->ready(), "cannot create sorting directory: /tmp/datastore_test/readonly/sorting-");
    boost::filesystem::permissions("/tmp/datastore_test/readonly", boost::filesystem::owner_all);
}

// a corrupted WAL at startup (a truncated entry in a durable snippet) fails ready() with "dblogdir is corrupted"
TEST_F(datastore_test, corrupted_wal_at_startup_is_reported_as_corrupted) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }
    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    auto ds = std::make_unique<limestone::api::datastore_test>(conf);
    // the durable epoch is 0x101 so that the snippet of epoch 0x101 holding the truncated entry is durable (an error
    // to report, not a nondurable snippet to invalidate)
    {
        std::ofstream epoch(std::string(data_location) + "/epoch", std::ios::binary | std::ios::trunc);
        epoch << "\x04\x01\x01\x00\x00\x00\x00\x00\x00"sv;
    }
    {
        std::ofstream pwal(std::string(data_location) + "/pwal_0000", std::ios::binary);
        pwal << data_truncated_normal_entry;
    }
    limestone::testing::enable_exception_throwing = true;  // ready() rethrows instead of aborting
    try {
        ds->ready();
        FAIL() << "no exception";
    } catch (const limestone_exception& e) {
        EXPECT_NE(std::string(e.what()).find("dblogdir is corrupted"), std::string::npos) << e.what();
    }
    limestone::testing::enable_exception_throwing = false;
}

// When the manifest file cannot be opened (for a reason other than another process using it), the startup fails
// with the reason.
TEST_F(datastore_test, fails_with_the_reason_when_the_manifest_cannot_be_opened) { // NOLINT
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root can open a file without the permission";
    }
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }
    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    {
        auto ds = std::make_unique<limestone::api::datastore_test>(conf);
        ds->ready();
        ds->shutdown();
    }
    std::filesystem::path const manifest_path =
        std::filesystem::path{data_location} / std::string{limestone::internal::manifest::file_name};
    std::filesystem::permissions(manifest_path, std::filesystem::perms::none);

    ASSERT_DEATH({
            auto ds = std::make_unique<limestone::api::datastore_test>(conf);
    }, "failed to acquire lock for manifest in directory: /tmp/datastore_test/data_location: Permission denied");

    std::filesystem::permissions(manifest_path, std::filesystem::perms::owner_all);
}

// The constructor aborts on a log directory with the marker file. The message contains the path of the marker file.
// The content of the log directory is not changed (it is not initialized either).
TEST_F(datastore_test, fails_to_start_when_the_remote_recovery_marker_file_exists) { // NOLINT
    boost::filesystem::remove_all("/tmp/datastore_test");
    boost::filesystem::create_directories(data_location);
    limestone::internal::real_file_operations file_ops;
    limestone::internal::remote_recovery_marker::create(data_location, file_ops);

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);

    ASSERT_DEATH({
            auto ds = std::make_unique<limestone::api::datastore_test>(conf);
    }, "has not completed \\(marker file: /tmp/datastore_test/data_location/remote_recovery_in_progress\\)");

    int file_count = 0;
    for (const boost::filesystem::path& p : boost::filesystem::directory_iterator(data_location)) {
        EXPECT_EQ(p.filename().string(), "remote_recovery_in_progress");
        file_count++;
    }
    EXPECT_EQ(file_count, 1);
}

TEST_F(datastore_test, prevent_double_start_test) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);

    auto ds1 = std::make_unique<limestone::api::datastore_test>(conf);
    ds1->ready();
    ds1->wait_for_blob_file_garbace_collector();

    // another process is using the log directory
    ASSERT_DEATH({
            auto ds2 = std::make_unique<limestone::api::datastore_test>(conf);
    }, "another process is using the log directory: /tmp/datastore_test/data_location.");

    // Ather datastore is created after the first one is destroyed
    ds1->shutdown();
    auto ds3 = std::make_unique<limestone::api::datastore_test>(conf);
    ds3->ready();
    ds3->shutdown();
}

TEST_F(datastore_test, datastore_impl_identity_fields_are_set) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_instance_id("instance-001");
    conf.set_db_name("db-alpha");

    datastore_ = std::make_unique<limestone::api::datastore_test>(conf);
    auto* impl = datastore_->get_impl();

    ASSERT_NE(impl, nullptr);
    EXPECT_EQ(impl->instance_id(), "instance-001");
    EXPECT_EQ(impl->db_name(), "db-alpha");
    EXPECT_EQ(impl->pid(), ::getpid());
}

#ifdef ENABLE_ALTIMETER
TEST_F(datastore_test, altimeter_wal_stored_log_written) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location /tmp/datastore_test/altimeter_log") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_instance_id("instance-001");
    conf.set_db_name("db-alpha");

    std::string contents;
    {
        altimeter_test_logger logger("/tmp/datastore_test/altimeter_log");
        datastore_ = std::make_unique<limestone::api::datastore_test>(conf);
        datastore_->persist_and_propagate_epoch_id(42);
    }
    contents = read_event_log_contents("/tmp/datastore_test/altimeter_log");

    EXPECT_NE(contents.find("type:wal_stored"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:42"), std::string::npos);
    EXPECT_NE(contents.find("result:1"), std::string::npos);
    EXPECT_NE(contents.find("instance_id:instance-001"), std::string::npos);
    EXPECT_NE(contents.find("dbname:db-alpha"), std::string::npos);
}

TEST_F(datastore_test, altimeter_wal_stored_log_failure_written) { // NOLINT
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location /tmp/datastore_test/altimeter_log") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_instance_id("instance-001");
    conf.set_db_name("db-alpha");

    std::string contents;
    {
        altimeter_test_logger logger("/tmp/datastore_test/altimeter_log");
        datastore_ = std::make_unique<limestone::api::datastore_test>(conf);
        if (system("rm -rf /tmp/datastore_test/data_location") != 0) {
            std::cerr << "cannot remove data_location directory" << std::endl;
        }
        EXPECT_THROW(datastore_->persist_and_propagate_epoch_id(42), limestone::api::limestone_io_exception);
    }
    contents = read_event_log_contents("/tmp/datastore_test/altimeter_log");

    EXPECT_NE(contents.find("type:wal_stored"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:42"), std::string::npos);
    EXPECT_NE(contents.find("result:2"), std::string::npos);
    EXPECT_NE(contents.find("instance_id:instance-001"), std::string::npos);
    EXPECT_NE(contents.find("dbname:db-alpha"), std::string::npos);
}

TEST_F(datastore_test, altimeter_wal_shipped_log_written) { // NOLINT
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://127.0.0.1:12345";
    if (system("rm -rf /tmp/datastore_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_test/data_location /tmp/datastore_test/altimeter_log") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    limestone::api::configuration conf{};
    conf.set_data_location(data_location);
    conf.set_instance_id("instance-001");
    conf.set_db_name("db-alpha");

    std::string contents;
    {
        altimeter_test_logger logger("/tmp/datastore_test/altimeter_log");
        datastore_ = std::make_unique<limestone::api::datastore_test>(conf);
        auto* impl = datastore_->get_impl();
        ASSERT_NE(impl, nullptr);

        // No connection with the replica is created. The sending is replaced with a function for the test, so only
        // the state where the replica exists is made
        impl->set_replica_exists_for_test();
        impl->set_group_commit_sender_for_tests([](uint64_t) { return false; });
        EXPECT_FALSE(impl->propagate_group_commit(100));

        impl->set_group_commit_sender_for_tests([](uint64_t) { return true; });
        EXPECT_TRUE(impl->propagate_group_commit(101));
    }
    contents = read_event_log_contents("/tmp/datastore_test/altimeter_log");

    EXPECT_NE(contents.find("type:wal_shipped"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:100"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:101"), std::string::npos);
    EXPECT_NE(contents.find("result:1"), std::string::npos);
    EXPECT_NE(contents.find("result:2"), std::string::npos);

}
#endif

}  // namespace limestone::testing
