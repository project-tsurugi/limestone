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
#include <gtest/gtest.h>
#include <limestone/datastore_impl.h>
#include "test_log_transfer_environment.h"
#include <limestone/manifest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>

#ifdef ENABLE_ALTIMETER
#include <altimeter/configuration.h>
#include <altimeter/event/constants.h>
#include <altimeter/logger.h>
#endif

namespace limestone::api {

class datastore_impl_test : public ::testing::Test {
protected:
    // The copy of the values of the environment variables given to the datastore (instead of setenv)
    limestone::testing::test_log_transfer_environment log_transfer_environment_{};

    datastore_impl_test() = default;
    ~datastore_impl_test() override = default;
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

TEST_F(datastore_impl_test, migration_info_getter_setter) {
    datastore_impl datastore;
    
    // Initially, migration_info should not have a value
    EXPECT_FALSE(datastore.get_migration_info().has_value());
    
    // Create a migration_info object and set it
    limestone::internal::manifest::migration_info info(5, 6);
    datastore.set_migration_info(info);
    
    // Verify that the migration_info is now set
    EXPECT_TRUE(datastore.get_migration_info().has_value());
    
    // Verify the values are correct
    auto& stored_info = datastore.get_migration_info().value();
    EXPECT_EQ(stored_info.get_old_version(), 5);
    EXPECT_EQ(stored_info.get_new_version(), 6);
    EXPECT_TRUE(stored_info.requires_rotation());
}

TEST_F(datastore_impl_test, migration_info_no_rotation_required) {
    datastore_impl datastore;
    
    // Create a migration_info that doesn't require rotation
    limestone::internal::manifest::migration_info info(6, 7);
    datastore.set_migration_info(info);
    
    // Verify the migration_info is set correctly
    EXPECT_TRUE(datastore.get_migration_info().has_value());
    auto& stored_info = datastore.get_migration_info().value();
    EXPECT_EQ(stored_info.get_old_version(), 6);
    EXPECT_EQ(stored_info.get_new_version(), 7);
    EXPECT_FALSE(stored_info.requires_rotation());
}

TEST_F(datastore_impl_test, migration_info_multiple_sets) {
    datastore_impl datastore;
    
    // Set first migration_info
    limestone::internal::manifest::migration_info info1(3, 4);
    datastore.set_migration_info(info1);
    
    EXPECT_TRUE(datastore.get_migration_info().has_value());
    EXPECT_EQ(datastore.get_migration_info().value().get_old_version(), 3);
    EXPECT_EQ(datastore.get_migration_info().value().get_new_version(), 4);
    
    // Overwrite with second migration_info
    limestone::internal::manifest::migration_info info2(7, 8);
    datastore.set_migration_info(info2);
    
    EXPECT_TRUE(datastore.get_migration_info().has_value());
    EXPECT_EQ(datastore.get_migration_info().value().get_old_version(), 7);
    EXPECT_EQ(datastore.get_migration_info().value().get_new_version(), 8);
}

TEST_F(datastore_impl_test, generate_reference_tag_deterministic_and_unique) {
    datastore_impl datastore;

    blob_id_type const blob_id1 = 100;
    blob_id_type const blob_id2 = 200;
    std::uint64_t const txid1 = 1000;
    std::uint64_t const txid2 = 2000;

    auto const tag1a = datastore.generate_reference_tag(blob_id1, txid1);
    auto const tag1b = datastore.generate_reference_tag(blob_id1, txid1);
    EXPECT_EQ(tag1a, tag1b);

    auto const tag2 = datastore.generate_reference_tag(blob_id2, txid1);
    EXPECT_NE(tag1a, tag2);

    auto const tag3 = datastore.generate_reference_tag(blob_id1, txid2);
    EXPECT_NE(tag1a, tag3);
}

TEST_F(datastore_impl_test, propagate_group_commit_uses_sender_and_master_flag) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://127.0.0.1:12345";

    datastore_impl datastore;

    // No connection with the replica is created. The sending is replaced with a function for the test, so only
    // the state where the replica exists is made
    datastore.set_replica_exists_for_test();
    datastore.set_group_commit_sender_for_tests([](uint64_t) { return false; });
    EXPECT_FALSE(datastore.propagate_group_commit(1));

    datastore.set_group_commit_sender_for_tests([](uint64_t) { return true; });
    EXPECT_TRUE(datastore.propagate_group_commit(2));

    datastore.set_replica_role();
    EXPECT_FALSE(datastore.propagate_group_commit(3));

}

#ifdef ENABLE_ALTIMETER
TEST_F(datastore_impl_test, altimeter_wal_shipped_log_written) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://127.0.0.1:12345";
    if (system("rm -rf /tmp/datastore_impl_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_impl_test/altimeter_log") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    std::string contents;
    {
        altimeter_test_logger logger("/tmp/datastore_impl_test/altimeter_log");
        datastore_impl datastore;
        datastore.set_instance_id("instance-001");
        datastore.set_db_name("db-alpha");
        datastore.set_pid(::getpid());

        // No connection with the replica is created. The sending is replaced with a function for the test, so only
        // the state where the replica exists is made
        datastore.set_replica_exists_for_test();
        datastore.set_group_commit_sender_for_tests([](uint64_t) { return false; });
        EXPECT_FALSE(datastore.propagate_group_commit(100));

        datastore.set_group_commit_sender_for_tests([](uint64_t) { return true; });
        EXPECT_TRUE(datastore.propagate_group_commit(101));
    }
    contents = read_event_log_contents("/tmp/datastore_impl_test/altimeter_log");

    EXPECT_NE(contents.find("type:wal_shipped"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:100"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:101"), std::string::npos);
    EXPECT_NE(contents.find("result:1"), std::string::npos);
    EXPECT_NE(contents.find("result:2"), std::string::npos);

}

TEST_F(datastore_impl_test, altimeter_wal_shipped_log_failure_written) {
    log_transfer_environment_.log_transfer_mode = "replication-tcp";
    log_transfer_environment_.tcp_endpoint = "tcp://127.0.0.1:12345";
    if (system("rm -rf /tmp/datastore_impl_test") != 0) {
        std::cerr << "cannot remove directory" << std::endl;
    }
    if (system("mkdir -p /tmp/datastore_impl_test/altimeter_log") != 0) {
        std::cerr << "cannot make directory" << std::endl;
    }

    std::string contents;
    {
        altimeter_test_logger logger("/tmp/datastore_impl_test/altimeter_log");
        datastore_impl datastore;
        datastore.set_instance_id("instance-001");
        datastore.set_db_name("db-alpha");
        datastore.set_pid(::getpid());

        // No connection with the replica is created. The sending is replaced with a function for the test, so only
        // the state where the replica exists is made
        datastore.set_replica_exists_for_test();
        datastore.set_group_commit_sender_for_tests([](uint64_t) { return false; });
        EXPECT_FALSE(datastore.propagate_group_commit(200));
    }
    contents = read_event_log_contents("/tmp/datastore_impl_test/altimeter_log");

    EXPECT_NE(contents.find("type:wal_shipped"), std::string::npos);
    EXPECT_NE(contents.find("wal_version:200"), std::string::npos);
    EXPECT_NE(contents.find("result:2"), std::string::npos);

}
#endif
#ifdef LIMESTONE_ENABLE_RDMA
TEST_F(datastore_impl_test, shutdown_rdma_sender_without_initialize_is_noop) {
    datastore_impl datastore;

    EXPECT_EQ(datastore.get_rdma_sender(), nullptr);
    EXPECT_TRUE(datastore.shutdown_rdma_sender());
    EXPECT_EQ(datastore.get_rdma_sender(), nullptr);
}
#endif // LIMESTONE_ENABLE_RDMA

} // namespace limestone::api
