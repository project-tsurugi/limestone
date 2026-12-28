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
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <boost/filesystem.hpp>

#include <gtest/gtest.h>

#include <compaction_catalog.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/transfer_target.h>

namespace limestone::testing {

using limestone::internal::check_free_space;
using limestone::internal::compacted_file_info;
using limestone::internal::compaction_catalog;
using limestone::internal::control_file_selection;
using limestone::internal::determine_transfer_targets;
using limestone::internal::free_space_check_result;
using limestone::internal::remote_file_entry;
using limestone::internal::select_control_files;
using limestone::internal::transfer_targets;

namespace {

constexpr const char* test_location = "/tmp/transfer_target_test";

// makes the list of the paths from the list of the entries (keeps the order)
std::vector<std::string> names_of(std::vector<remote_file_entry> const& entries) {
    std::vector<std::string> names{};
    for (remote_file_entry const& entry : entries) {
        names.emplace_back(entry.path.string());
    }
    return names;
}

} // namespace

class transfer_target_test : public ::testing::Test {
public:
    void SetUp() override {
        boost::filesystem::remove_all(test_location);
        boost::filesystem::create_directories(test_location);
    }

    void TearDown() override {
        boost::filesystem::remove_all(test_location);
    }

protected:
    // makes a catalog with the given registrations
    static compaction_catalog make_catalog(std::set<compacted_file_info> const& compacted_files,
                                           std::optional<std::string> const& carry_file,
                                           std::set<std::string> const& detached_pwals) {
        compaction_catalog catalog{boost::filesystem::path{test_location}};
        catalog.update_catalog_file(100, 0, 3, compacted_files, carry_file, detached_pwals);
        return catalog;
    }
};

// The control files are selected in the order of the listing, including the backups and the rotated epoch files.
// The other files such as the WAL files, and the temporary file of the epoch file, are not selected.
TEST_F(transfer_target_test, select_control_files_picks_the_control_files_in_the_listing) {
    std::vector<remote_file_entry> const entries{
        {"pwal_0000", 10},
        {"limestone-manifest.json", 1},
        {"limestone-manifest.json.back", 2},
        {"compaction_catalog", 3},
        {"compaction_catalog.back", 4},
        {".epoch.tmp", 5},
        {"epoch", 6},
        {"epoch.00000000000001.5", 7},
        {"pwal_0000.compacted.3", 20},
    };

    control_file_selection const selection = select_control_files(entries);

    ASSERT_TRUE(selection.ok) << selection.error_message;
    EXPECT_EQ(names_of(selection.control_files),
              (std::vector<std::string>{"limestone-manifest.json", "limestone-manifest.json.back", "compaction_catalog",
                                        "compaction_catalog.back", "epoch", "epoch.00000000000001.5"}));
    EXPECT_EQ(selection.control_files.at(4).size, 6U);
}

// The backups and the rotated epoch files are not selected if they are not in the listing.
TEST_F(transfer_target_test, select_control_files_picks_only_the_files_in_the_listing) {
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json", 1}, {"compaction_catalog", 3}, {"epoch", 6}};

    control_file_selection const selection = select_control_files(entries);

    ASSERT_TRUE(selection.ok) << selection.error_message;
    EXPECT_EQ(names_of(selection.control_files),
              (std::vector<std::string>{"limestone-manifest.json", "compaction_catalog", "epoch"}));
}

// Without the epoch file, the selection succeeds if a rotated epoch file is in the listing.
TEST_F(transfer_target_test, select_control_files_accepts_a_rotated_epoch_file_without_the_epoch_file) {
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json", 1}, {"compaction_catalog", 3}, {"epoch.00000000000001.5", 7}};

    control_file_selection const selection = select_control_files(entries);

    ASSERT_TRUE(selection.ok) << selection.error_message;
    EXPECT_EQ(names_of(selection.control_files),
              (std::vector<std::string>{"limestone-manifest.json", "compaction_catalog", "epoch.00000000000001.5"}));
}

// Without the catalog, the selection succeeds if the backup of the catalog is in the listing.
TEST_F(transfer_target_test, select_control_files_accepts_the_catalog_backup_without_the_catalog) {
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json", 1}, {"compaction_catalog.back", 4}, {"epoch", 6}};

    control_file_selection const selection = select_control_files(entries);

    ASSERT_TRUE(selection.ok) << selection.error_message;
    EXPECT_EQ(names_of(selection.control_files),
              (std::vector<std::string>{"limestone-manifest.json", "compaction_catalog.back", "epoch"}));
}

// The selection fails without the manifest file. The backup of the manifest file does not count as the manifest
// file.
TEST_F(transfer_target_test, select_control_files_fails_if_no_manifest_file_is_in_the_listing) {
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json.back", 2}, {"compaction_catalog", 3}, {"epoch", 6}};

    control_file_selection const selection = select_control_files(entries);

    EXPECT_FALSE(selection.ok);
    EXPECT_NE(selection.error_message.find("manifest"), std::string::npos) << selection.error_message;
    EXPECT_TRUE(selection.control_files.empty());
}

// The selection fails if neither the catalog nor its backup is in the listing.
TEST_F(transfer_target_test, select_control_files_fails_if_no_catalog_is_in_the_listing) {
    std::vector<remote_file_entry> const entries{{"limestone-manifest.json", 1}, {"epoch", 6}};

    control_file_selection const selection = select_control_files(entries);

    EXPECT_FALSE(selection.ok);
    EXPECT_NE(selection.error_message.find("compaction catalog"), std::string::npos) << selection.error_message;
    EXPECT_TRUE(selection.control_files.empty());
}

// The selection fails if the marker file is in the listing.
TEST_F(transfer_target_test, select_control_files_fails_if_the_marker_file_is_in_the_listing) {
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json", 1}, {"compaction_catalog", 3}, {"epoch", 6}, {"remote_recovery_in_progress", 0}};

    control_file_selection const selection = select_control_files(entries);

    EXPECT_FALSE(selection.ok);
    EXPECT_NE(selection.error_message.find("remote_recovery_in_progress"), std::string::npos)
        << selection.error_message;
    EXPECT_TRUE(selection.control_files.empty());
}

// The selection fails if neither the epoch file nor a rotated epoch file is in the listing. The temporary file of
// the epoch file does not count as an epoch file.
TEST_F(transfer_target_test, select_control_files_fails_if_no_epoch_file_is_in_the_listing) {
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json", 1}, {"compaction_catalog", 3}, {".epoch.tmp", 5}};

    control_file_selection const selection = select_control_files(entries);

    EXPECT_FALSE(selection.ok);
    EXPECT_NE(selection.error_message.find("epoch file"), std::string::npos) << selection.error_message;
    EXPECT_TRUE(selection.control_files.empty());
}

// The handling of each kind. The WAL files (not rotated and rotated) and the registered carry file go into the group
// of the WAL files, and the registered compacted WAL file and its locator file go into their own groups. The control
// files, the detached WAL files, the output of a compaction not registered, the backup of the old scheme, and the
// locator files not belonging to a registered compacted WAL file go into no group.
TEST_F(transfer_target_test, determine_transfer_targets_classifies_the_files_by_kind) {
    compaction_catalog const catalog = make_catalog({{"pwal_0000.compacted.3", 1}}, std::string{"pwal_0000.carry.3"},
                                                    {"pwal_0001.00000000000001.5"});
    std::vector<remote_file_entry> const entries{
        {"limestone-manifest.json", 1},
        {"compaction_catalog", 1},
        {"compaction_catalog.back", 1},
        {"epoch", 1},
        {"epoch.00000000000001.5", 1},
        {".epoch.tmp", 1},
        {"pwal_0000", 100},                       // a WAL file not rotated
        {"pwal_0001.00000000000001.5", 2000},     // detached
        {"pwal_0001.00000000000002.9", 200},      // a rotated WAL file
        {"pwal_0000.carry.3", 300},               // the registered carry file
        {"pwal_0000.carry.2", 3000},              // a carry file not registered
        {"pwal_0000.compacted.3", 400},           // the registered compacted WAL file
        {"pwal_0000.compacted.3.loc", 500},       // its locator file
        {"pwal_0000.compacted.2", 4000},          // a compacted WAL file not registered
        {"pwal_0000.compacted.2.loc", 5000},      // its locator file
        {"pwal_0000.compacted", 6000},            // a compacted WAL file of generation 0, not registered
        {"pwal_0000.compacted.prev", 7000},       // the backup of the old scheme
    };

    transfer_targets const targets = determine_transfer_targets(entries, catalog);

    ASSERT_TRUE(targets.ok) << targets.error_message;
    EXPECT_EQ(names_of(targets.wal_files),
              (std::vector<std::string>{"pwal_0000", "pwal_0001.00000000000002.9", "pwal_0000.carry.3"}));
    EXPECT_EQ(names_of(targets.locator_files), (std::vector<std::string>{"pwal_0000.compacted.3.loc"}));
    EXPECT_EQ(names_of(targets.compacted_files), (std::vector<std::string>{"pwal_0000.compacted.3"}));
    EXPECT_EQ(targets.total_size, 100U + 200U + 300U + 400U + 500U);
    EXPECT_TRUE(targets.unclassified_files.empty());
}

// The files whose names match none of the kinds are not transferred and are returned in a separate group. Their
// sizes are not included in the total.
TEST_F(transfer_target_test, determine_transfer_targets_reports_the_unclassified_files) {
    compaction_catalog const catalog = make_catalog({}, std::nullopt, {});
    std::vector<remote_file_entry> const entries{{"epoch", 1}, {"pwal_0000", 100}, {"unknown_file", 999}};

    transfer_targets const targets = determine_transfer_targets(entries, catalog);

    ASSERT_TRUE(targets.ok) << targets.error_message;
    EXPECT_EQ(names_of(targets.wal_files), (std::vector<std::string>{"pwal_0000"}));
    EXPECT_EQ(names_of(targets.unclassified_files), (std::vector<std::string>{"unknown_file"}));
    EXPECT_EQ(targets.total_size, 100U);
}

// For a log directory without compaction (the catalog has no registration), only the WAL files are transferred.
// The determination succeeds even without any WAL file. A file of size 0 is also transferred.
TEST_F(transfer_target_test, determine_transfer_targets_accepts_a_log_directory_without_compaction) {
    compaction_catalog const catalog = make_catalog({}, std::nullopt, {});

    transfer_targets const without_wal = determine_transfer_targets({{"epoch", 1}}, catalog);
    transfer_targets const with_empty_wal = determine_transfer_targets({{"epoch", 1}, {"pwal_0000", 0}}, catalog);

    ASSERT_TRUE(without_wal.ok) << without_wal.error_message;
    EXPECT_TRUE(without_wal.wal_files.empty());
    EXPECT_EQ(without_wal.total_size, 0U);
    ASSERT_TRUE(with_empty_wal.ok) << with_empty_wal.error_message;
    EXPECT_EQ(names_of(with_empty_wal.wal_files), (std::vector<std::string>{"pwal_0000"}));
    EXPECT_EQ(with_empty_wal.total_size, 0U);
}

// If the catalog registers multiple compacted WAL files, all of them are transferred.
TEST_F(transfer_target_test, determine_transfer_targets_takes_all_the_registered_compacted_files) {
    compaction_catalog const catalog =
        make_catalog({{"pwal_0000.compacted.3", 1}, {"pwal_0000.compacted.4", 1}}, std::nullopt, {});
    std::vector<remote_file_entry> const entries{
        {"pwal_0000.compacted.3", 1}, {"pwal_0000.compacted.3.loc", 2},
        {"pwal_0000.compacted.4", 4}, {"pwal_0000.compacted.4.loc", 8}};

    transfer_targets const targets = determine_transfer_targets(entries, catalog);

    ASSERT_TRUE(targets.ok) << targets.error_message;
    EXPECT_EQ(names_of(targets.compacted_files),
              (std::vector<std::string>{"pwal_0000.compacted.3", "pwal_0000.compacted.4"}));
    EXPECT_EQ(names_of(targets.locator_files),
              (std::vector<std::string>{"pwal_0000.compacted.3.loc", "pwal_0000.compacted.4.loc"}));
    EXPECT_EQ(targets.total_size, 15U);
}

// The determination fails if the listing lacks any of the compacted WAL file registered in the catalog, its locator
// file, or the carry file. The reason contains the name of the missing file.
TEST_F(transfer_target_test, determine_transfer_targets_fails_if_a_file_required_by_the_catalog_is_missing) {
    compaction_catalog const catalog =
        make_catalog({{"pwal_0000.compacted.3", 1}}, std::string{"pwal_0000.carry.3"}, {});
    remote_file_entry const compacted{"pwal_0000.compacted.3", 1};
    remote_file_entry const locator{"pwal_0000.compacted.3.loc", 1};
    remote_file_entry const carry{"pwal_0000.carry.3", 1};

    transfer_targets const without_compacted = determine_transfer_targets({locator, carry}, catalog);
    transfer_targets const without_locator = determine_transfer_targets({compacted, carry}, catalog);
    transfer_targets const without_carry = determine_transfer_targets({compacted, locator}, catalog);
    transfer_targets const complete = determine_transfer_targets({compacted, locator, carry}, catalog);

    EXPECT_FALSE(without_compacted.ok);
    EXPECT_NE(without_compacted.error_message.find(": pwal_0000.compacted.3"), std::string::npos)
        << without_compacted.error_message;
    EXPECT_EQ(without_compacted.error_message.find(".loc"), std::string::npos) << without_compacted.error_message;
    EXPECT_TRUE(without_compacted.wal_files.empty());
    EXPECT_FALSE(without_locator.ok);
    EXPECT_NE(without_locator.error_message.find("pwal_0000.compacted.3.loc"), std::string::npos)
        << without_locator.error_message;
    EXPECT_FALSE(without_carry.ok);
    EXPECT_NE(without_carry.error_message.find("pwal_0000.carry.3"), std::string::npos)
        << without_carry.error_message;
    EXPECT_TRUE(complete.ok) << complete.error_message;
}

// The determination succeeds whether the detached WAL files are in the listing or not, and they are not
// transferred.
TEST_F(transfer_target_test, determine_transfer_targets_does_not_require_the_detached_wal_files) {
    compaction_catalog const catalog = make_catalog({}, std::nullopt, {"pwal_0001.00000000000001.5"});

    transfer_targets const present =
        determine_transfer_targets({{"pwal_0000", 1}, {"pwal_0001.00000000000001.5", 2}}, catalog);
    transfer_targets const absent = determine_transfer_targets({{"pwal_0000", 1}}, catalog);

    ASSERT_TRUE(present.ok) << present.error_message;
    EXPECT_EQ(names_of(present.wal_files), (std::vector<std::string>{"pwal_0000"}));
    EXPECT_EQ(present.total_size, 1U);
    ASSERT_TRUE(absent.ok) << absent.error_message;
    EXPECT_EQ(names_of(absent.wal_files), (std::vector<std::string>{"pwal_0000"}));
}

// If the total of the files to transfer equals the free space, the check succeeds and the capacity for the BLOB
// files is 0. If it is smaller, the difference is the capacity.
TEST_F(transfer_target_test, check_free_space_returns_the_rest_as_the_capacity_for_blob_files) {
    free_space_check_result const exact = check_free_space(1000, 1000);
    free_space_check_result const smaller = check_free_space(1000, 300);

    EXPECT_TRUE(exact.ok) << exact.error_message;
    EXPECT_EQ(exact.blob_capacity, 0U);
    EXPECT_TRUE(smaller.ok) << smaller.error_message;
    EXPECT_EQ(smaller.blob_capacity, 700U);
}

// The check fails if the total of the files to transfer exceeds the free space. The reason contains both values.
TEST_F(transfer_target_test, check_free_space_fails_if_the_files_do_not_fit) {
    free_space_check_result const result = check_free_space(1000, 1001);

    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error_message.find("1001"), std::string::npos) << result.error_message;
    EXPECT_NE(result.error_message.find("1000"), std::string::npos) << result.error_message;
}

} // namespace limestone::testing
