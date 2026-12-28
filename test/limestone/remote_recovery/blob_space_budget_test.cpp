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

#include <gtest/gtest.h>

#include <remote_recovery/blob_space_budget.h>

namespace limestone::testing {

using limestone::internal::blob_space_budget;

// Before the capacity is decided, adding any size never exceeds it. The total grows by the added sizes.
TEST(blob_space_budget_test, add_does_not_fail_before_the_capacity_is_set) {
    blob_space_budget budget{};

    EXPECT_TRUE(budget.add(1000));
    EXPECT_TRUE(budget.add(UINT64_C(1) << 40U));
    EXPECT_EQ(budget.total_size(), 1000U + (UINT64_C(1) << 40U));
}

// Deciding the capacity fails if the total so far exceeds it. Exactly the same value does not exceed it.
TEST(blob_space_budget_test, set_capacity_compares_the_total_at_that_time) {
    blob_space_budget exceeded{};
    blob_space_budget exact{};
    blob_space_budget empty{};
    EXPECT_TRUE(exceeded.add(600));
    EXPECT_TRUE(exceeded.add(401));
    EXPECT_TRUE(exact.add(600));
    EXPECT_TRUE(exact.add(400));

    EXPECT_FALSE(exceeded.set_capacity(1000));
    EXPECT_TRUE(exact.set_capacity(1000));
    EXPECT_TRUE(empty.set_capacity(0));
}

// After the capacity is decided, each addition compares the total with it. Up to exactly the same value succeeds,
// exceeding it fails, and the failure continues after that.
TEST(blob_space_budget_test, add_fails_once_the_total_exceeds_the_capacity) {
    blob_space_budget budget{};
    EXPECT_TRUE(budget.add(300));
    EXPECT_TRUE(budget.set_capacity(1000));

    EXPECT_TRUE(budget.add(600));
    EXPECT_TRUE(budget.add(100));
    EXPECT_TRUE(budget.add(0));
    EXPECT_FALSE(budget.add(1));
    EXPECT_FALSE(budget.add(0));
    EXPECT_EQ(budget.total_size(), 1001U);
}

// When the capacity is 0, only files of size 0 fit.
TEST(blob_space_budget_test, capacity_of_zero_accepts_only_empty_files) {
    blob_space_budget budget{};
    EXPECT_TRUE(budget.set_capacity(0));

    EXPECT_TRUE(budget.add(0));
    EXPECT_FALSE(budget.add(1));
}

// Deciding the capacity twice is FATAL.
TEST(blob_space_budget_test, setting_the_capacity_twice_is_fatal) {
    blob_space_budget budget{};
    EXPECT_TRUE(budget.set_capacity(1000));

    EXPECT_DEATH((void) budget.set_capacity(1000), "set_capacity\\(\\) is called twice");
}

} // namespace limestone::testing
