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
#include <future>
#include <optional>
#include <string>

#include <gtest/gtest.h>

#include <remote_recovery/remote_recovery_completion.h>

namespace limestone::testing {

using limestone::internal::remote_recovery_completion;

namespace {

// The limit of waiting for a condition to hold. It returns at once when the condition holds
constexpr std::chrono::milliseconds wait_limit{5000};

// The time after which something is considered to be waiting: if no result comes within it, it is waiting
constexpr std::chrono::milliseconds wait_check_time{100};

} // namespace

// If begin() has not been called (the startup is not the remote recovery), wait() returns at once
TEST(remote_recovery_completion_test, wait_returns_at_once_if_not_begun) {
    remote_recovery_completion completion{};

    EXPECT_FALSE(completion.wait().has_value());
}

// wait() after begin() waits until complete(). After complete(), it returns at once
TEST(remote_recovery_completion_test, wait_waits_until_complete) {
    remote_recovery_completion completion{};
    completion.begin();

    std::future<std::optional<std::string>> waited =
        std::async(std::launch::async, [&completion] { return completion.wait(); });
    EXPECT_EQ(waited.wait_for(wait_check_time), std::future_status::timeout);

    completion.complete();

    ASSERT_EQ(waited.wait_for(wait_limit), std::future_status::ready);
    EXPECT_FALSE(waited.get().has_value());
    EXPECT_FALSE(completion.wait().has_value());
}

// wait() after begin() waits until fail(), and returns the cause of the failure. wait() after that also returns
// the same cause
TEST(remote_recovery_completion_test, wait_returns_the_cause_if_failed) {
    remote_recovery_completion completion{};
    completion.begin();

    std::future<std::optional<std::string>> waited =
        std::async(std::launch::async, [&completion] { return completion.wait(); });
    EXPECT_EQ(waited.wait_for(wait_check_time), std::future_status::timeout);

    completion.fail("injected failure");

    ASSERT_EQ(waited.wait_for(wait_limit), std::future_status::ready);
    EXPECT_EQ(waited.get(), std::optional<std::string>{"injected failure"});
    EXPECT_EQ(completion.wait(), std::optional<std::string>{"injected failure"});
}

// fail() after the completion changes nothing
TEST(remote_recovery_completion_test, fail_after_complete_does_nothing) {
    remote_recovery_completion completion{};
    completion.begin();
    completion.complete();

    completion.fail("injected failure");

    EXPECT_FALSE(completion.wait().has_value());
}

// complete() after the failure, and the second fail(), change nothing. The first cause remains
TEST(remote_recovery_completion_test, complete_and_fail_after_fail_do_nothing) {
    remote_recovery_completion completion{};
    completion.begin();
    completion.fail("first failure");

    completion.complete();
    completion.fail("second failure");

    EXPECT_EQ(completion.wait(), std::optional<std::string>{"first failure"});
}

// complete() and fail() before begin() change nothing
TEST(remote_recovery_completion_test, complete_and_fail_before_begin_do_nothing) {
    remote_recovery_completion completion{};

    completion.fail("injected failure");
    completion.complete();

    EXPECT_FALSE(completion.wait().has_value());
}

} // namespace limestone::testing
