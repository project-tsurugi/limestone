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
#include <remote_recovery/remote_recovery_completion.h>

#include <utility>

namespace limestone::internal {

void remote_recovery_completion::begin() {
    std::scoped_lock<std::mutex> const lock(mutex_);
    state_ = state::in_progress;
}

void remote_recovery_completion::complete() {
    std::scoped_lock<std::mutex> const lock(mutex_);
    if (state_ != state::in_progress) {
        return;
    }
    state_ = state::completed;
    changed_.notify_all();
}

void remote_recovery_completion::fail(std::string cause) {
    std::scoped_lock<std::mutex> const lock(mutex_);
    if (state_ != state::in_progress) {
        return;
    }
    state_ = state::failed;
    cause_ = std::move(cause);
    changed_.notify_all();
}

std::optional<std::string> remote_recovery_completion::wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    // it waits on the condition variable only while in progress. After the completion, it only reads the state and
    // returns (it is called every time a cursor reaches the end, so nothing more is done after the completion)
    while (state_ == state::in_progress) {
        changed_.wait(lock);
    }
    if (state_ == state::failed) {
        return cause_;
    }
    return std::nullopt;
}

} // namespace limestone::internal
