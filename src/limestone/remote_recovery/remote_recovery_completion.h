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
#pragma once

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>

namespace limestone::internal {

/**
 * @brief The state of the completion of the remote recovery.
 * @details The state is one of the following: not applicable (the startup is not the remote recovery), in
 * progress, completed, and failed. It is not applicable at first, and begin() makes it in progress. From in
 * progress, complete() makes it completed, and fail() makes it failed. Once it is completed or failed, it does not
 * change.
 * Every function can be called from multiple threads at the same time.
 */
class remote_recovery_completion {
public:
    /**
     * @brief Makes the state in progress. Call it only once, when the remote recovery is begun.
     */
    void begin();

    /**
     * @brief Makes the state completed, and wakes up the threads waiting in wait(). Does nothing if the state is
     *        not in progress.
     */
    void complete();

    /**
     * @brief Makes the state failed, and wakes up the threads waiting in wait(). Does nothing if the state is not
     *        in progress.
     * @param cause the cause of the failure
     */
    void fail(std::string cause);

    /**
     * @brief Waits until the state becomes completed or failed, if it is in progress.
     * @return the cause of the failure if the state is failed. std::nullopt if it is completed or not applicable
     */
    [[nodiscard]] std::optional<std::string> wait();

private:
    enum class state : std::uint8_t {
        not_applicable,
        in_progress,
        completed,
        failed,
    };

    std::mutex mutex_{};
    std::condition_variable changed_{};
    state state_{state::not_applicable};
    /// the cause of the failure. It is meaningful only when the state is failed
    std::string cause_{};
};

} // namespace limestone::internal
