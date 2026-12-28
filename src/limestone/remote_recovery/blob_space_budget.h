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

#include <cstdint>
#include <mutex>
#include <optional>

namespace limestone::internal {

/**
 * @brief The comparison of the total size of the BLOB files with the capacity available for them.
 * @details Sums the sizes of the entries received in the listing of the blob directory of the source server. The
 * available capacity is decided when the files to transfer are determined, so the entries received before that are
 * also included in the total, and the total is compared at that time and at each entry after it.
 * Every operation can be called from multiple threads.
 */
class blob_space_budget {
public:
    /**
     * @brief Adds the size of one BLOB file to the total.
     * @param size the size of the BLOB file (the value of the entry in the listing)
     * @return false if the available capacity has been decided and the total exceeds it, true otherwise
     */
    [[nodiscard]] bool add(std::uint64_t size);

    /**
     * @brief Decides the capacity available for the BLOB files. It can be called only once (the second call writes
     * a FATAL log and aborts).
     * @param capacity the capacity available for the BLOB files, in bytes
     * @return false if the total at that time exceeds the capacity, true otherwise
     */
    [[nodiscard]] bool set_capacity(std::uint64_t capacity);

    /**
     * @brief Returns the total of the sizes added so far.
     * @return the total, in bytes
     */
    [[nodiscard]] std::uint64_t total_size() const;

private:
    mutable std::mutex mutex_{};
    std::uint64_t total_size_{};
    std::optional<std::uint64_t> capacity_{};
};

} // namespace limestone::internal
