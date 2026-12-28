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

#include <mutex>
#include <set>

#include <boost/filesystem.hpp>

namespace limestone::internal {

/**
 * @brief The registry of the files in the log directory.
 * @details The targets of a backup and the input of a compaction are selected from the registered files.
 * add(), subtract() and files() can be called from multiple threads.
 */
class logdir_file_registry {
public:
    /**
     * @brief Registers a file. Does nothing if it is already registered.
     * @param file the path of the file
     */
    void add(const boost::filesystem::path& file) noexcept;

    /**
     * @brief Removes a file from the registry. The opposite of add(). Does nothing if it is not registered.
     * @param file the path of the file
     */
    void subtract(const boost::filesystem::path& file);

    /**
     * @brief Returns a copy of the registered files.
     */
    [[nodiscard]] std::set<boost::filesystem::path> files();

    /// @brief returns the registered files without taking the mutex (test-only)
    [[nodiscard]] const std::set<boost::filesystem::path>& files_for_tests() const noexcept;

private:
    // used for backup
    //   (old) full backup :   target is entire <files_>
    //   (new/prusik) backup : target is rotated files, i.e. <files_> minus active log files
    std::set<boost::filesystem::path> files_{};

    std::mutex mtx_files_{};
};

} // namespace limestone::internal
