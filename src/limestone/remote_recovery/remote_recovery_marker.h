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

#include <string_view>

#include <boost/filesystem.hpp>

#include <file_operations.h>

namespace limestone::internal {

/**
 * @brief The operations on the marker file.
 * @details The marker file is an empty file directly under the log directory. It indicates that the remote
 * recovery into the log directory has not completed.
 */
class remote_recovery_marker {
public:
    /// @brief The file name of the marker file.
    static constexpr std::string_view file_name = "remote_recovery_in_progress";

    /**
     * @brief Returns the path of the marker file.
     * @param log_dir the log directory
     * @return the path of the marker file in the log directory
     */
    [[nodiscard]] static boost::filesystem::path path_in(const boost::filesystem::path& log_dir);

    /**
     * @brief Creates the marker file, then fsyncs the file and the log directory.
     * @param log_dir the log directory
     * @param ops the file operations
     * @throws limestone_io_exception if the marker file already exists, or on an I/O error. The marker file may
     * remain after an I/O error
     */
    static void create(const boost::filesystem::path& log_dir, file_operations& ops);

    /**
     * @brief Removes the marker file, then fsyncs the log directory.
     * @param log_dir the log directory
     * @param ops the file operations
     * @throws limestone_io_exception if the marker file does not exist, or on an I/O error
     */
    static void remove(const boost::filesystem::path& log_dir, file_operations& ops);

    /**
     * @brief Verifies that the marker file does not exist.
     * @param log_dir the log directory
     * @param ops the file operations
     * @throws limestone_exception if the marker file exists. The message contains the path of the marker file
     * and what the operator should do
     * @throws limestone_io_exception if the existence of the marker file cannot be checked
     */
    static void verify_absent(const boost::filesystem::path& log_dir, file_operations& ops);
};

} // namespace limestone::internal
