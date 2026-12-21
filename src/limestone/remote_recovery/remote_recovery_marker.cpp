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
#include <remote_recovery/remote_recovery_marker.h>

#include <cerrno>
#include <cstdio>
#include <string>

#include <boost/system/error_code.hpp>

#include <limestone_exception_helper.h>

namespace limestone::internal {

boost::filesystem::path remote_recovery_marker::path_in(const boost::filesystem::path& log_dir) {
    return log_dir / std::string(file_name);
}

void remote_recovery_marker::create(const boost::filesystem::path& log_dir, file_operations& ops) {
    boost::filesystem::path marker_path = path_in(log_dir);

    // "x" is the exclusive creation: it fails if the file already exists. This rejects two startups that overlap on
    // the same log directory
    FILE* strm = ops.fopen(marker_path.c_str(), "wx");  // NOLINT(*-owning-memory)
    if (strm == nullptr) {
        std::string err_msg = "Failed to create the marker file of the remote recovery: " + marker_path.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, errno);
    }
    if (ops.fsync(ops.fileno(strm)) != 0) {
        int const fsync_errno = errno;
        ops.fclose(strm);  // NOLINT(*-owning-memory)
        std::string err_msg = "Failed to sync file to disk: " + marker_path.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, fsync_errno);
    }
    if (ops.fclose(strm) != 0) {  // NOLINT(*-owning-memory)
        std::string err_msg = "Failed to close file: " + marker_path.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, errno);
    }
    // persist the name of the file, so that a power failure does not leave partially transferred files without the
    // marker file
    if (ops.fsync_directory(log_dir) != 0) {
        std::string err_msg = "Failed to sync directory to disk: " + log_dir.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, errno);
    }
}

void remote_recovery_marker::remove(const boost::filesystem::path& log_dir, file_operations& ops) {
    boost::filesystem::path marker_path = path_in(log_dir);

    if (ops.unlink(marker_path.c_str()) != 0) {
        std::string err_msg = "Failed to remove the marker file of the remote recovery: " + marker_path.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, errno);
    }
    if (ops.fsync_directory(log_dir) != 0) {
        std::string err_msg = "Failed to sync directory to disk: " + log_dir.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, errno);
    }
}

void remote_recovery_marker::verify_absent(const boost::filesystem::path& log_dir, file_operations& ops) {
    boost::filesystem::path marker_path = path_in(log_dir);

    boost::system::error_code ec;
    bool present = ops.exists(marker_path, ec);
    if (! present && ec && ec != boost::system::errc::no_such_file_or_directory) {
        std::string err_msg = "Failed to check if file exists: " + marker_path.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, ec);
    }
    if (present) {
        // no log here: each caller writes the log at its own severity
        THROW_LIMESTONE_EXCEPTION("The remote recovery into the log directory has not completed (marker file: "
                + marker_path.string()
                + "). Remove the contents of the log directory and run the remote recovery again.");
    }
}

} // namespace limestone::internal
