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
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <vector>

#include <boost/filesystem.hpp>

#include <file_operations.h>

namespace limestone::internal {

/**
 * @brief The list file that holds the paths of the BLOB files.
 * @details One thread appends paths with append(), and multiple threads take them out one by one from the
 * beginning with next(). Only the paths whose append has completed can be taken out, and a reader that has caught
 * up waits for the next append, finish() or abort().
 * There is one read position, shared by all the readers (one path goes to exactly one reader).
 * The file is binary and holds the entries without delimiters. One entry is the number of bytes of the path
 * (a 4-byte unsigned integer in network byte order) followed by the bytes of the path.
 * append() can be called from only one thread at a time. next(), finish() and abort() can be called from any
 * thread.
 * The destructor must be called while no thread is inside next().
 */
class blob_list_file {
public:
    /// @brief The kind of the result of next().
    enum class next_status : std::uint8_t {
        /// @brief One path was taken out.
        entry,
        /// @brief finish() has been called, and all the paths have been taken out.
        end,
        /// @brief Aborted (abort() was called, or append() failed to write).
        aborted,
    };

    /// @brief The result of next().
    struct next_result {
        /// @brief The kind of the result.
        next_status status{};
        /// @brief The path taken out. It is meaningful only when status is entry.
        boost::filesystem::path path{};
    };

    /**
     * @brief Creates the list file and opens it.
     * @param file_path the path of the list file
     * @param ops the file operations. It must outlive this object
     * @throws limestone_io_exception if the file cannot be created (including when a file already exists at the
     * path)
     */
    blob_list_file(boost::filesystem::path const& file_path, file_operations& ops);

    /**
     * @brief Closes the list file. It does not remove the file.
     */
    ~blob_list_file() noexcept;

    blob_list_file(blob_list_file const&) = delete;
    blob_list_file& operator=(blob_list_file const&) = delete;
    blob_list_file(blob_list_file&&) = delete;
    blob_list_file& operator=(blob_list_file&&) = delete;

    /**
     * @brief Appends the paths in the given order, and wakes up the waiting readers.
     * @details The readers can take the paths out only after all of them have been written successfully. On a
     * failure, none of the given paths can be taken out, and the object becomes aborted. If called while aborted,
     * it returns without doing anything.
     * All the given paths are built into one buffer in memory before they are written. The caller must limit the
     * amount passed in one call.
     * @param paths the paths to append
     * @throws limestone_io_exception if the write fails
     */
    void append(std::vector<boost::filesystem::path> const& paths);

    /**
     * @brief Tells that no more paths will be appended.
     * @details After this, next() returns end once the remaining paths have been taken out. It does not change
     * the aborted state.
     */
    void finish();

    /**
     * @brief Makes the object aborted.
     * @details After this, next() returns aborted even if paths remain. This includes the calls that are waiting.
     */
    void abort();

    /**
     * @brief Takes out the next path.
     * @details If no path can be taken out and neither finish() nor abort() has been called, it waits until a
     * path is appended or one of them is called.
     * @return the path taken out, end, or aborted
     * @throws limestone_io_exception if the read fails
     */
    [[nodiscard]] next_result next();

private:
    /// The size of the field at the beginning of an entry that holds the number of bytes of the path
    static constexpr std::size_t length_field_size = sizeof(std::uint32_t);

    file_operations& ops_;
    boost::filesystem::path file_path_;
    /// The list file. Used for appending
    FILE* file_{};
    /// The descriptor of file_. Used for reading (pread). pread does not move the position of the descriptor, so it
    /// does not interfere with appending
    int fd_{-1};

    std::mutex mutex_{};
    std::condition_variable condition_{};
    /// The number of bytes the readers may read: the total number of bytes written successfully through fflush
    std::uint64_t readable_bytes_{};
    /// The position of the beginning of the entry to read next
    std::uint64_t read_offset_{};
    bool finished_{};
    bool aborted_{};

    /**
     * @brief Reads exactly the given number of bytes from the given position of the list file.
     * @details Even if one read returns fewer bytes than requested, it continues until the given number of bytes
     * is reached. It must be called with mutex_ held.
     * @param buffer where to store the bytes read. It must point to an area of at least size bytes
     * @param size the number of bytes to read
     * @param offset the position to start reading at (the number of bytes from the beginning of the file)
     * @throws limestone_io_exception if the read fails, or if the file ends before the given number of bytes is
     * reached
     */
    void read_exactly_locked(char* buffer, std::size_t size, std::uint64_t offset);
};

} // namespace limestone::internal
