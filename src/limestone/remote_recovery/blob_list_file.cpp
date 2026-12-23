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
#include <remote_recovery/blob_list_file.h>

#include <arpa/inet.h>
#include <sys/types.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <string>
#include <utility>

#include <limestone_exception_helper.h>

namespace limestone::internal {

blob_list_file::blob_list_file(boost::filesystem::path file_path, file_operations& ops)
    : ops_(ops),
      file_path_(std::move(file_path)),
      // "x" is the exclusive creation: it fails if the file already exists, so what a previous run left is not
      // overwritten silently. "+" opens the file for both reading and writing, and the same descriptor is used for
      // reading. The path is not opened again, so what is read is always the file created here
      file_(ops_.fopen(file_path_.c_str(), "w+x")) {  // NOLINT(*-owning-memory)
    if (file_ == nullptr) {
        LOG_AND_THROW_IO_EXCEPTION("Failed to create the list file of the BLOB files: " + file_path_.string(), errno);
    }
    fd_ = ops_.fileno(file_);
}

blob_list_file::~blob_list_file() noexcept {
    // A failure of closing is only logged. It means that what was written may not have reached the disk, but the
    // contents of the list file do not need to reach the disk (only next() reads them, and there is no reader at
    // this point)
    if (ops_.fclose(file_) != 0) {  // NOLINT(*-owning-memory)
        int const close_errno = errno;
        LOG_LP(ERROR) << "Failed to close the list file of the BLOB files: " << file_path_.string()
                      << " (errno = " << close_errno << ")";
    }
}

void blob_list_file::append(std::vector<boost::filesystem::path> const& paths) {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        if (aborted_) {
            return;
        }
    }

    // build all the entries in memory before writing them. The buffer always ends at a boundary of entries
    std::string buffer{};
    for (boost::filesystem::path const& path : paths) {
        std::string const& bytes = path.native();
        // a path is far shorter than 4 GiB, so its length fits in 32 bits
        std::uint32_t const length = htonl(static_cast<std::uint32_t>(bytes.size()));
        std::array<char, length_field_size> length_bytes{};
        std::memcpy(length_bytes.data(), &length, length_field_size);
        buffer.append(length_bytes.data(), length_field_size);
        buffer.append(bytes);
    }

    // write outside the lock (there is only one writing thread). The readers do not read beyond readable_bytes_,
    // so they do not reach the bytes being written
    if (ops_.fwrite(buffer.data(), 1, buffer.size(), file_) != buffer.size()) {
        int const write_errno = errno;
        // after a failure, the write position of the file no longer matches readable_bytes_, so nothing is
        // appended from here on
        abort();
        LOG_AND_THROW_IO_EXCEPTION("Failed to write to the list file of the BLOB files: " + file_path_.string(),
                                   write_errno);
    }
    // after fflush, pread can read what was written
    if (ops_.fflush(file_) != 0) {
        int const flush_errno = errno;
        abort();
        LOG_AND_THROW_IO_EXCEPTION("Failed to flush the list file of the BLOB files: " + file_path_.string(),
                                   flush_errno);
    }

    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        readable_bytes_ += buffer.size();
    }
    condition_.notify_all();
}

void blob_list_file::finish() {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        finished_ = true;
    }
    condition_.notify_all();
}

void blob_list_file::abort() {
    {
        std::scoped_lock<std::mutex> const lock(mutex_);
        aborted_ = true;
    }
    condition_.notify_all();
}

blob_list_file::next_result blob_list_file::next() {
    std::unique_lock<std::mutex> lock(mutex_);
    condition_.wait(lock, [this] { return aborted_ || finished_ || read_offset_ < readable_bytes_; });
    if (aborted_) {
        return {next_status::aborted, {}};
    }
    if (read_offset_ == readable_bytes_) {
        return {next_status::end, {}};
    }

    // readable_bytes_ is the total number of bytes of complete entries, so one whole entry always fits from here.
    // If it does not, it is a bug or a difference between what was written and what is read, and the processing
    // cannot continue
    std::uint64_t const remaining = readable_bytes_ - read_offset_;
    if (remaining < length_field_size) {
        LOG_LP(FATAL) << "the list file of the BLOB files is inconsistent: " << remaining
                      << " bytes remain at offset " << read_offset_ << ": " << file_path_.string();
    }
    std::array<char, length_field_size> length_bytes{};
    read_exactly_locked(length_bytes.data(), length_field_size, read_offset_);
    std::uint32_t network_length{};
    std::memcpy(&network_length, length_bytes.data(), length_field_size);
    std::uint32_t const length = ntohl(network_length);
    if (length > remaining - length_field_size) {
        LOG_LP(FATAL) << "the list file of the BLOB files is inconsistent: the entry at offset " << read_offset_
                      << " has the length " << length << ", but " << (remaining - length_field_size)
                      << " bytes remain: " << file_path_.string();
    }

    std::string bytes(length, '\0');
    read_exactly_locked(bytes.data(), length, read_offset_ + length_field_size);
    // advance the read position after one entry has been read. It does not advance if the read fails
    read_offset_ += length_field_size + length;
    return {next_status::entry, boost::filesystem::path(bytes)};
}

void blob_list_file::read_exactly_locked(char* buffer, std::size_t size, std::uint64_t offset) {
    std::size_t done = 0;
    while (done < size) {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        ssize_t const result = ops_.pread(fd_, buffer + done, size - done, static_cast<off_t>(offset + done));
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            LOG_AND_THROW_IO_EXCEPTION("Failed to read the list file of the BLOB files: " + file_path_.string(),
                                       errno);
        }
        if (result == 0) {
            LOG_AND_THROW_IO_EXCEPTION_NO_ERRNO("Unexpected end of the list file of the BLOB files at offset "
                    + std::to_string(offset + done) + ": " + file_path_.string());
        }
        done += static_cast<std::size_t>(result);
    }
}

} // namespace limestone::internal
