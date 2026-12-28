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
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <future>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <boost/filesystem.hpp>

#include <gtest/gtest.h>

#include <limestone/api/limestone_exception.h>

#include <file_operations.h>
#include <remote_recovery/blob_list_file.h>

namespace limestone::testing {

using limestone::api::limestone_io_exception;
using limestone::internal::blob_list_file;
using limestone::internal::real_file_operations;

namespace {

constexpr const char* test_location = "/tmp/blob_list_file_test";

// The time after which a reader is considered to be waiting: if no result comes within it, the reader is waiting
constexpr std::chrono::milliseconds wait_check_time{100};

// Makes the selected operations fail, and counts the calls of fclose
class failing_file_operations : public real_file_operations {
public:
    size_t fwrite(const void* ptr, size_t size, size_t count, FILE* stream) override {
        if (fail_fwrite_) {
            // write only half, then fail
            real_file_operations::fwrite(ptr, size, count / 2, stream);
            errno = ENOSPC;
            return count / 2;
        }
        return real_file_operations::fwrite(ptr, size, count, stream);
    }
    int fflush(FILE* stream) override {
        if (fail_fflush_) {
            errno = EIO;
            return EOF;
        }
        return real_file_operations::fflush(stream);
    }
    int fclose(FILE* stream) override {
        ++fclose_count_;
        int result = real_file_operations::fclose(stream);
        if (fail_fclose_) {
            errno = EIO;
            return EOF;
        }
        return result;
    }
    ssize_t pread(int fd, void* buf, size_t count, off_t offset) override {
        if (fail_pread_) {
            errno = EIO;
            return -1;
        }
        if (interrupt_pread_once_) {
            interrupt_pread_once_ = false;
            errno = EINTR;
            return -1;
        }
        if (one_byte_pread_) {
            return real_file_operations::pread(fd, buf, 1, offset);
        }
        return real_file_operations::pread(fd, buf, count, offset);
    }

    bool fail_fwrite_{false};
    bool fail_fflush_{false};
    bool fail_fclose_{false};
    bool fail_pread_{false};
    bool interrupt_pread_once_{false};
    bool one_byte_pread_{false};
    int fclose_count_{0};
};

} // namespace

class blob_list_file_test : public ::testing::Test {
protected:
    void SetUp() override {
        boost::filesystem::remove_all(test_location);
        boost::filesystem::create_directories(test_location);
        list_path_ = boost::filesystem::path(test_location) / "remote_recovery_blob_list";
    }

    void TearDown() override {
        boost::filesystem::remove_all(test_location);
    }

    boost::filesystem::path list_path_{};
    real_file_operations real_ops_{};
};

// The paths appended by multiple calls of append are taken out in the appended order. After finish, next returns
// end once all of them have been taken out, and keeps returning end.
TEST_F(blob_list_file_test, next_returns_the_paths_in_the_appended_order) {
    blob_list_file list(list_path_, real_ops_);

    list.append({"blob/dir_00/0000000000000001.blob", "blob/dir_01/0000000000000002.blob"});
    list.append({});
    list.append({"blob/dir_02/0000000000000003.blob"});
    list.finish();

    blob_list_file::next_result first = list.next();
    blob_list_file::next_result second = list.next();
    blob_list_file::next_result third = list.next();
    EXPECT_EQ(first.status, blob_list_file::next_status::entry);
    EXPECT_EQ(first.path, boost::filesystem::path("blob/dir_00/0000000000000001.blob"));
    EXPECT_EQ(second.status, blob_list_file::next_status::entry);
    EXPECT_EQ(second.path, boost::filesystem::path("blob/dir_01/0000000000000002.blob"));
    EXPECT_EQ(third.status, blob_list_file::next_status::entry);
    EXPECT_EQ(third.path, boost::filesystem::path("blob/dir_02/0000000000000003.blob"));
    EXPECT_EQ(list.next().status, blob_list_file::next_status::end);
    EXPECT_EQ(list.next().status, blob_list_file::next_status::end);
}

// The file holds, for each path, the number of bytes of the path (4 bytes in network byte order) followed by the
// bytes of the path.
TEST_F(blob_list_file_test, file_holds_length_prefixed_entries) {
    blob_list_file list(list_path_, real_ops_);

    list.append({"ab", "cde"});

    std::ifstream stream(list_path_.string(), std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(stream)), std::istreambuf_iterator<char>());
    EXPECT_EQ(content, std::string("\0\0\0\x02" "ab" "\0\0\0\x03" "cde", 13));
}

// A path that contains a newline and a path of length 0 are written and read back as they are.
TEST_F(blob_list_file_test, paths_with_a_newline_and_an_empty_path_round_trip) {
    blob_list_file list(list_path_, real_ops_);

    list.append({"blob/a\nb.blob", "", "blob/c.blob"});
    list.finish();

    blob_list_file::next_result first = list.next();
    blob_list_file::next_result second = list.next();
    blob_list_file::next_result third = list.next();
    EXPECT_EQ(first.status, blob_list_file::next_status::entry);
    EXPECT_EQ(first.path.native(), "blob/a\nb.blob");
    EXPECT_EQ(second.status, blob_list_file::next_status::entry);
    EXPECT_EQ(second.path.native(), "");
    EXPECT_EQ(third.status, blob_list_file::next_status::entry);
    EXPECT_EQ(third.path.native(), "blob/c.blob");
    EXPECT_EQ(list.next().status, blob_list_file::next_status::end);
}

// A reader that has caught up waits, is woken up by append, and receives the appended path.
TEST_F(blob_list_file_test, reader_that_caught_up_waits_for_the_next_append) {
    blob_list_file list(list_path_, real_ops_);
    list.append({"blob/1.blob"});
    EXPECT_EQ(list.next().status, blob_list_file::next_status::entry);

    std::future<blob_list_file::next_result> waiting =
            std::async(std::launch::async, [&list] { return list.next(); });
    EXPECT_EQ(waiting.wait_for(wait_check_time), std::future_status::timeout);

    list.append({"blob/2.blob"});

    blob_list_file::next_result result = waiting.get();
    EXPECT_EQ(result.status, blob_list_file::next_status::entry);
    EXPECT_EQ(result.path, boost::filesystem::path("blob/2.blob"));
}

// If finish is called while a reader is waiting, the reader receives end.
TEST_F(blob_list_file_test, waiting_reader_gets_end_on_finish) {
    blob_list_file list(list_path_, real_ops_);
    list.append({"blob/1.blob"});
    EXPECT_EQ(list.next().status, blob_list_file::next_status::entry);

    std::future<blob_list_file::next_result> waiting =
            std::async(std::launch::async, [&list] { return list.next(); });
    EXPECT_EQ(waiting.wait_for(wait_check_time), std::future_status::timeout);

    list.finish();

    EXPECT_EQ(waiting.get().status, blob_list_file::next_status::end);
}

// If abort is called while a reader is waiting, the reader receives aborted.
TEST_F(blob_list_file_test, waiting_reader_gets_aborted_on_abort) {
    blob_list_file list(list_path_, real_ops_);

    std::future<blob_list_file::next_result> waiting =
            std::async(std::launch::async, [&list] { return list.next(); });
    EXPECT_EQ(waiting.wait_for(wait_check_time), std::future_status::timeout);

    list.abort();

    EXPECT_EQ(waiting.get().status, blob_list_file::next_status::aborted);
}

// If there is no BLOB file (finish without append), next returns end at once.
TEST_F(blob_list_file_test, next_returns_end_at_once_if_nothing_is_appended) {
    blob_list_file list(list_path_, real_ops_);

    list.finish();

    EXPECT_EQ(list.next().status, blob_list_file::next_status::end);
}

// After abort, next returns aborted even if paths remain. A later finish does not change the state, and a later
// append does nothing.
TEST_F(blob_list_file_test, abort_discards_the_remaining_paths) {
    blob_list_file list(list_path_, real_ops_);
    list.append({"blob/1.blob", "blob/2.blob"});
    EXPECT_EQ(list.next().status, blob_list_file::next_status::entry);
    std::uintmax_t const size_before = boost::filesystem::file_size(list_path_);

    list.abort();
    list.finish();
    list.append({"blob/3.blob"});

    EXPECT_EQ(list.next().status, blob_list_file::next_status::aborted);
    EXPECT_EQ(boost::filesystem::file_size(list_path_), size_before);
}

// When multiple readers take paths out concurrently, every path goes to exactly one of them.
TEST_F(blob_list_file_test, each_path_goes_to_exactly_one_of_the_concurrent_readers) {
    constexpr std::size_t reader_count = 4;
    constexpr std::size_t append_count = 50;
    constexpr std::size_t paths_per_append = 20;
    blob_list_file list(list_path_, real_ops_);

    std::mutex received_mutex{};
    std::vector<std::string> received{};
    std::vector<std::thread> readers{};
    for (std::size_t i = 0; i < reader_count; ++i) {
        readers.emplace_back([&list, &received_mutex, &received] {
            while (true) {
                blob_list_file::next_result result = list.next();
                if (result.status != blob_list_file::next_status::entry) {
                    EXPECT_EQ(result.status, blob_list_file::next_status::end);
                    return;
                }
                std::scoped_lock<std::mutex> const lock(received_mutex);
                received.emplace_back(result.path.native());
            }
        });
    }

    std::set<std::string> expected{};
    for (std::size_t i = 0; i < append_count; ++i) {
        std::vector<boost::filesystem::path> paths{};
        for (std::size_t j = 0; j < paths_per_append; ++j) {
            // mix paths of different lengths
            std::string name = "blob/" + std::string(j, 'x') + std::to_string((i * paths_per_append) + j) + ".blob";
            expected.emplace(name);
            paths.emplace_back(name);
        }
        list.append(paths);
    }
    list.finish();
    for (std::thread& reader : readers) {
        reader.join();
    }

    EXPECT_EQ(received.size(), append_count * paths_per_append);
    EXPECT_EQ(std::set<std::string>(received.begin(), received.end()), expected);
}

// If a file already exists at the path, the creation fails. The contents of the existing file do not change.
TEST_F(blob_list_file_test, constructor_fails_if_the_file_already_exists) {
    {
        std::ofstream existing(list_path_.string());
        existing << "existing";
    }

    try {
        blob_list_file list(list_path_, real_ops_);
        FAIL() << "the constructor did not throw";
    } catch (limestone_io_exception const& e) {
        EXPECT_EQ(e.error_code(), EEXIST);
    }

    EXPECT_EQ(boost::filesystem::file_size(list_path_), 8U);
}

// A failure of closing is only logged, and the destructor completes normally. The file remains.
TEST_F(blob_list_file_test, destructor_ignores_the_failure_of_closing) {
    failing_file_operations ops{};
    {
        blob_list_file list(list_path_, ops);
        list.append({"blob/1.blob"});
        ops.fail_fclose_ = true;
    }

    EXPECT_EQ(ops.fclose_count_, 1);
    EXPECT_TRUE(boost::filesystem::exists(list_path_));
}

// If fwrite fails partway, append throws. The paths passed to that call cannot be taken out, and the object becomes
// aborted (next returns aborted even if the paths appended earlier remain).
TEST_F(blob_list_file_test, append_throws_and_aborts_if_the_write_fails) {
    failing_file_operations ops{};
    blob_list_file list(list_path_, ops);
    list.append({"blob/1.blob"});

    ops.fail_fwrite_ = true;
    try {
        list.append({"blob/2.blob", "blob/3.blob"});
        FAIL() << "append() did not throw";
    } catch (limestone_io_exception const& e) {
        EXPECT_EQ(e.error_code(), ENOSPC);
    }
    ops.fail_fwrite_ = false;

    EXPECT_EQ(list.next().status, blob_list_file::next_status::aborted);
    std::uintmax_t const size_after_failure = boost::filesystem::file_size(list_path_);
    list.append({"blob/4.blob"});
    EXPECT_EQ(boost::filesystem::file_size(list_path_), size_after_failure);
}

// If fflush fails, append also throws, and the object becomes aborted.
TEST_F(blob_list_file_test, append_throws_and_aborts_if_the_flush_fails) {
    failing_file_operations ops{};
    blob_list_file list(list_path_, ops);

    ops.fail_fflush_ = true;
    try {
        list.append({"blob/1.blob"});
        FAIL() << "append() did not throw";
    } catch (limestone_io_exception const& e) {
        EXPECT_EQ(e.error_code(), EIO);
    }
    ops.fail_fflush_ = false;

    EXPECT_EQ(list.next().status, blob_list_file::next_status::aborted);
}

// A waiting reader is woken up by the write failure of append, and receives aborted.
TEST_F(blob_list_file_test, waiting_reader_gets_aborted_if_the_write_fails) {
    failing_file_operations ops{};
    blob_list_file list(list_path_, ops);

    std::future<blob_list_file::next_result> waiting =
            std::async(std::launch::async, [&list] { return list.next(); });
    EXPECT_EQ(waiting.wait_for(wait_check_time), std::future_status::timeout);

    ops.fail_fwrite_ = true;
    EXPECT_THROW(list.append({"blob/1.blob"}), limestone_io_exception);

    EXPECT_EQ(waiting.get().status, blob_list_file::next_status::aborted);
}

// If pread fails, next throws. The read position does not advance, and the same path can be taken out after the
// failure is gone.
TEST_F(blob_list_file_test, next_throws_if_the_read_fails_and_keeps_the_position) {
    failing_file_operations ops{};
    blob_list_file list(list_path_, ops);
    list.append({"blob/1.blob"});

    ops.fail_pread_ = true;
    try {
        (void) list.next();
        FAIL() << "next() did not throw";
    } catch (limestone_io_exception const& e) {
        EXPECT_EQ(e.error_code(), EIO);
    }
    ops.fail_pread_ = false;

    blob_list_file::next_result result = list.next();
    EXPECT_EQ(result.status, blob_list_file::next_status::entry);
    EXPECT_EQ(result.path, boost::filesystem::path("blob/1.blob"));
}

// Even if pread is interrupted with EINTR or returns fewer bytes than requested, next reads again and takes out
// one entry.
TEST_F(blob_list_file_test, next_retries_interrupted_and_short_reads) {
    failing_file_operations ops{};
    blob_list_file list(list_path_, ops);
    list.append({"blob/1.blob"});

    ops.interrupt_pread_once_ = true;
    ops.one_byte_pread_ = true;

    blob_list_file::next_result result = list.next();
    EXPECT_EQ(result.status, blob_list_file::next_status::entry);
    EXPECT_EQ(result.path, boost::filesystem::path("blob/1.blob"));
}

// If the file ends before the end of the readable range, next throws.
TEST_F(blob_list_file_test, next_throws_if_the_file_is_shorter_than_the_readable_range) {
    blob_list_file list(list_path_, real_ops_);
    list.append({"blob/1.blob"});
    boost::filesystem::resize_file(list_path_, 6);

    EXPECT_THROW((void) list.next(), limestone_io_exception);
}

// If the length of an entry does not fit in the readable range, next aborts with a FATAL log.
TEST_F(blob_list_file_test, next_aborts_if_an_entry_exceeds_the_readable_range) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    blob_list_file list(list_path_, real_ops_);
    list.append({"blob/1.blob"});
    {
        // overwrite the length field with a value larger than the actual one
        std::fstream stream(list_path_.string(), std::ios::in | std::ios::out | std::ios::binary);
        stream.write("\0\0\0\x7f", 4);
    }

    EXPECT_DEATH((void) list.next(), "the entry at offset 0 has the length 127, but 11 bytes remain");
}

} // namespace limestone::testing
