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

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <boost/filesystem.hpp>

#include <blob_file_resolver.h>
#include <file_operations.h>
#include <input_file_queue.h>
#include <log_entry/file_write_state.h>
#include <remote_recovery/blob_list_file.h>
#include <remote_recovery/blob_space_budget.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/transfer_target.h>

namespace limestone::internal {

/**
 * @brief リモートからのリカバリの転送の、失敗の内容。
 */
struct transfer_failure {
    /// 失敗した操作 ("connect"、"list"、"pull")。
    std::string operation{};
    /// 操作の対象のファイルかディレクトリ (起点サーバのログディレクトリからの相対パス)。なければ空。
    boost::filesystem::path target{};
    /// 原因。
    std::string cause{};
};

/**
 * @brief The part of the remote recovery that transfers files in background threads.
 * @details 接続、ログディレクトリ直下の一覧の取得、制御用のファイルの pull は、呼んだスレッドの上で行う
 * (connect()、list_root_files()、pull_control_files())。その後の、blob ディレクトリの一覧の取得と、残りの
 * ファイルの pull は、裏のスレッドで行う。
 * One listing thread appends the paths of the BLOB files received in the listing to the list file of the BLOB
 * files. The pull threads pull the WAL files and the carry file, the locator files, the compacted WAL files and
 * the BLOB files, in this order. Within a kind, the files are pulled in the given order.
 * If any operation fails, the rest of the transfer is cancelled.
 * どれかの操作が失敗すると、最初の失敗の内容を記録する (failure())。
 * connect()、list_root_files()、pull_control_files()、start_blob_listing()、start_pulls()、stop() は、同じ 1 つの
 * スレッドから呼ぶこと。ほかの関数は、どのスレッドからも呼べる。
 */
class remote_recovery {
public:
    /// @brief The name of the list file of the BLOB files. It is placed directly under the blob directory.
    static constexpr std::string_view blob_list_file_name = "remote_recovery_blob_list";

    /**
     * @brief Makes the object. It does not start any thread.
     * @param client クライアント。まだ接続していないもの
     * @param log_dir the log directory of the server being started
     * @param ops the file operations. It must outlive this object
     */
    remote_recovery(std::unique_ptr<startup_file_transfer_client_base> client, boost::filesystem::path log_dir,
                    file_operations& ops);

    /**
     * @brief Calls stop() if it has not been called yet.
     */
    ~remote_recovery() noexcept;

    remote_recovery(remote_recovery const&) = delete;
    remote_recovery& operator=(remote_recovery const&) = delete;
    remote_recovery(remote_recovery&&) = delete;
    remote_recovery& operator=(remote_recovery&&) = delete;

    /**
     * @brief 起点サーバへ接続する。
     * @throws limestone_exception 接続に失敗したとき。失敗の内容は記録される
     */
    void connect();

    /**
     * @brief 起点サーバのログディレクトリ直下のファイルの一覧を取得する。完了までブロックする。
     * @details connect() の後に呼ぶこと。
     * @return 一覧 (サブディレクトリの下のファイルは含まない)
     * @throws limestone_exception 一覧の取得に失敗したとき。失敗の内容は記録され、転送は中断される
     */
    [[nodiscard]] std::vector<remote_file_entry> list_root_files();

    /**
     * @brief 制御用のファイルを、渡された順に 1 つずつ pull する。完了までブロックする。
     * @details connect() の後に呼ぶこと。
     * @param control_files 制御用のファイル
     * @throws limestone_exception どれかの pull に失敗したとき。失敗の内容は記録され、転送は中断される。
     * 残りのファイルは pull しない
     */
    void pull_control_files(std::vector<remote_file_entry> const& control_files);

    /**
     * @brief Creates the list file of the BLOB files, and starts listing the blob directory on the listing thread.
     * @details It can be called only once, after connect(). The blob directory must already exist.
     * @throws limestone_io_exception if the list file of the BLOB files cannot be created
     */
    void start_blob_listing();

    /**
     * @brief Decides the capacity available for the BLOB files, and starts the pulls on the pull threads.
     * @details It can be called only once, after start_blob_listing(). If there is no WAL file and no carry file,
     * it closes the input queue. If there is no compacted WAL file, it makes the state written.
     * @param targets the files to transfer
     * @param blob_capacity the capacity available for the BLOB files, in bytes
     * @throws limestone_exception if the total size of the BLOB files received so far exceeds the capacity. The
     * transfer is cancelled
     */
    void start_pulls(transfer_targets const& targets, std::uint64_t blob_capacity);

    /**
     * @brief Stops the background threads and waits for them to end.
     * @details If the whole transfer has completed successfully, it only waits for the threads to end and does
     * nothing else. Otherwise, it cancels the rest of the transfer and then waits. The second and later calls do
     * nothing.
     */
    void stop();

    /**
     * @brief Waits until all the background threads have ended.
     * @details It must be called after start_pulls().
     * @return true if the whole transfer has completed successfully, false if it has failed or been cancelled
     */
    [[nodiscard]] bool wait_until_finished();

    /**
     * @brief 最初の失敗の内容を返す。
     * @details 記録するのは、最初の失敗だけである。完了の前の stop() による中断は、失敗ではない。
     * @return 最初の失敗の内容。どの操作も失敗していなければ std::nullopt
     */
    [[nodiscard]] std::optional<transfer_failure> failure() const;

    /**
     * @brief Returns the input queue that receives the WAL files and the carry file whose pulls have succeeded.
     * @details The queue is closed when the pulls of all the WAL files and the carry file to transfer have
     * succeeded, and is aborted when the transfer is cancelled.
     * @return the input queue. It can be used only while this object is alive
     */
    [[nodiscard]] input_file_queue& wal_file_queue() noexcept;

    /**
     * @brief Returns the state of the compacted WAL files.
     * @details The initial value is writing. It becomes written when the pulls of all the compacted WAL files to
     * transfer have succeeded, and failed when the transfer is cancelled.
     * @return the state
     */
    [[nodiscard]] std::shared_ptr<std::atomic<file_write_state>> compacted_file_state() const noexcept;

private:
    /// The kind of a file to pull
    enum class file_kind : std::uint8_t {
        wal,
        locator,
        compacted,
        blob,
    };

    /// One file to pull
    struct pull_item {
        /// The path relative to the log directory of the source server. The destination has the same relative path
        boost::filesystem::path path{};
        file_kind kind{};
    };

    std::unique_ptr<startup_file_transfer_client_base> client_;
    boost::filesystem::path log_dir_;
    file_operations& ops_;
    blob_file_resolver blob_file_resolver_;
    blob_space_budget blob_space_budget_{};
    input_file_queue wal_file_queue_{};
    /// The state of the compacted WAL files. It is atomic because the pull threads write it and the threads that
    /// read cursors read it. It is shared with the cursors, and held by shared_ptr so that the cursors can read it
    /// even if this object is destroyed first
    std::shared_ptr<std::atomic<file_write_state>> compacted_file_state_;
    /// Created by start_blob_listing(). It does not change after that
    std::unique_ptr<blob_list_file> blob_list_file_{};

    mutable std::mutex mutex_{};
    std::condition_variable thread_finished_{};
    /// The files waiting to be pulled, other than the BLOB files
    std::deque<pull_item> pull_queue_{};
    /// The number of the WAL files and the carry file whose pulls have not succeeded yet
    std::size_t remaining_wal_files_{};
    /// The number of the compacted WAL files whose pulls have not succeeded yet
    std::size_t remaining_compacted_files_{};
    /// The number of the background threads that are running
    std::size_t running_threads_{};
    bool pulls_started_{};
    /// The transfer has been cancelled (by a failure, or by stop() before the completion)
    bool cancelled_{};
    /// connect() が成功した
    bool connected_{};
    /// 最初の失敗の内容
    std::optional<transfer_failure> failure_{};
    /// 一覧の callback が、一覧の取得を打ち切った原因。打ち切っていなければ空
    std::string listing_callback_error_{};
    bool stopped_{};

    std::thread listing_thread_{};
    std::vector<std::thread> pull_threads_{};

    /**
     * @brief The body of the listing thread. It lets no exception out, and turns a failure into the cancellation
     * of the transfer.
     */
    void run_listing_thread() noexcept;

    /**
     * @brief The body of a pull thread. It lets no exception out, and turns a failure into the cancellation of
     * the transfer.
     */
    void run_pull_thread() noexcept;

    /**
     * @brief Receives the whole listing of the blob directory of the source server, and appends the paths of the
     * BLOB files to the list file of the BLOB files.
     * @details It returns no result and changes the state of this object. The sizes of the received BLOB files are
     * added to the total (blob_space_budget_). When the listing completes successfully, it puts the list file of
     * the BLOB files into the state where no more paths are appended (finish). On a failure, it cancels the
     * transfer.
     * It blocks until the listing ends (succeeds or fails). It must be called on the listing thread.
     */
    void list_blob_files();

    /**
     * @brief Receives one chunk of the listing. It adds the sizes of the BLOB files to the total, and appends
     * their paths to the list file of the BLOB files. The entries that are not BLOB files are skipped. It does not
     * throw.
     * @param entries one chunk of the listing
     * @return true to continue the listing. false if the transfer has been cancelled, the capacity is exceeded, or
     * the append fails
     */
    [[nodiscard]] bool append_blob_entries(std::vector<remote_file_entry> const& entries);

    /**
     * @brief Takes the files one by one and pulls them, until no file is left or the transfer is cancelled.
     * @details It returns no result and changes the state of this object. Each time a pull succeeds, it reflects
     * the success in the input queue and the state of the compacted WAL files. If a pull fails, it cancels the
     * transfer.
     * It blocks until no file is left or the transfer is cancelled. It must be called on a pull thread.
     */
    void pull_files();

    /**
     * @brief Takes the next file to pull. If the queue of the files other than the BLOB files is empty, it takes
     * one from the list file of the BLOB files, and may wait for an append.
     * @return the next file. std::nullopt if no file is left or the transfer has been cancelled
     */
    [[nodiscard]] std::optional<pull_item> take_next_item();

    /**
     * @brief Reflects the success of a pull in the input queue and the state of the compacted WAL files.
     * @param item the file whose pull has succeeded
     */
    void apply_pull_success(pull_item const& item);

    /**
     * @brief Makes the state of the compacted WAL files written if it is writing.
     */
    void mark_compacted_files_written();

    /**
     * @brief Cancels the transfer as a failure. It does nothing if the transfer has already been cancelled.
     * @param failure 失敗の内容。最初の失敗のときだけ記録する
     */
    void cancel_as_failure(transfer_failure failure);

    /**
     * @brief Cancels the rest of the transfer: aborts the input queue, makes the state failed, aborts the list
     * file of the BLOB files, and disconnects (接続しているときだけ). Only the one that set cancelled_ calls it, once. It must be called
     * without holding mutex_.
     */
    void cancel_transfers();

    /**
     * @brief Called at the end of a background thread. It decrements the number of the running threads and wakes
     * up those waiting for it.
     */
    void finish_thread();
};

} // namespace limestone::internal
