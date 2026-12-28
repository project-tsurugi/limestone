/*
 * Copyright 2022-2026 Project Tsurugi.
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

#include <limestone/api/datastore.h>
#include <limestone/api/blob_pool.h>

#include <atomic>
#include <array>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <sys/types.h>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <thread>
#include <vector>

#include <boost/filesystem/path.hpp>

#include "blob_file_garbage_collector.h"
#include "blob_file_resolver.h"
#include "compaction_catalog.h"
#include "compaction_settings.h"
#include "blob_pool_impl.h"
#include "compaction_worker_launcher.h"
#include "file_operations.h"
#include "locator/locator_settings.h"
#include "log_transfer_environment.h"
#include "logdir_file_registry.h"
#include "log_transfer_mode.h"
#include "manifest.h"
#include "snapshot_impl.h"
#include "replication/replica_connector.h"
#include "replication/replication_endpoint.h"
#include <replication/replication_config_loader.h>
#include <rdma/rdma_factory.h>
#include <rdma/rdma_receiver_base.h>
#include <rdma/rdma_send_stream_base.h>
#include <rdma/rdma_sender_base.h>
#include <remote_recovery/remote_recovery.h>
#include <remote_recovery/remote_recovery_completion.h>
#include <remote_recovery/startup_file_transfer_client_base.h>
#include <remote_recovery/startup_file_transfer_client_factory.h>
#include <remote_recovery/startup_file_transfer_settings.h>

namespace limestone::api {

using limestone::internal::manifest;
using namespace limestone::replication;    

// Internal implementation class for datastore (Pimpl idiom).
// This header is for internal use only.
class datastore_impl {
public:
    // Default constructor initializes the backup counter to zero.
    datastore_impl();

    // Default destructor.
    ~datastore_impl();

    // Deleted copy and move constructors and assignment operators.
    datastore_impl(const datastore_impl &) = delete;
    datastore_impl &operator=(const datastore_impl &) = delete;
    datastore_impl(datastore_impl &&) = delete;
    datastore_impl &operator=(datastore_impl &&) = delete;

    /**
     * @brief shared state of the WAL rotation mechanism.
     *        The mutex is the single mutex that guards the session active flag
     *        and the rotation status of every channel and the rename-waiting
     *        set. rotate_mutex must not be acquired while holding this mutex.
     */
    struct rotation_state {
        std::mutex mutex;
        std::condition_variable pending_cv;              ///< notified when the rename-waiting set becomes empty
        std::set<log_channel*> pending_channels;         ///< channels waiting for their rename
        std::vector<std::string> renamed_files;          ///< files renamed by channel-side consumption during the current request
        std::atomic<bool> shutdown_requested{false};     ///< tells the rotation waits to give up on shutdown
    };

    /// @brief returns the shared state of the WAL rotation mechanism
    [[nodiscard]] rotation_state& get_rotation_state() noexcept;

    /// @brief sets the test hook fired between the decision and an immediate rename (test-only)
    void set_on_rotate_before_rename_for_test(std::function<void()> hook) noexcept;

    /// @brief sets the test hook fired just before the completion wait starts (test-only)
    void set_on_rotate_before_wait_for_test(std::function<void()> hook) noexcept;

    /// @brief test hook fired on the rotation thread between the decision and an immediate rename (inside the single mutex)
    void on_rotate_before_rename() const;

    /// @brief test hook fired on the rotation thread just before the completion wait starts (inside the single mutex)
    void on_rotate_before_wait() const;

    /// @brief sets the test hook fired after the publish renames and before the catalog commit (test-only)
    void set_on_compaction_after_publish_for_test(std::function<void()> hook) noexcept;

    /// @brief sets the test hook fired after the catalog commit and before the old-generation removal (test-only)
    void set_on_compaction_after_commit_for_test(std::function<void()> hook) noexcept;

    /// @brief test hook fired on the compaction thread after the publish renames and before the catalog commit
    void on_compaction_after_publish() const;

    /// @brief test hook fired on the compaction thread after the catalog commit and before the old-generation removal
    void on_compaction_after_commit() const;

    /// @brief returns the name of the current compacted file; std::nullopt if there is none
    [[nodiscard]] std::optional<std::string> get_current_compacted_file_name() const;

    /// @brief sets the name of the current compacted file
    void set_current_compacted_file_name(std::optional<std::string> file_name);

    /// @brief returns the file_operations used by the datastore and its log channels
    [[nodiscard]] limestone::internal::file_operations& file_ops() const noexcept;

    /// @brief replaces the file_operations used by the datastores created after this call (test-only)
    /// @param ops the file_operations to use. It must be valid until the datastores using it are destroyed. nullptr
    ///        restores the default (real_file_operations)
    static void set_file_operations_for_test(limestone::internal::file_operations* ops) noexcept;

    /// @brief replaces the copy of the values of the environment variables used by the datastores created after
    ///        this call (test-only)
    /// @param environment the copy to use. A datastore copies its content at its construction. It is read at each
    ///        construction, so it must be valid until the replacement is removed. nullptr restores the default
    ///        (reading the environment variables)
    static void set_log_transfer_environment_for_test(
        limestone::internal::log_transfer_environment const* environment) noexcept;

    /// @brief creates the startup file transfer client
    /// @param log_dir the log directory of the server being started
    /// @param settings the connection settings
    /// @return the created instance. If a test has replaced the factory, the one created by that factory
    [[nodiscard]] static std::unique_ptr<limestone::internal::startup_file_transfer_client_base>
    create_startup_file_transfer_client(
        boost::filesystem::path const& log_dir,
        limestone::internal::startup_file_transfer_settings const& settings);

    /// @brief replaces the factory of the startup file transfer client used after this call (test-only)
    /// @param factory the factory to use. It must be valid until the replacement is removed. nullptr restores the
    ///        default (make_startup_file_transfer_client())
    static void set_startup_file_transfer_client_factory_for_test(
        limestone::internal::startup_file_transfer_client_factory* factory) noexcept;

    /// @brief returns whether the mode is the one that starts with the remote recovery
    [[nodiscard]] bool is_remote_recovery() const noexcept;

    /// @brief returns the result of loading the connection settings of the file transfer from the values of the
    ///        environment variables. It is meaningful only in the mode that starts with the remote recovery (in
    ///        the other modes, they are not loaded and the result is a failure)
    [[nodiscard]] limestone::internal::startup_file_transfer_settings_parse_result const&
    get_startup_file_transfer_settings_result() const noexcept;

    /**
     * @brief Removes the list file of the BLOB files, if any, and fsyncs the blob directory.
     * @details A normal startup removes the one that the previous remote recovery left. The remote recovery
     * removes it after the transfer completes.
     * @param location the log directory
     * @throws limestone_io_exception if the removal or the fsync of the blob directory fails
     */
    void remove_blob_list_file(boost::filesystem::path const& location) const;

    /**
     * @brief Begins the remote recovery. Runs on the calling thread until the control files are received and the
     *        lock on the manifest file is acquired.
     * @details The steps are in this order. Verifies that the log directory does not exist or is empty. Creates
     * the log directory if it does not exist. Creates the marker file. Creates the blob directory and its
     * subdirectories. Connects to the source server. Receives the listing directly under the log directory.
     * Pulls the control files. Acquires the lock (flock) on the manifest file. Verifies that the format version
     * of the manifest file matches that of this server.
     * The files whose pulls succeed are registered in the registry of the files in the log directory
     * (file_registry()).
     * It can be called only if get_startup_file_transfer_settings_result() is a success.
     * @param location the log directory
     * @return the listing directly under the log directory of the source server
     * @throws limestone_exception if the log directory is not empty, the connection, the listing or a pull
     *         fails, the listing lacks a control file, the listing has the marker file, another process is using
     *         the log directory, the manifest file cannot be read, or the format version does not match
     * @throws limestone_io_exception if a directory or the marker file cannot be created, or the lock cannot be
     *         acquired
     */
    [[nodiscard]] std::vector<limestone::internal::remote_file_entry> begin_remote_recovery(
        boost::filesystem::path const& location);

    /**
     * @brief Determines the files to transfer, checks the free space, and starts the rest of the transfer on
     *        background threads.
     * @details Starts the listing of the blob directory and the pulls of the WAL files and the files after
     * them, and returns without waiting for them to complete.
     * It can be called only after begin_remote_recovery().
     * @param location the log directory
     * @param root_entries the listing that begin_remote_recovery() returned
     * @param catalog the compaction catalog received
     * @throws limestone_exception if the listing lacks a file registered in the catalog, or the free space is
     *         not enough
     * @throws limestone_io_exception if the free space cannot be obtained, or the list file of the BLOB files
     *         cannot be created
     */
    void start_remote_transfers(boost::filesystem::path const& location,
                                std::vector<limestone::internal::remote_file_entry> const& root_entries,
                                limestone::internal::compaction_catalog const& catalog);

    /**
     * @brief Waits until the pulls of the files that the cursors need to start reading succeed.
     * @details Waits for the pull of the locator file of the compacted WAL file to succeed. If the snapshot file
     * becomes the primary file, it also waits for the pull of the compacted WAL file to succeed.
     * It must be called after start_remote_transfers(), and after the snapshot file and its locator file are
     * created.
     * @param location the log directory
     * @throws limestone_exception if the transfer is cancelled before they succeed, or a locator file is invalid
     * @throws limestone_io_exception if the size of the snapshot file cannot be obtained, or a locator file cannot
     *         be read
     */
    void wait_for_files_required_by_cursors(boost::filesystem::path const& location);

    /**
     * @brief Returns a string that describes why the transfer of the remote recovery was cancelled.
     * @details It must be called after the transfer is cancelled (for instance, after a waiting function of
     * remote_recovery returns false).
     * @return a string with the first failure (the operation, the target and the cause) if the transfer was
     *         cancelled by a failure, or a string that says so if it was cancelled by a stop request (stop())
     */
    [[nodiscard]] std::string remote_transfer_cancellation_message() const;

    /**
     * @brief Returns what is needed to read the compacted WAL file as a file being transferred.
     * @return it, if this is the remote recovery and the state of the compacted WAL files is not written;
     *         nullopt otherwise
     */
    [[nodiscard]] std::optional<limestone::internal::compacted_file_transfer> get_compacted_file_transfer() const;

    /**
     * @brief The values with which the processing of the completion of the remote recovery starts the scans of
     *        the BLOB file GC. It holds the values as of ready().
     */
    struct blob_gc_startup_scan {
        /// whether the BLOB file GC is enabled in the configuration
        bool enabled{};
        /// the object of the BLOB file GC. It must stay alive until the thread that processes the completion ends
        limestone::internal::blob_file_garbage_collector* collector{};
        /// the upper bound of the targets of the GC (the BLOB ID to be issued next)
        blob_id_type boundary{};
        boost::filesystem::path snapshot_file{};
        boost::filesystem::path compacted_file{};
    };

    /**
     * @brief Starts the thread that processes the completion of the remote recovery.
     * @details The thread does the following in this order. Waits for the whole transfer to succeed. Disconnects
     * from the source server. Removes the list file of the BLOB files. Fsyncs the directories that contain the
     * received files (the log directory and the subdirectories of the blob directory). Removes the marker file.
     * Starts the scans of the BLOB file GC. Ends the hold of the start of the compaction worker thread. Records
     * the completion.
     * If the transfer is cancelled, or if any of the steps fails, it records the failure and ends there.
     * Call it only once, at the end of ready() of the remote recovery. The launcher of the compaction worker
     * thread must have been set.
     * @param location the log directory
     * @param scan the values with which the scans of the BLOB file GC are started
     */
    void start_remote_recovery_completion(boost::filesystem::path const& location, blob_gc_startup_scan const& scan);

    /**
     * @brief Waits until the processing of the completion of the remote recovery ends.
     * @details It returns at once if the startup is not the remote recovery, or if it has completed.
     * @throws limestone_exception if the transfer was cancelled, or if the processing of the completion failed
     */
    void wait_for_remote_recovery_completion();

    /**
     * @brief Returns the state of the completion of the remote recovery.
     * @details If the startup is not the remote recovery, the state stays not applicable.
     * @return the state of the completion. Never nullptr
     */
    [[nodiscard]] std::shared_ptr<limestone::internal::remote_recovery_completion> get_remote_recovery_completion()
        const noexcept;

    /**
     * @brief Stops the background threads of the remote recovery (the threads of the transfer and the thread that
     *        processes the completion) and waits for them to end. Does nothing if the remote recovery has not
     *        been begun.
     * @details If it is called before the transfer ends, the remote recovery is recorded as failed. If the
     * transfer has ended, it waits for the processing of the completion to end.
     */
    void stop_remote_recovery();

    /// @brief returns the object that transfers the files in the remote recovery, or nullptr if the remote
    ///        recovery has not been begun
    [[nodiscard]] limestone::internal::remote_recovery* get_remote_recovery() const noexcept;

    /// @brief sets the settings of the sort other than the threads. The datastore sets the checked values at its
    ///        construction
    void set_sort_settings(std::size_t arena_size_bytes, std::size_t merge_fanin,
                           boost::filesystem::path work_dir_parent) noexcept;

    /// @brief the size of the arena per thread of the sort in bytes
    [[nodiscard]] std::size_t sort_arena_size_bytes() const noexcept;

    /// @brief the merge fan-in of the sort
    [[nodiscard]] std::size_t sort_merge_fanin() const noexcept;

    /// @brief the parent directory in which the sort creates its working directory (sorting)
    [[nodiscard]] const boost::filesystem::path& sort_work_dir_parent() const noexcept;

    /// @brief Replaces the settings of the locator file (for tests). They also apply to the snapshot at startup if
    /// set before ready() of the datastore. Do not call it while a compaction is running
    void set_locator_settings_for_test(const limestone::internal::locator_settings& settings) noexcept;

    /// @brief Settings of the locator file (used for the locator files of the snapshot file and the compacted WAL file)
    [[nodiscard]] const limestone::internal::locator_settings& get_locator_settings() const noexcept;

    /// @brief The epoch of the latest GROUP_COMMIT that the replica received from the master and persisted. At
    /// the startup of the replica, it is the durable epoch used as the boundary of the scan. It stays 0 in the
    /// master role
    [[nodiscard]] epoch_id_type get_received_epoch() const noexcept;

    /// @brief Updates the received epoch. Call it after the epoch of GROUP_COMMIT is written to the epoch file
    void set_received_epoch(epoch_id_type epoch) noexcept;

    /// @brief The mutex that serializes the sends on the control channel. GROUP_COMMIT holds it from the send to
    /// the wait for the ACK, and a compaction boundary message holds it during the send
    [[nodiscard]] std::mutex& control_channel_send_mutex() noexcept;

    /**
     * @brief Sends a compaction boundary message to the replica.
     * @details Sends it only on the master of a replication configuration, while a replica is connected. No
     * response is awaited. Does nothing after disable_compaction_boundary_send(). A failed send writes an ERROR
     * log and returns in the TCP mode, and writes a FATAL log and aborts in the RDMA mode (as the send of
     * GROUP_COMMIT does).
     * @param boundary_epoch the boundary epoch of the compaction
     * @param blob_id_boundary the BLOB ID used as the boundary of the BLOB file GC
     * @attention this function is thread-safe.
     */
    void send_compaction_boundary(epoch_id_type boundary_epoch, blob_id_type blob_id_boundary);

    /// @brief Disables the send of a compaction boundary message from now on. No send is in progress when this
    /// function returns
    void disable_compaction_boundary_send();

    /// @brief A compaction boundary received from the master. Used to decide the boundary of the BLOB file GC
    struct compaction_boundary {
        epoch_id_type boundary_epoch{0};   ///< the boundary epoch of the compaction on the master
        blob_id_type blob_id_boundary{0};  ///< the BLOB ID the master used as the boundary of the BLOB file GC
    };

    /// @brief Returns the latest compaction boundary received from the master, or nullopt if none was received
    [[nodiscard]] std::optional<compaction_boundary> get_received_compaction_boundary();

    /// @brief Keeps a compaction boundary received from the master, discarding the one kept before
    void set_received_compaction_boundary(const compaction_boundary& boundary);

    /// @brief Replaces the settings of the compaction and the BLOB file GC. Called at the construction of the
    /// datastore and from tests. Do not call it after the worker thread is started
    void set_compaction_settings(const limestone::internal::compaction_settings& settings) noexcept;

    /// @brief Returns the settings of the compaction and the BLOB file GC
    [[nodiscard]] const limestone::internal::compaction_settings& get_compaction_settings() const noexcept;

    /// @brief Sets the launcher of the online compaction worker thread
    void set_compaction_worker_launcher(std::shared_ptr<limestone::internal::compaction_worker_launcher> launcher) noexcept;

    /// @brief Returns the launcher of the worker thread; empty if not set
    [[nodiscard]] const std::shared_ptr<limestone::internal::compaction_worker_launcher>& get_compaction_worker_launcher() const noexcept;

    /// @brief Creates the marker to set on a snapshot. Returns an empty pointer if the launcher is not set
    [[nodiscard]] std::shared_ptr<limestone::internal::snapshot_use_marker> create_snapshot_use_marker() const;

    // Increments the backup counter. If a compaction is running, waits for it to complete first.
    void increment_backup_counter() noexcept;

    // Decrements the backup counter.
    void decrement_backup_counter() noexcept;

    // Returns true if a backup operation is in progress.
    [[nodiscard]] bool is_backup_in_progress() const noexcept;

    /// @brief Begins the exclusion of the compaction and the BLOB file GC before a backup begins.
    /// If a compaction is running, waits for it to complete. Increments the backup counter and stops a running
    /// GC. Call it before the targets of the backup are enumerated
    /// @param gc the BLOB file garbage collector, or nullptr if there is none
    void start_backup_exclusion(limestone::internal::blob_file_garbage_collector* gc);

    /// @brief Begins the run of a compaction. Does not begin it while a backup is in progress
    /// @return true if begun. The caller that receives true calls end_compaction() after the compaction
    [[nodiscard]] bool try_begin_compaction() noexcept;

    /// @brief Ends the run of a compaction, and lets the backups waiting for its completion begin
    void end_compaction() noexcept;

    // Returns true if a replica exists.
    // In every mode it becomes true when the connection with the replica is established. It is false at the
    // construction
    [[nodiscard]] bool has_replica() const noexcept;

    // Returns true in TCP replication mode with a valid endpoint.
    // It tells whether the settings are to create the connection. It differs from whether the replica is connected
    // (has_replica())
    [[nodiscard]] bool has_tcp_replication_endpoint() const noexcept;

    // Disables the replica.
    void disable_replica() noexcept;

    // Makes the replica exist without establishing the connection with it (test-only)
    void set_replica_exists_for_test() noexcept;

    // Method to open the control channel
    [[nodiscard]] bool open_control_channel();

    // Getter for control_channel_
    [[nodiscard]] std::shared_ptr<replica_connector> get_control_channel() const noexcept;

    /**
     * @brief Sends a group commit message to the replica.
     * @param epoch_id The epoch ID to send.
     * @return Returns true if the message was actually sent; false otherwise.
     *         (If true, you must call wait_for_propagated_group_commit_ack().)
     */
    [[nodiscard]] bool propagate_group_commit(uint64_t epoch_id);

    // Waits for the acknowledgment of the propagated group commit message
    void wait_for_propagated_group_commit_ack();

    /**
     * @brief Checks if replication is configured.
     * @return true if the loaded replication mode is not none, false otherwise.
     */
    [[nodiscard]] bool is_replication_configured() const noexcept;

    /**
     * @brief Returns the result of reading the environment variable of the mode (TSURUGI_LOG_TRANSFER_MODE).
     * @return The mode read, or the reason of the failure.
     */
    [[nodiscard]] internal::log_transfer_mode_parse_result const&
    get_log_transfer_mode_result() const noexcept;

    /**
     * @brief Returns the result of loading the replication configuration from
     *        the environment variables.
     * @return Load result carrying the configuration or the failure reason.
     */
    [[nodiscard]] replication::replication_config_parse_result const&
    get_replication_config_result() const noexcept;

    [[nodiscard]] std::unique_ptr<replication::replica_connector> create_log_channel_connector(datastore &ds, std::uint64_t channel_id);

    /**
     * @brief Registers a newly created log channel.
     *
     * Assigns the next channel id and stores the channel under the internal lock.
     * The factory receives the assigned id and returns the constructed channel.
     *
     * @param factory Callable that constructs the log channel for the given id.
     * @return Reference to the registered log channel.
     */
    log_channel& register_log_channel(
        std::function<std::unique_ptr<log_channel>(std::uint64_t)> const& factory);

    /**
     * @brief Returns the registered log channels.
     * @return Channels indexed by their channel id.
     */
    [[nodiscard]] std::vector<std::unique_ptr<log_channel>> const& log_channels() const noexcept;

    /// @brief Returns a copy of the list of the registered log channels. It reads the list excluding the
    /// registration, so it can be called concurrently with a registration
    [[nodiscard]] std::vector<log_channel*> registered_log_channels();

    /**
     * @brief Registers the RDMA send stream for the given log channel.
     *
     * No-op when RDMA is not enabled or the sender is absent, unless the test
     * stream factory hook is set.
     *
     * @param channel Log channel that receives the stream.
     * @param id Channel id used to acquire the stream.
     */
    void maybe_register_rdma_stream(log_channel& channel, std::size_t id);

    // Getter for the datastore role (master or replica)
    [[nodiscard]] bool is_master() const noexcept;

    // Set the role to replica (switch from master to replica)
    void set_replica_role() noexcept;

    // Getter for REPLICATION_ASYNC_SESSION_CLOSE environment variable presence
    [[nodiscard]] bool is_async_session_close_enabled() const noexcept;

    // Getter for REPLICATION_ASYNC_GROUP_COMMIT environment variable presence
    [[nodiscard]] bool is_async_group_commit_enabled() const noexcept;

    /**
     * @brief Returns whether the mode is RDMA replication and the given size of the send buffer is valid.
     * @return true if it is valid; false if the mode is not RDMA replication.
     */
    [[nodiscard]] bool is_rdma_enabled() const noexcept;

    /**
     * @brief Returns the size of the send buffer of RDMA replication in the number of slots.
     * @return The number of slots if is_rdma_enabled() is true; std::nullopt otherwise.
     */
    [[nodiscard]] std::optional<std::int32_t> rdma_slot_count() const noexcept;

    /**
     * @brief Returns the result of reading the given size of the send buffer
     *        (TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB).
     * @return The result. If the mode is not RDMA replication the size is not read, so ok is false and the reason
     *         is empty.
     */
    [[nodiscard]] const replication::rdma_replication_buffer_size_parse_result&
    get_rdma_replication_buffer_size_result() const noexcept;

    /**
     * @brief Get RDMA sender instance if initialized.
     * @return pointer to RDMA sender or nullptr if not available.
     */
    [[nodiscard]] rdma_sender_base* get_rdma_sender() const noexcept;

    // Getter for migration_info_
    [[nodiscard]] const std::optional<manifest::migration_info>& get_migration_info() const noexcept;

    // Setter for migration_info_
    void set_migration_info(const manifest::migration_info& info) noexcept;

    /**
     * @brief gets the durable epoch read from the epoch files at startup.
     * @return the durable epoch; 0 before the scan of the WAL at startup, or if no epoch file has a value
     */
    [[nodiscard]] epoch_id_type get_startup_durable_epoch() const noexcept;

    /**
     * @brief sets the durable epoch read from the epoch files at startup.
     * @param epoch the durable epoch
     */
    void set_startup_durable_epoch(epoch_id_type epoch) noexcept;

    /**
     * @brief gets the HMAC secret key for BLOB reference tag generation.
     * @return reference to the HMAC secret key.
     */
    [[nodiscard]] const std::array<std::uint8_t, 16>& get_hmac_secret_key() const noexcept;

    /**
     * @brief generates a BLOB reference tag for access control.
     * @param blob_id the BLOB reference.
     * @param transaction_id the transaction ID.
     * @return the generated BLOB reference tag.
     */
    [[nodiscard]] blob_reference_tag_type generate_reference_tag(
            blob_id_type blob_id,
            std::uint64_t transaction_id) const;

    /// @brief returns the registry of the files in the log directory
    [[nodiscard]] limestone::internal::logdir_file_registry& file_registry() noexcept;

    /**
     * @brief Acquires the lock (flock) on the manifest file and keeps its file descriptor.
     * @param location the log directory
     * @throws limestone_exception if another process is using the log directory
     * @throws limestone_io_exception if the lock cannot be acquired for another reason
     */
    void acquire_manifest_lock(boost::filesystem::path const& location);

    /**
     * @brief Releases the lock on the manifest file by closing its file descriptor. Does nothing if the lock is
     *        not held.
     */
    void release_manifest_lock() noexcept;

    /**
     * @brief Creates the log directory and persists its name.
     * @param location the log directory. It must not exist
     * @throws limestone_io_exception if the directory cannot be created, or its parent cannot be synchronized
     */
    void create_log_directory(boost::filesystem::path const& location) const;

    /**
     * @brief Initializes the internal BLOB file resolver, and creates the blob directory and its subdirectories
     *        that do not exist. The names of the created directories are persisted.
     * @param location the log directory
     * @throws limestone_io_exception if a directory cannot be created or synchronized
     */
    void create_blob_directories(boost::filesystem::path const& location);

    /**
     * @brief Initializes the internal BLOB file resolver for this datastore location.
     * @param location datastore location.
     */
    void initialize_blob_file_resolver(boost::filesystem::path const& location);

    /**
     * @brief Returns the internal BLOB file resolver.
     */
    [[nodiscard]] limestone::internal::blob_file_resolver& blob_file_resolver() noexcept;
    [[nodiscard]] limestone::internal::blob_file_resolver const& blob_file_resolver() const noexcept;

    /**
     * @brief Resolves a BLOB ID to its local BLOB file path without datastore ready-state checks.
     * @param blob_id BLOB ID to resolve.
     * @return local BLOB file path.
     */
    [[nodiscard]] boost::filesystem::path resolve_blob_path(blob_id_type blob_id) const noexcept;

    /**
     * @brief Registers a live blob_pool.
     * @param pool the pool to register (used only as an identifier).
     * @param next_blob_id the next_blob_id at the creation of the pool. Every blob_id the pool
     *        hands out is at or above this value.
     */
    void register_live_blob_pool(limestone::internal::blob_pool_impl const* pool, blob_id_type next_blob_id);

    /**
     * @brief Removes a live blob_pool from the registry.
     * @param pool the pool to remove. Does nothing if the pool is not registered.
     */
    void unregister_live_blob_pool(limestone::internal::blob_pool_impl const* pool) noexcept;

    /**
     * @brief Returns the lower bound of the blob_ids that the live blob_pools may hand out.
     * @param next_blob_id the current next_blob_id.
     * @return the minimum of the next_blob_id of each registered pool and the argument. Returns the
     *         argument as it is when no pool is live. No live pool has handed out a blob whose
     *         blob_id is below the returned value.
     */
    [[nodiscard]] blob_id_type get_live_blob_pool_min_next_blob_id(blob_id_type next_blob_id) const;

    // Setter/getter for instance_id
    /**
     * @brief Sets the instance ID for this datastore.
     * @param instance_id The instance ID to store.
     */
    void set_instance_id(std::string_view instance_id);
    /**
     * @brief Returns the instance ID for this datastore.
     * @return The stored instance ID.
     */
    [[nodiscard]] const std::string& instance_id() const noexcept;

    // Setter/getter for db_name
    /**
     * @brief Sets the database name for this datastore.
     * @param db_name The database name to store.
     */
    void set_db_name(std::string_view db_name);
    /**
     * @brief Returns the database name for this datastore.
     * @return The stored database name.
     */
    [[nodiscard]] const std::string& db_name() const noexcept;

    // Setter/getter for pid
    /**
     * @brief Sets the process ID for this datastore.
     * @param pid The process ID to store.
     */
    void set_pid(pid_t pid) noexcept;
    /**
     * @brief Returns the process ID for this datastore.
     * @return The stored process ID.
     */
    [[nodiscard]] pid_t pid() const noexcept;

    /**
     * @brief Sets a custom group commit sender for tests.
     * @param sender The sender function(epoch_id) used to simulate group commit sending.
     *               The function must return true on success and false on failure.
     */
    void set_group_commit_sender_for_tests(std::function<bool(uint64_t)> const& sender);
    /**
     * @brief Initialize RDMA sender using slot count and remote DMA address.
     * @param slot_count requested RDMA slot count.
     * @param remote_dma_address DMA address received from replica.
     * @return true on success; false if RDMA sender initialization fails.
     */
    bool initialize_rdma_sender(uint32_t slot_count, uint64_t remote_dma_address);

    /**
     * @brief Initialize the RDMA ACK receiver.
     *
     * Creates the ACK receiver instance and calls initialize() so its DMA
     * address can be exposed to the replica via the handshake start payload.
     * The ACK receiver stays in the SETUP phase here; binding to the data
     * sender via finalize_channel_setup_with_sender is handled separately later.
     *
     * @param slot_count requested RDMA slot count.
     * @return DMA address of the ACK receive buffer, or std::nullopt on failure.
     */
    [[nodiscard]] std::optional<std::uint64_t> initialize_rdma_ack_receiver(
        std::uint32_t slot_count);

    /**
     * @brief Shut down the RDMA ACK receiver if initialized.
     * @return true on success or when the receiver is absent; false on failure.
     */
    bool shutdown_rdma_ack_receiver() noexcept;

    /**
     * @brief Establish control channel connection.
     * @return true on success.
     */
    bool connect_control_channel();

    /**
     * @brief Send session begin and validate ACK.
     * @return true on success.
     */
    bool send_session_begin();

    /**
     * @brief Establishes the RDMA session with the replica via the handshake daemon.
     *
     * Initializes the RDMA ACK receiver, exchanges the session parameters and DMA
     * addresses through the handshake, initializes the RDMA data sender, registers
     * the send streams of every log channel and of the control channel, finalizes
     * the channel setup, and completes the remaining handshake steps.
     *
     * Data channels take ids 0 .. N - 1 where N is the number of registered log
     * channels, and the control channel takes id N.
     *
     * @return true on success; false on failure.
     */
    [[nodiscard]] bool establish_rdma_session();

    /**
     * @brief Establishes the TCP replication control channel with the replica.
     * @return true on success; false on failure.
     */
    [[nodiscard]] bool establish_tcp_control_channel();

    /**
     * @brief Returns the control channel send stream acquired at session establishment.
     * @return Pointer to the stream, or nullptr when the RDMA session is not established.
     */
    [[nodiscard]] rdma_send_stream_base* get_rdma_control_send_stream() const noexcept;

    /**
     * @brief Releases the RDMA send streams distributed to the log channels.
     */
    void release_rdma_send_streams() noexcept;

    /**
     * @brief Shut down RDMA sender if initialized.
     * @return true on success or when sender is absent; false if shutdown fails.
     */
    bool shutdown_rdma_sender() noexcept;

    /**
     * @brief Test hook to inject RDMA sender instance.
     * @param sender RDMA sender ownership to set for testing.
     * @note Test-only; do not use in production code.
     */
    void set_rdma_sender_for_test(std::unique_ptr<rdma_sender_base> sender) noexcept;

    /**
     * @brief Test hook to override replica connector factory for log channels.
     * @param factory factory function to create replica_connector for testing.
     * @note Test-only; do not use in production code.
     */
    void set_log_channel_connector_factory_for_test(
        std::function<std::unique_ptr<replication::replica_connector>()> factory) noexcept;

    /**
     * @brief Test hook to override RDMA send stream acquisition.
     * @param factory factory returning RDMA send stream acquire result.
     * @note Test-only; do not use in production code.
     */
    void set_rdma_stream_factory_for_test(
        std::function<rdma_sender_base::stream_acquire_result(std::uint16_t)> factory) noexcept;

    /**
     * @brief Test hook to inject the RDMA control channel send stream.
     * @param stream Control channel send stream ownership to set for testing.
     * @note Test-only; do not use in production code.
     */
    void set_rdma_control_send_stream_for_test(
        std::unique_ptr<rdma_send_stream_base> stream) noexcept;

    /**
     * @brief Factory function used by establish_rdma_session() to create the
     *        handshake connector.
     *
     * @param daemon_socket_path Filesystem path of the daemon's UNIX domain socket,
     *        forwarded from the replication configuration.
     * @param operation_timeout Upper bound a blocking handshake call waits, forwarded
     *        from establish_rdma_session().
     * @return handshake_connector_create_result; instance is non-null on success.
     */
    using handshake_connector_factory =
        std::function<handshake_connector_create_result(
            std::string const& daemon_socket_path,
            std::chrono::milliseconds operation_timeout)>;

    /**
     * @brief Factory function used by initialize_rdma_ack_receiver() to create the
     *        ACK receiver.
     *
     * @param slot_count requested RDMA slot count, forwarded from the caller.
     * @return Newly created rdma_receiver_base instance, transferred to the caller.
     */
    using rdma_ack_receiver_factory =
        std::function<std::unique_ptr<rdma_receiver_base>(std::uint32_t slot_count)>;

    /**
     * @brief Factory function used by initialize_rdma_sender() to create the
     *        data sender.
     *
     * @param slot_count requested RDMA slot count, forwarded from the caller.
     * @return Newly created rdma_sender_base instance, transferred to the caller.
     */
    using rdma_data_sender_factory =
        std::function<std::unique_ptr<rdma_sender_base>(std::uint32_t slot_count)>;

    /**
     * @brief Test hook to override the factory used by establish_rdma_session()
     *        for the handshake connector.
     *
     * When unset, establish_rdma_session() falls back to make_handshake_connector().
     *
     * @note Test-only; do not use in production code.
     */
    void set_handshake_connector_factory_for_test(
        handshake_connector_factory factory) noexcept;

    /**
     * @brief Test hook to override the factory used by initialize_rdma_ack_receiver()
     *        for the ACK receiver.
     *
     * When unset, initialize_rdma_ack_receiver() falls back to make_rdma_ack_receiver().
     *
     * @note Test-only; do not use in production code.
     */
    void set_rdma_ack_receiver_factory_for_test(
        rdma_ack_receiver_factory factory) noexcept;

    /**
     * @brief Test hook to override the factory used by initialize_rdma_sender()
     *        for the data sender.
     *
     * When unset, initialize_rdma_sender() falls back to make_rdma_data_sender().
     *
     * @note Test-only; do not use in production code.
     */
    void set_rdma_data_sender_factory_for_test(
        rdma_data_sender_factory factory) noexcept;

private:
    /**
     * @brief Verifies that the format version of the manifest file received matches that of this server.
     * @param location the log directory
     * @throws limestone_exception if the manifest file cannot be read, or the format version does not match
     */
    void verify_remote_manifest(boost::filesystem::path const& location) const;

    /**
     * @brief The body of the thread that processes the completion. It lets no exception out, and records the
     *        result in the state of the completion.
     * @param location the log directory
     * @param scan the values with which the scans of the BLOB file GC are started
     */
    void run_remote_recovery_completion(boost::filesystem::path const& location,
                                        blob_gc_startup_scan const& scan) noexcept;

    /**
     * @brief Does the steps of the processing of the completion of the remote recovery, in order.
     * @details It must be called after the whole transfer has completed successfully.
     * @param location the log directory
     * @param scan the values with which the scans of the BLOB file GC are started
     * @throws limestone_exception if the disconnection fails
     * @throws limestone_io_exception if the removal of the list file of the BLOB files, an fsync, or the removal
     *         of the marker file fails
     */
    void complete_remote_recovery(boost::filesystem::path const& location, blob_gc_startup_scan const& scan);

    [[nodiscard]] limestone::internal::blob_file_resolver& require_blob_file_resolver() noexcept;
    [[nodiscard]] limestone::internal::blob_file_resolver const& require_blob_file_resolver() const noexcept;

    // Shared state of the WAL rotation mechanism.
    rotation_state rotation_state_;

    // the default file_operations, and the one to use (the one given by set_file_operations_for_test in tests)
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
    static inline limestone::internal::file_operations* file_ops_for_test_ = nullptr;
    limestone::internal::real_file_operations real_file_ops_{};
    limestone::internal::file_operations* file_ops_{
        file_ops_for_test_ != nullptr ? file_ops_for_test_ : &real_file_ops_};

    // Test hooks of the rotation mechanism (no-op when unset).
    std::function<void()> on_rotate_before_rename_;
    std::function<void()> on_rotate_before_wait_;

    // Test hooks at the phase boundaries of the online compaction (no-op when unset).
    std::function<void()> on_compaction_after_publish_;
    std::function<void()> on_compaction_after_commit_;

    // Synchronized copy of the current compacted file name. The in-memory state of the
    // compaction catalog is not thread-safe, so only this value, which is read across
    // threads, is kept as a copy. It is updated after the catalog is loaded at startup
    // and right after a compaction commits.
    mutable std::mutex current_compacted_file_name_mutex_;
    std::optional<std::string> current_compacted_file_name_{};

    // Settings of the sort (the threads are recover_max_parallelism_ of the datastore). Set at the construction of
    // the datastore and never changed afterwards
    std::size_t sort_arena_size_bytes_{};
    std::size_t sort_merge_fanin_{};
    boost::filesystem::path sort_work_dir_parent_{};

    // Settings of the locator file. They keep the defaults, and only tests replace them
    limestone::internal::locator_settings locator_settings_{};

    // The received epoch of the replica. Written by the receive thread and read by the online compaction worker
    std::atomic<epoch_id_type> received_epoch_{0};

    // Serializes the sends on the control channel. The senders are the threads that send GROUP_COMMIT and the
    // online compaction worker, which sends a compaction boundary message
    std::mutex mtx_control_channel_send_{};
    // Whether the send of a compaction boundary message is disabled. Protected by mtx_control_channel_send_
    bool compaction_boundary_send_disabled_{false};

    // The latest compaction boundary the replica received from the master. Written by the receive thread and
    // read by the online compaction worker. The two values are read and written as a pair, so a mutex protects
    // them. It is not persisted
    std::mutex mtx_received_compaction_boundary_{};
    std::optional<compaction_boundary> received_compaction_boundary_{};

    // The settings of the compaction and the BLOB file GC. Decided at the construction of the datastore; only
    // tests replace them
    limestone::internal::compaction_settings compaction_settings_{};

    // Makes the start of the online compaction worker and the shutdown exclude each other. Shared with the
    // markers of the snapshots
    std::shared_ptr<limestone::internal::compaction_worker_launcher> compaction_worker_launcher_{};

    // Atomic counter for tracking active backup operations.
    std::atomic<int> backup_counter_;
    // Makes a backup and a compaction exclude each other. The increment of the backup counter, and the reads and
    // writes of the flag of a running compaction, are done under this mutex
    std::mutex mtx_backup_compaction_{};
    std::condition_variable cv_backup_compaction_{};
    bool compaction_running_{false};
    std::atomic<bool> replica_exists_;

    // Role flag (true = master, false = replica)
    bool is_master_ = true;

    // Private field to hold the control channel
    std::shared_ptr<replica_connector> control_channel_;

    // Log channels registered via register_log_channel(). Registration is separated
    // from the lock-free read scans (update_min_epoch_id(), backup, ...) as
    // follows: on the master, registration completes before ready() and the scans run
    // only afterwards. On a replica, registration also happens at runtime (TCP on a
    // LOG_CHANNEL_CREATE, RDMA through create_channel() during establishment), but the
    // scanning operations are either master-only or never reach the scan thanks to the
    // early return in update_min_epoch_id() (epoch_id_switched_ stays 0 on a replica).
    // A rotation also runs on the replica, so it does not use the lock-free scan; it reads the list excluding
    // the registration, with registered_log_channels().
    std::vector<std::unique_ptr<log_channel>> log_channels_;

    // Next log channel id to assign.
    std::atomic_uint64_t log_channel_id_{};

    // Guards log_channels_ and log_channel_id_ during registration.
    std::mutex mtx_channel_{};

    // The factory of the startup file transfer client that a test has set. nullptr if it is not replaced
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
    static inline limestone::internal::startup_file_transfer_client_factory*
        startup_file_transfer_client_factory_for_test_ = nullptr;

    // The copy of the values of the environment variables. If a test has replaced it, its content is used. This is
    // the only place that reads the environment variables.
    // It is declared before the members below because it initializes them
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
    static inline limestone::internal::log_transfer_environment const* log_transfer_environment_for_test_ = nullptr;
    limestone::internal::log_transfer_environment log_transfer_environment_{
        log_transfer_environment_for_test_ != nullptr
            ? *log_transfer_environment_for_test_
            : limestone::internal::read_log_transfer_environment()};

    // The given mode. It is declared before replication_endpoint_ and replication_config_result_ because it
    // initializes them
    internal::log_transfer_mode_parse_result log_transfer_mode_result_{
        internal::parse_log_transfer_mode(log_transfer_environment_.log_transfer_mode)};

    // Replication endpoint to retrieve connection info.
    // The value of the endpoint is given only in TCP replication mode. replication_endpoint resolves the host name
    // at its construction, so in the other modes the value is not interpreted even if it is set
    replication::replication_endpoint replication_endpoint_{
        log_transfer_mode_result_.mode == internal::log_transfer_mode::replication_tcp
            ? log_transfer_environment_.tcp_endpoint
            : std::nullopt};

    // Replication mode and RDMA handshake settings loaded from the environment
    replication::replication_config_parse_result replication_config_result_{
        replication::load_replication_config_from_environment(
            log_transfer_environment_, log_transfer_mode_result_.mode)};

    // The connection settings of the file transfer. They are loaded only in the mode that starts with the remote
    // recovery
    limestone::internal::startup_file_transfer_settings_parse_result startup_file_transfer_settings_result_{
        log_transfer_mode_result_.mode == internal::log_transfer_mode::remote_recovery_rdma
            ? limestone::internal::load_startup_file_transfer_settings(log_transfer_environment_)
            : limestone::internal::startup_file_transfer_settings_parse_result{}};

    // Environment variable flags
    bool async_session_close_enabled_;
    bool async_group_commit_enabled_;
    std::optional<std::int32_t> rdma_slot_count_;
  
    // Migration info for the manifest
    std::optional<manifest::migration_info> migration_info_;

    // the durable epoch read from the epoch files at startup
    epoch_id_type startup_durable_epoch_{0};

    // HMAC secret key for BLOB reference tag generation (16 bytes)
    std::array<std::uint8_t, 16> hmac_secret_key_{};

    std::string instance_id_{"instance_id_not_set"};
    std::string db_name_{"db_name_not_set"};
    pid_t pid_{0};
    std::function<bool(uint64_t)> group_commit_sender_for_tests_{};

    /**
     * @brief generates HMAC secret key for BLOB reference tag generation.
     */
    void generate_hmac_secret_key();

    /**
     * @brief In RDMA replication mode, reads the given size of the send buffer and decides the number of slots.
     */
    void initialize_rdma_slots();

    // The result of reading the given size of the send buffer. It is read only in RDMA replication mode
    replication::rdma_replication_buffer_size_parse_result rdma_replication_buffer_size_result_{};

    // RDMA sender owned by master for RDMA replication path.
    std::unique_ptr<rdma_sender_base> rdma_sender_{};

    // RDMA receiver owned by master for receiving RDMA ACK frames from the replica.
    std::unique_ptr<rdma_receiver_base> ack_receiver_{};

    // Send stream of the control channel; acquired at session establishment and
    // carrying the GROUP_COMMIT messages in RDMA mode.
    std::unique_ptr<rdma_send_stream_base> rdma_control_send_stream_{};

    /**
     * @brief Sends a group commit message over the RDMA control channel.
     * @param epoch_id The epoch ID to send.
     * @return true if the message was submitted; false when the control channel
     *         send stream is not initialized.
     */
    [[nodiscard]] bool propagate_group_commit_rdma(uint64_t epoch_id);

    // Test hook: factory to override log channel connector creation.
    std::function<std::unique_ptr<replication::replica_connector>()> log_channel_connector_factory_for_test_{};

    // Test hook: factory to override RDMA stream acquisition.
    std::function<rdma_sender_base::stream_acquire_result(std::uint16_t)> rdma_stream_factory_for_test_{};

    // Test hook: factory to override handshake connector creation.
    handshake_connector_factory handshake_connector_factory_for_test_{};

    // Test hook: factory to override RDMA ACK receiver creation.
    rdma_ack_receiver_factory rdma_ack_receiver_factory_for_test_{};

    // Test hook: factory to override RDMA data sender creation.
    rdma_data_sender_factory rdma_data_sender_factory_for_test_{};

    // Resolver for local BLOB file paths. Owned by datastore_impl so internal
    // replication/restore paths can resolve paths without using public APIs.
    std::unique_ptr<limestone::internal::blob_file_resolver> blob_file_resolver_{};

    // The registry of the files in the log directory
    limestone::internal::logdir_file_registry file_registry_{};

    // File descriptor for file lock (flock) on the manifest file
    int fd_for_flock_{-1};

    // The object that transfers the files in the remote recovery. Empty if the remote recovery has not been begun.
    // It registers the files whose pulls succeed in file_registry_, so it is declared after file_registry_ (and
    // destroyed before it)
    std::unique_ptr<limestone::internal::remote_recovery> remote_recovery_{};

    // The size of the compacted WAL file received in the listing of the source server. Empty if there is no
    // compacted WAL file to transfer
    std::optional<std::uint64_t> remote_compacted_file_size_{};

    // the state of the completion of the remote recovery. The cursors obtained from a snapshot also hold it, so
    // it is shared by shared_ptr
    const std::shared_ptr<limestone::internal::remote_recovery_completion> remote_recovery_completion_{
        std::make_shared<limestone::internal::remote_recovery_completion>()};

    // the thread that processes the completion of the remote recovery. stop_remote_recovery() waits for it to end
    std::thread remote_recovery_completion_thread_{};

    // The live blob_pools and the next_blob_id at the creation of each. The blob GC at
    // online compaction takes the minimum of these values as its boundary and considers
    // only the blobs below it for deletion, because a blob at or above it may have been
    // handed out by a live pool (and not have appeared in the WAL yet).
    // The key is used only as an identifier and is never dereferenced.
    mutable std::mutex live_blob_pools_mutex_;
    std::map<limestone::internal::blob_pool_impl const*, blob_id_type> live_blob_pools_;
};

}  // namespace limestone::api
