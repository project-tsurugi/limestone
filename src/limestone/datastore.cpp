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
#include <thread>
#include <unistd.h>
#include <chrono>
#include <iomanip>
#include <stdexcept>
#include <future>
#include <cerrno>
#include <cstring>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <map>
#include <string_view>

#include <boost/filesystem/fstream.hpp>

#include <glog/logging.h>
#include <limestone/logging.h>
#ifdef ENABLE_ALTIMETER
#include <altimeter/event/constants.h>
#include <altimeter/log_item.h>
#include <altimeter/logger.h>
#endif
#include "logging_helper.h"
#include "limestone_exception_helper.h"

#include <limestone/api/datastore.h>
#include "internal.h"
#include "log_entry/log_entry.h"
#include "online_compaction.h"
#include "compaction_catalog.h"
#include "compaction_config_loader.h"
#include "compaction_options.h"
#include "compaction_trigger.h"
#include "compaction_worker_launcher.h"
#include "locator/locator_format.h"
#include "sort/sort_buffer.h"
#include "sort/sort_settings.h"
#include "blob_file_resolver.h"
#include "blob_pool_impl.h"
#include "blob_file_garbage_collector.h"
#include "blob_file_gc_snapshot.h"
#include "blob_file_scanner.h"
#include "datastore_impl.h"
#include "manifest.h"
#include "remote_recovery/remote_recovery_marker.h"
#include "log_channel_impl.h"
#include "dblog_scan.h"
#include "snapshot_impl.h"

namespace {

using namespace limestone;
using namespace limestone::api;

enum class file_write_mode {
    append,
    overwrite
};

void write_epoch_to_file_internal(const std::string& file_path, epoch_id_type epoch_id, file_write_mode mode) {
    const char* fopen_mode = (mode == file_write_mode::append) ? "a" : "w";
    std::unique_ptr<FILE, void (*)(FILE*)> file_ptr(fopen(file_path.c_str(), fopen_mode), [](FILE* fp) {
        if (fp) {
            if (fclose(fp) != 0) { // NOLINT(cppcoreguidelines-owning-memory)
                LOG_AND_THROW_IO_EXCEPTION("fclose failed", errno);
            }
        }
    });  
    if (!file_ptr) {
        LOG_AND_THROW_IO_EXCEPTION("fopen failed for file: " + file_path, errno);
    }

    log_entry::durable_epoch(file_ptr.get(), epoch_id);

    if (fflush(file_ptr.get()) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fflush failed for file: " + file_path, errno);
    }
    if (fsync(fileno(file_ptr.get())) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fsync failed for file: " + file_path, errno);
    }
}

/**
 * @brief The mark of a running compaction. Ends the run of the compaction when it is destroyed.
 */
class compaction_running_mark {
public:
    explicit compaction_running_mark(datastore_impl& impl) noexcept : impl_(impl) {}
    ~compaction_running_mark() noexcept { impl_.end_compaction(); }
    compaction_running_mark(const compaction_running_mark&) = delete;
    compaction_running_mark& operator=(const compaction_running_mark&) = delete;
    compaction_running_mark(compaction_running_mark&&) = delete;
    compaction_running_mark& operator=(compaction_running_mark&&) = delete;

private:
    datastore_impl& impl_;
};

} // namespace


namespace limestone::api {
using namespace limestone::internal;

datastore::datastore() noexcept: impl_(std::make_unique<datastore_impl>()) {
    impl_->set_pid(::getpid());
}


datastore::datastore(configuration const& conf) : location_(conf.get_data_location()), impl_(std::make_unique<datastore_impl>()) { // NOLINT(readability-function-cognitive-complexity)
    try {
        impl_->set_instance_id(conf.get_instance_id());
        impl_->set_db_name(conf.get_db_name());
        impl_->set_pid(::getpid());
        internal::log_transfer_mode_parse_result const& mode_result = impl_->get_log_transfer_mode_result();
        if (!mode_result.ok) {
            std::string err_msg = "invalid log transfer mode: " + mode_result.error_message;
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        const bool remote_recovery = impl_->is_remote_recovery();
        if (remote_recovery && !impl_->get_startup_file_transfer_settings_result().ok) {
            std::string err_msg = "invalid startup file transfer settings: "
                + impl_->get_startup_file_transfer_settings_result().error_message;
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        auto const& repl_result = impl_->get_replication_config_result();
        if (!repl_result.ok) {
            std::string err_msg = "invalid replication configuration: " + repl_result.error_message;
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        if (repl_result.config.mode() == replication::replication_mode::rdma
            && !impl_->get_rdma_replication_buffer_size_result().ok) {
            std::string err_msg = "invalid RDMA replication buffer size: "
                + impl_->get_rdma_replication_buffer_size_result().error_message;
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        // the items of the settings of the sort that are not set are filled in with the defaults of sort_settings
        constexpr std::size_t mib = std::size_t{1024} * 1024;
        const sort_settings sort_defaults{};
        const int sort_threads = conf.get_recover_max_parallelism().value_or(sort_defaults.threads);
        const std::size_t sort_arena_size_mb = conf.get_sort_arena_size_mb().value_or(sort_defaults.arena_size_bytes / mib);
        const std::size_t sort_merge_fanin = conf.get_sort_merge_fanin().value_or(sort_defaults.merge_fanin);
        // recover_max_parallelism is the number of threads of the sort; a value below 1 is a misconfiguration. It is
        // checked before the lock of the log directory is taken (a throw after that would not release the lock)
        if (sort_threads < 1) {
            std::string err_msg = "recover_max_parallelism must be at least 1: " + std::to_string(sort_threads);
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        // The settings of the sort are checked before the lock as well. The upper bound of the arena is that of
        // sort_buffer (4 GiB)
        constexpr std::size_t max_sort_arena_size_mb = sort_buffer::max_arena_size_bytes / mib;
        if (sort_arena_size_mb < 1 || sort_arena_size_mb > max_sort_arena_size_mb) {
            std::string err_msg = "sort_arena_size_mb must be between 1 and " + std::to_string(max_sort_arena_size_mb)
                                  + ": " + std::to_string(sort_arena_size_mb);
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        if (sort_merge_fanin < 2) {
            std::string err_msg = "sort_merge_fanin must be at least 2: " + std::to_string(sort_merge_fanin);
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        boost::system::error_code sort_work_dir_error;
        if (! conf.get_sort_work_dir().empty()
            && ! boost::filesystem::is_directory(conf.get_sort_work_dir(), sort_work_dir_error)) {
            std::string err_msg = "sort_work_dir is not an existing directory: " + conf.get_sort_work_dir().string();
            LOG_LP(ERROR) << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        impl_->set_sort_settings(sort_arena_size_mb * mib, sort_merge_fanin,
                                 conf.get_sort_work_dir().empty() ? location_ : conf.get_sort_work_dir());
        LOG(INFO) << "/:limestone:config:datastore setting the sort: arena size = " << sort_arena_size_mb
                  << " MiB, merge fanin = " << sort_merge_fanin
                  << ", work dir = " << impl_->sort_work_dir_parent().string();
        // The settings of the compaction and the BLOB file GC. The items not set are filled in with the defaults
        // of compaction_settings
        limestone::internal::compaction_settings auto_compaction{};
        std::optional<std::size_t> auto_compaction_threshold_mb = conf.get_auto_compaction_threshold_mb();
        std::optional<bool> auto_compaction_delete_detached = conf.get_auto_compaction_delete_detached();
        std::optional<bool> blob_gc = conf.get_blob_gc();
        // Provisional: when an item is not set in the configuration, read the environment variables. Remove this
        // once the upper layer passes the values of the configuration file to the configuration. The environment
        // variables are not read when all the three items are set
        if (! auto_compaction_threshold_mb.has_value() || ! auto_compaction_delete_detached.has_value()
            || ! blob_gc.has_value()) {
            const limestone::internal::compaction_config_parse_result env_result =
                limestone::internal::load_compaction_config_from_environment();
            if (! env_result.ok) {
                std::string err_msg = "invalid auto compaction configuration: " + env_result.error_message;
                LOG_LP(ERROR) << err_msg;
                throw limestone_exception(exception_type::initialization_failure, err_msg);
            }
            if (! auto_compaction_threshold_mb.has_value()) {
                auto_compaction_threshold_mb = env_result.config.threshold_mb;
            }
            if (! auto_compaction_delete_detached.has_value()) {
                auto_compaction_delete_detached = env_result.config.delete_detached;
            }
            if (! blob_gc.has_value()) {
                blob_gc = env_result.config.blob_gc;
            }
        }
        if (auto_compaction_threshold_mb.has_value()) {
            const std::size_t threshold_mb = auto_compaction_threshold_mb.value();
            if (threshold_mb > std::numeric_limits<std::uint64_t>::max() / mib) {
                std::string err_msg = "auto_compaction_threshold_mb is too large: " + std::to_string(threshold_mb);
                LOG_LP(ERROR) << err_msg;
                throw limestone_exception(exception_type::initialization_failure, err_msg);
            }
            auto_compaction.threshold_bytes = std::uint64_t{threshold_mb} * mib;
        }
        auto_compaction.delete_detached = auto_compaction_delete_detached.value_or(auto_compaction.delete_detached);
        auto_compaction.blob_gc = blob_gc.value_or(auto_compaction.blob_gc);
        impl_->set_compaction_settings(auto_compaction);
        LOG(INFO) << "/:limestone:config:datastore setting the auto compaction: threshold = "
                  << auto_compaction.threshold_bytes / mib << " MiB"
                  << (auto_compaction.threshold_bytes == 0 ? " (disabled)" : "")
                  << ", delete detached = " << (auto_compaction.delete_detached ? "true" : "false")
                  << ", blob gc = " << (auto_compaction.blob_gc ? "true" : "false");
        LOG(INFO) << "/:limestone:config:datastore setting log location = " << location_.string();
        // checked before the log directory is created, initialized or locked
        internal::remote_recovery_marker::verify_absent(location_, impl_->file_ops());
        boost::system::error_code error;
        const bool result_check = boost::filesystem::exists(location_, error);
        boost::filesystem::path manifest_path = boost::filesystem::path(location_) / std::string(internal::manifest::file_name);
        boost::filesystem::path compaction_catalog_path= boost::filesystem::path(location_) / compaction_catalog::get_catalog_filename();
        // the listing directly under the log directory of the source server, received in the remote recovery
        std::vector<internal::remote_file_entry> remote_root_entries{};
        if (remote_recovery) {
            // the manifest file is not created; the one received from the source server is used. The lock (flock)
            // is acquired and the format version is verified here as well
            remote_root_entries = impl_->begin_remote_recovery(location_);
        } else if (!result_check || error) {
            impl_->create_log_directory(location_);
            internal::setup_initial_logdir(location_);
            impl_->file_registry().add(manifest_path);
        } else {
            int count = 0;
            // use existing log-dir
            for (const boost::filesystem::path& p : boost::filesystem::directory_iterator(location_)) {
                if (!boost::filesystem::is_directory(p)) {
                    count++;
                    impl_->file_registry().add(p);
                }
            }
            if (count == 0) {
                internal::setup_initial_logdir(location_);
                impl_->file_registry().add(manifest_path);
            }
        }

        // in the remote recovery, begin_remote_recovery() has acquired the lock (flock). The format version is
        // not migrated
        if (!remote_recovery) {
            impl_->acquire_manifest_lock(location_);
            // removed after the lock is acquired, so that a log directory another process is using is not modified
            impl_->remove_blob_list_file(location_);

            auto migration_info = internal::check_and_migrate_logdir_format(location_);
            impl_->set_migration_info(migration_info);
        }

        impl_->file_registry().add(compaction_catalog_path);
        compaction_catalog_ = std::make_unique<compaction_catalog>(compaction_catalog::from_catalog_file(location_));

        // Orphan removal: a compaction output that the catalog does not record (the
        // compacted and carry files of any generation, including the unnamed
        // generation-0 form, and a ".prev" remnant of the retired backup scheme) is an
        // orphan and is removed. A crash between the publish and the commit leaves the
        // new generation as orphans, and a crash between the commit and the removal
        // leaves the old generation as orphans; both resolve uniquely here. If an
        // orphan reached the snapshot input, an unrecorded compacted file would be read
        // as an ordinary WAL and, having no remove entries, would resurrect deleted
        // records. The removal therefore has to precede the scan and the snapshot
        // construction.
        // not done in the remote recovery (the log directory has only the control files at this point)
        if (!remote_recovery) {
            for (const boost::filesystem::path& removed_orphan :
                 internal::remove_orphan_compaction_files(location_, *compaction_catalog_)) {
                impl_->file_registry().subtract(removed_orphan);
            }
        }

        // Clean up the outputs a crash during the write phase left in the temporary
        // directory. Its content is by definition unpublished (not recorded by the
        // catalog) and never appears directly under the log directory, so it cannot
        // affect the data. A failure therefore does not stop the startup (leaving the
        // remnants only leaks disk space).
        // not done in the remote recovery
        if (!remote_recovery) {
            boost::system::error_code temp_cleanup_error;
            boost::filesystem::remove_all(location_ / compaction_catalog::get_compaction_temp_dirname(), temp_cleanup_error);
            if (temp_cleanup_error) {
                LOG_LP(WARNING) << "failed to clean up the compaction temporary directory '"
                                << (location_ / compaction_catalog::get_compaction_temp_dirname()).string()
                                << "': " << temp_cleanup_error.message();
            }
        }

        // Verify consistency between the compaction catalog and the WAL files.
        // A file registered in the catalog but missing from disk cannot be opened
        // by a cursor. Fail fast instead of corrupting data silently.
        // (The converse case, a compaction output on disk that the catalog does not
        // record, is resolved by the orphan removal above.)
        // Not done in the remote recovery: the files registered in the catalog have not arrived yet. That the
        // listing of the source server has them is checked when the files to transfer are determined
        if (!remote_recovery) {
            // At most one compacted file may be registered.
            // get_current_compacted_file_name() relies on this check and returns the
            // first record.
            if (compaction_catalog_->get_compacted_files().size() > 1) {
                std::string err_msg = "compaction catalog is inconsistent: multiple compacted files are recorded, log directory: "
                    + location_.string();
                LOG(ERROR) << "/:limestone:config:datastore " << err_msg;
                throw limestone_exception(exception_type::initialization_failure, err_msg);
            }

            // Every compacted file registered in the catalog must exist on disk.
            // A cursor opens the compacted file named by the catalog rather than
            // falling back implicitly on its presence, so a missing file must be
            // rejected here. The carry file recorded by the catalog is verified to
            // exist in the same way: it is part of the snapshot input at startup, so a
            // missing carry would silently lose the snippets beyond the boundary.
            std::vector<std::string> recorded_files;
            for (auto const& info : compaction_catalog_->get_compacted_files()) {
                recorded_files.push_back(info.get_file_name());
            }
            const std::optional<std::string>& carry_file = compaction_catalog_->get_carry_file();
            if (carry_file.has_value()) {
                recorded_files.push_back(carry_file.value());
            }
            for (auto const& recorded_file : recorded_files) {
                boost::filesystem::path recorded_path = location_ / recorded_file;
                boost::system::error_code recorded_exists_error;
                bool recorded_exists = boost::filesystem::exists(recorded_path, recorded_exists_error);
                if (recorded_exists_error && recorded_exists_error != boost::system::errc::no_such_file_or_directory) {
                    std::string err_msg = "failed to check existence of the compacted file '"
                        + recorded_path.string() + "': " + recorded_exists_error.message();
                    LOG(ERROR) << "/:limestone:config:datastore " << err_msg;
                    throw limestone_exception(exception_type::initialization_failure, err_msg);
                }
                if (!recorded_exists) {
                    std::string err_msg = "compaction catalog is inconsistent: the file '"
                        + recorded_file
                        + "' is registered in the catalog but does not exist, log directory: " + location_.string();
                    LOG(ERROR) << "/:limestone:config:datastore " << err_msg;
                    throw limestone_exception(exception_type::initialization_failure, err_msg);
                }
            }

            // A compacted WAL file recorded by the catalog always has its locator file. Fail the startup if it is
            // missing. A locator file generated by the migration of the format version was created after the scan
            // of the directory above, so it is added to the set of files here
            for (auto const& info : compaction_catalog_->get_compacted_files()) {
                const boost::filesystem::path locator_path =
                    location_ / internal::locator_format::locator_file_name(info.get_file_name());
                boost::system::error_code locator_exists_error;
                bool locator_exists = boost::filesystem::exists(locator_path, locator_exists_error);
                if (locator_exists_error && locator_exists_error != boost::system::errc::no_such_file_or_directory) {
                    std::string err_msg = "failed to check existence of the locator file '"
                        + locator_path.string() + "': " + locator_exists_error.message();
                    LOG(ERROR) << "/:limestone:config:datastore " << err_msg;
                    throw limestone_exception(exception_type::initialization_failure, err_msg);
                }
                if (!locator_exists) {
                    std::string err_msg = "the locator file '" + locator_path.filename().string()
                        + "' of the compacted file registered in the catalog does not exist, log directory: "
                        + location_.string();
                    LOG(ERROR) << "/:limestone:config:datastore " << err_msg;
                    throw limestone_exception(exception_type::initialization_failure, err_msg);
                }
                impl_->file_registry().add(locator_path);
            }
        }

        impl_->set_current_compacted_file_name(compaction_catalog_->get_current_compacted_file_name());

        epoch_file_path_ = location_ / std::string(limestone::internal::epoch_file_name);
        tmp_epoch_file_path_ = location_ / std::string(limestone::internal::tmp_epoch_file_name);
        // in the remote recovery, if the source server had no epoch file but only rotated epoch files, an empty
        // epoch file is created here as well. ready() reads the durable epoch from the rotated epoch files and
        // writes it to the epoch file
        const bool result = boost::filesystem::exists(epoch_file_path_, error);
        if (!result || error) {
            FILE* strm = fopen(epoch_file_path_.c_str(), "a");  // NOLINT(*-owning-memory)
            if (!strm) {
                LOG_AND_THROW_IO_EXCEPTION("does not have write permission for the log_location directory, path: " + location_.string(), errno);
            }
            if (fclose(strm) != 0) {  // NOLINT(*-owning-memory)
                LOG_AND_THROW_IO_EXCEPTION("fclose failed", errno);
            }
            // persist the name of the created epoch file
            if (impl_->file_ops().fsync_directory(location_) != 0) {
                LOG_AND_THROW_IO_EXCEPTION("fail to fsync directory: " + location_.string(), errno);
            }
            impl_->file_registry().add(epoch_file_path_);
        }

        const bool exists = boost::filesystem::exists(tmp_epoch_file_path_, error);        
        if (exists) {
            const bool result_remove = boost::filesystem::remove(tmp_epoch_file_path_, error);
            if (!result_remove || error) {
                LOG_AND_THROW_IO_EXCEPTION("fail to remove temporary epoch file, path: " + tmp_epoch_file_path_.string(), errno);
            }
        }

        recover_max_parallelism_ = sort_threads;
        LOG(INFO) << "/:limestone:config:datastore setting the number of recover process thread = " << recover_max_parallelism_;

        if (remote_recovery) {
            // begin_remote_recovery() has created the blob directory
            impl_->start_remote_transfers(location_, remote_root_entries, *compaction_catalog_);
        } else {
            impl_->create_blob_directories(location_);
        }
        VLOG_LP(log_debug) << "datastore is created, location = " << location_.string();
    } catch (...) {
        HANDLE_EXCEPTION_AND_ABORT();
    }
}

datastore::~datastore() noexcept{
    if (state_ == state::shutdown) {
        return;
    }
    try {
        shutdown();
    } catch (const std::exception &e) {
        LOG_LP(ERROR) << "Exception in destructor during shutdown: " << e.what();
    } catch (...) {
        LOG_LP(ERROR) << "Unknown exception in destructor during shutdown.";
    }
}


void datastore::recover() const noexcept {
    check_before_ready(static_cast<const char*>(__func__));
}



void datastore::persist_epoch_id(epoch_id_type epoch_id) {
    TRACE_START << "epoch_id=" << epoch_id;
    try {
        if (++epoch_write_counter >= max_entries_in_epoch_file) {
            write_epoch_to_file_internal(tmp_epoch_file_path_.string(), epoch_id, file_write_mode::overwrite);

            boost::system::error_code ec;
            if (::rename(tmp_epoch_file_path_.c_str(), epoch_file_path_.c_str()) != 0) {
                TRACE_ABORT;
                LOG_AND_THROW_IO_EXCEPTION("Failed to rename temp file: " + tmp_epoch_file_path_.string() + " to " + epoch_file_path_.string(), errno);
            }
            // persist the result of the rename before declaring the epoch durable
            if (impl_->file_ops().fsync_directory(location_) != 0) {
                TRACE_ABORT;
                LOG_AND_THROW_IO_EXCEPTION("Failed to fsync directory: " + location_.string(), errno);
            }
            boost::filesystem::remove(tmp_epoch_file_path_, ec);
            if (ec) {
                TRACE_ABORT;
                LOG_AND_THROW_IO_EXCEPTION("Failed to remove temp file: " + tmp_epoch_file_path_.string(), ec);
            }
            epoch_write_counter = 0;
        } else {
            write_epoch_to_file_internal(epoch_file_path_.string(), epoch_id, file_write_mode::append);
        }
#ifdef ENABLE_ALTIMETER
        if (::altimeter::logger::is_log_on(::altimeter::event::category,
                                           ::altimeter::event::level::log_data_store)) {
            ::altimeter::log_item log_item;
            log_item.category(::altimeter::event::category);
            log_item.type(::altimeter::event::type::wal_stored);
            log_item.level(::altimeter::event::level::log_data_store);
            log_item.add(::altimeter::event::item::instance_id, impl_->instance_id());
            log_item.add(::altimeter::event::item::dbname, impl_->db_name());
            log_item.add(::altimeter::event::item::pid, static_cast<std::int64_t>(impl_->pid()));
            std::string wal_version = std::to_string(epoch_id);
            log_item.add(::altimeter::event::item::wal_version, wal_version);
            log_item.add(::altimeter::event::item::result, ::altimeter::event::result::success);
            ::altimeter::logger::log(log_item);
        }
#endif
    } catch (...) {
#ifdef ENABLE_ALTIMETER
        if (::altimeter::logger::is_log_on(::altimeter::event::category,
                                           ::altimeter::event::level::log_data_store)) {
            ::altimeter::log_item log_item;
            log_item.category(::altimeter::event::category);
            log_item.type(::altimeter::event::type::wal_stored);
            log_item.level(::altimeter::event::level::log_data_store);
            log_item.add(::altimeter::event::item::instance_id, impl_->instance_id());
            log_item.add(::altimeter::event::item::dbname, impl_->db_name());
            log_item.add(::altimeter::event::item::pid, static_cast<std::int64_t>(impl_->pid()));
            std::string wal_version = std::to_string(epoch_id);
            log_item.add(::altimeter::event::item::wal_version, wal_version);
            log_item.add(::altimeter::event::item::result, ::altimeter::event::result::failure);
            ::altimeter::logger::log(log_item);
        }
#endif
        throw;
    }
    TRACE_END;
}

void datastore::log_wal_started(epoch_id_type wal_version, bool success) const {
#ifdef ENABLE_ALTIMETER
    if (!::altimeter::logger::is_log_on(::altimeter::event::category,
                                        ::altimeter::event::level::log_data_store)) {
        return;
    }
    ::altimeter::log_item log_item;
    log_item.category(::altimeter::event::category);
    log_item.type(::altimeter::event::type::wal_started);
    log_item.level(::altimeter::event::level::log_data_store);
    log_item.add(::altimeter::event::item::instance_id, impl_->instance_id());
    log_item.add(::altimeter::event::item::dbname, impl_->db_name());
    log_item.add(::altimeter::event::item::pid, static_cast<std::int64_t>(impl_->pid()));
    std::string wal_version_str = std::to_string(wal_version);
    log_item.add(::altimeter::event::item::wal_version, wal_version_str);
    log_item.add(::altimeter::event::item::result,
                 success ? ::altimeter::event::result::success : ::altimeter::event::result::failure);
    ::altimeter::logger::log(log_item);
#else
    (void)wal_version;
    (void)success;
#endif
}

blob_id_type datastore::create_snapshot_and_get_max_blob_id_with_wal_started_log() {
    try {
        auto max_blob_id = create_snapshot_and_get_max_blob_id();
        log_wal_started(static_cast<epoch_id_type>(epoch_id_informed_.load()), true);
        return max_blob_id;
    } catch (...) {
        // NOTE: This path may not appear in coverage because death tests run in a separate process,
        // and their coverage data is not merged into the parent process report.
        log_wal_started(static_cast<epoch_id_type>(epoch_id_informed_.load()), false);
        throw;
    }
}

void datastore::persist_and_propagate_epoch_id(epoch_id_type epoch_id) {
    TRACE_START << "epoch_id=" << epoch_id;
    {
        // From the send of GROUP_COMMIT to the wait for its ACK, exclude the other send on the control channel
        // (the compaction boundary message sent by the online compaction worker). The send stream of the RDMA mode
        // is not thread-safe, and in the TCP mode the send of GROUP_COMMIT pairs with the reception of its ACK on
        // the same socket. The caller of this function may hold mtx_epoch_file_, so the mutexes are taken in the
        // order of mtx_epoch_file_ and then this mutex.
        std::scoped_lock<std::mutex> lock(impl_->control_channel_send_mutex());
        if (impl_->is_async_group_commit_enabled()) {
            bool sent = impl_->propagate_group_commit(epoch_id);
            persist_epoch_id(epoch_id);
            if (sent) {
                impl_->wait_for_propagated_group_commit_ack();
            }
        } else {
            persist_epoch_id(epoch_id);
            bool sent = impl_->propagate_group_commit(epoch_id);
            if (sent) {
                impl_->wait_for_propagated_group_commit_ack();
            }
        }
    }
    TRACE_END;
}

blob_reference_tag_type datastore::generate_reference_tag(
        blob_id_type blob_id,
        std::uint64_t transaction_id) {
    return impl_->generate_reference_tag(blob_id, transaction_id);
}

void datastore::ready() {
    TRACE_START;
    try {
        blob_id_type max_blob_id =
            std::max(create_snapshot_and_get_max_blob_id_with_wal_started_log(), compaction_catalog_->get_max_blob_id());
        blob_id_type next_blob_id = max_blob_id + 1;
        const bool remote_recovery = impl_->get_remote_recovery() != nullptr;
        if (remote_recovery) {
            // the cursors read the compacted WAL file without waiting for its pull to complete. Wait only for the
            // files that the cursors need to start reading
            impl_->wait_for_files_required_by_cursors(location_);
        }
        blob_file_garbage_collector_ = std::make_unique<blob_file_garbage_collector>(impl_->blob_file_resolver());
        // The BLOB file GC at startup. When the setting disables it, the scans are not started
        const bool blob_gc_enabled = impl_->get_compaction_settings().blob_gc;
        if (remote_recovery) {
            // the BLOB files are still being transferred. The scans are started when the completion of the
            // transfer is processed
        } else if (blob_gc_enabled) {
            blob_file_garbage_collector_->scan_blob_files(next_blob_id);
        } else {
            LOG_LP(INFO) << "the BLOB file GC at startup is disabled";
        }

        // Build the compacted path from the catalog record. With no record, pass the
        // well-known name that the migration rule assigns to generation 0; the orphan
        // removal at startup guarantees that no unregistered file by that name remains
        // in that case.
        std::optional<std::string> compacted_file_name = impl_->get_current_compacted_file_name();
        boost::filesystem::path compacted_file =
            location_ / compacted_file_name.value_or(compaction_catalog::get_compacted_filename());
        boost::filesystem::path snapshot_file = location_ / std::string(snapshot::subdirectory_name_) / std::string(snapshot::file_name_);
        if (blob_gc_enabled && ! remote_recovery) {
            blob_file_garbage_collector_->scan_snapshot(snapshot_file, compacted_file);
        }

        next_blob_id_.store(next_blob_id);

        // The ctrl directory is created here, not by the worker thread, so that a script that requires the ctrl
        // directory can use it without waiting for the worker thread to start.
        ensure_directory_exists(location_ / "ctrl");

        // The worker thread is not started here. It is started when a snapshot and all the cursors obtained from
        // it are destroyed, so that the read of the snapshot for the initialization does not run concurrently
        // with a compaction.
        impl_->set_compaction_worker_launcher(std::make_shared<limestone::internal::compaction_worker_launcher>([this]() {
            online_compaction_worker_future_ = std::async(std::launch::async, &datastore::online_compaction_worker, this);
        }));
        if (remote_recovery) {
            // hold the start of the worker thread until the transfer completes. The processing of the completion
            // ends the hold
            impl_->get_compaction_worker_launcher()->hold();
        }
        // Move the durable epoch into the current epoch file before removing the rotated epoch files. The value to
        // write is the durable epoch read at startup, not the greatest epoch that appeared in the WAL
        // (epoch_id_informed_); the latter includes the epochs of the snippets invalidated for being beyond the
        // durable epoch.
        epoch_id_type startup_durable_epoch = impl_->get_startup_durable_epoch();
        if (startup_durable_epoch != 0) {
            write_epoch_callback_(startup_durable_epoch);
        }
        cleanup_rotated_epoch_files(location_);
        auto migration_info = impl_->get_migration_info();
        if (migration_info.has_value() && migration_info->requires_rotation()) {
            LOG(INFO) << "Manifest migration requires WAL rotation.";
            dblog_scan ds(location_);
            ds.set_file_operations(impl_->file_ops());
            // Apply the renames to the registry of the files in the log directory. The input of a compaction and
            // the targets of a backup are selected from the registry
            for (const dblog_scan::renamed_wal_file& renamed : ds.detach_wal_files()) {
                impl_->file_registry().subtract(renamed.from);
                impl_->file_registry().add(renamed.to);
            }
            LOG(INFO) << "WAL rotation completed.";
        }

        if (remote_recovery) {
            // the completion of the transfer is processed by the thread started here, without relying on a call
            // from the upper layer
            impl_->start_remote_recovery_completion(
                location_, {blob_gc_enabled, blob_file_garbage_collector_.get(), next_blob_id, snapshot_file,
                            compacted_file});
        }
        state_ = state::ready;
        if (impl_ ->is_replication_configured() && impl_->is_master()) {
            if (impl_->get_replication_config_result().config.mode() == replication_mode::rdma) {
                // RDMA mode: exchange DMA addresses via the handshake daemon; no TCP
                // connection is made.
                if (! impl_->establish_rdma_session()) {
                    LOG_LP(FATAL) << "Failed to establish the RDMA replication session.";
                }
                LOG_LP(INFO) << "Replication RDMA session established successfully.";
            } else {
                if (! impl_->establish_tcp_control_channel()) {
                    LOG_LP(FATAL) << "Failed to establish the replication control channel.";
                }
            }
        }
        TRACE_END;
    } catch (...) {
        HANDLE_EXCEPTION_AND_ABORT();
    }
}

void datastore::wait_for_transfer_completion() {
    try {
        if (impl_->get_remote_recovery() == nullptr) {
            // a normal startup and a startup as a replica have nothing to wait for
            return;
        }
        if (state_ == state::not_ready) {
            // the processing of the completion starts after ready(). If the thread that calls ready() waited
            // here, it would never return
            LOG_LP(FATAL) << "wait_for_transfer_completion() is called before ready()";
        }
        impl_->wait_for_remote_recovery_completion();
    } catch (...) {
        HANDLE_EXCEPTION_AND_ABORT();
    }
}

void datastore::start_as_replica() {
    TRACE_START;
    // The order below matters.
    // 1. Invalidate the snippets beyond the durable epoch. Such a snippet remains when the replica stops after a
    //    log arrived from the master and before the GROUP_COMMIT of its epoch arrived. If it were left and the
    //    reception resumed, a scan after the durable epoch passed that epoch would read it as valid data.
    //    ready() of the master performs the same invalidation, but it is not called here because it also does
    //    what the replica does not need, such as creating the snapshot file.
    //    Nothing is set to epoch_id_switched_ and epoch_id_informed_. Both stay 0 on the replica
    //    (update_min_epoch_id() relies on this and returns without doing anything on the replica).
    const epoch_id_type durable_epoch =
        limestone::internal::invalidate_nondurable_snippets(compaction_catalog_, location_, recover_max_parallelism_);
    // 2. The durable epoch used as the boundary of the scan becomes the initial value of the received epoch
    impl_->set_received_epoch(durable_epoch);
    // 3. Create the BLOB file garbage collector. The scans of the GC are not performed here
    blob_file_garbage_collector_ = std::make_unique<blob_file_garbage_collector>(impl_->blob_file_resolver());
    // 4. The rotation required by the migration of the format version. It renames the files without the
    //    exclusion of the rotation and without the catalog, so it is done before the online compaction worker
    //    is started
    auto migration_info = impl_->get_migration_info();
    if (migration_info.has_value() && migration_info->requires_rotation()) {
        LOG(INFO) << "Manifest migration requires WAL rotation.";
        dblog_scan ds(location_);
        ds.set_file_operations(impl_->file_ops());
        // Apply the renames to the registry of the files in the log directory. The input of a compaction is
        // selected from the registry
        for (const dblog_scan::renamed_wal_file& renamed : ds.detach_wal_files()) {
            impl_->file_registry().subtract(renamed.from);
            impl_->file_registry().add(renamed.to);
        }
        LOG(INFO) << "WAL rotation completed.";
    }
    // 5. Start the online compaction worker. The replica creates no snapshot, so the worker is started
    //    directly here
    impl_->set_compaction_worker_launcher(std::make_shared<limestone::internal::compaction_worker_launcher>([this]() {
        online_compaction_worker_future_ = std::async(std::launch::async, &datastore::online_compaction_worker, this);
    }));
    impl_->get_compaction_worker_launcher()->launch();
    LOG_LP(INFO) << "started as a replica: received epoch = " << durable_epoch;
    TRACE_END;
}

std::unique_ptr<snapshot> datastore::get_snapshot() const {
    check_after_ready(static_cast<const char*>(__func__));
    std::unique_ptr<snapshot> result(new snapshot(location_, clear_storage, impl_->get_current_compacted_file_name(),
                                                  impl_->get_locator_settings().region_records));
    result->pimpl->set_use_marker(impl_->create_snapshot_use_marker());
    // in the remote recovery, the cursors wait at the end until the transfer and the processing of its completion end
    result->pimpl->set_remote_recovery_completion(impl_->get_remote_recovery_completion());
    // in the remote recovery, if the compacted WAL file is being transferred, the cursors read what has arrived
    std::optional<limestone::internal::compacted_file_transfer> transfer = impl_->get_compacted_file_transfer();
    if (transfer.has_value()) {
        result->pimpl->set_compacted_file_transfer(std::move(*transfer));
    }
    return result;
}

std::shared_ptr<snapshot> datastore::shared_snapshot() const {
    check_after_ready(static_cast<const char*>(__func__));
    std::shared_ptr<snapshot> result(new snapshot(location_, clear_storage, impl_->get_current_compacted_file_name(),
                                                  impl_->get_locator_settings().region_records));
    result->pimpl->set_use_marker(impl_->create_snapshot_use_marker());
    // in the remote recovery, the cursors wait at the end until the transfer and the processing of its completion end
    result->pimpl->set_remote_recovery_completion(impl_->get_remote_recovery_completion());
    // in the remote recovery, if the compacted WAL file is being transferred, the cursors read what has arrived
    std::optional<limestone::internal::compacted_file_transfer> transfer = impl_->get_compacted_file_transfer();
    if (transfer.has_value()) {
        result->pimpl->set_compacted_file_transfer(std::move(*transfer));
    }
    return result;
}

log_channel& datastore::create_channel() {
    TRACE_START;
    check_before_ready(static_cast<const char*>(__func__));

    std::uint64_t id{};
    auto& channel = impl_->register_log_channel([this, &id](std::uint64_t assigned_id) {
        id = assigned_id;
        // The log_channel constructor is private; construction stays here because
        // datastore is its only friend.
        return std::unique_ptr<log_channel>(new log_channel(location_, assigned_id, *this));
    });

    // In TCP replication mode a TCP connection to the replica is created for each log channel. This runs before
    // ready(), so the connection with the replica is not established yet. Whether to create the connection is
    // decided by the settings (TCP replication mode with a valid endpoint).
    // In RDMA mode the per-channel TCP socket is unnecessary: log_channel
    // registration on the replica side is done by the TCP-less establishment
    // (establish_rdma_session), and replication data and ACKs both flow over
    // RDMA.
    if (impl_->has_tcp_replication_endpoint() && impl_->is_master()) {
        auto connector = impl_->create_log_channel_connector(*this, id);
        if (connector) {
            channel.get_impl()->set_replica_connector(std::move(connector));
        } else {
            LOG_LP(FATAL) << "Failed to create log channel connector.";
        }
    }
    TRACE_END << "id=" << id;
    return channel;
}

epoch_id_type datastore::last_epoch() const noexcept { return static_cast<epoch_id_type>(epoch_id_informed_.load()); }

void datastore::switch_epoch(epoch_id_type new_epoch_id) {
    TRACE_FINE_START << "new_epoch_id=" << new_epoch_id;
    try {
        // wait for the completion of the transfer only when the datastore was started with the remote recovery
        // and ready() has been called. If the epoch were advanced before the completion, the commits of updates
        // would start before the transfer is known to have succeeded. Before ready(), the processing of the
        // completion has not started yet, so it does not wait (if it waited, it would never return)
        if (impl_->get_remote_recovery() != nullptr && state_ != state::not_ready) {
            impl_->wait_for_remote_recovery_completion();
        }
        check_after_ready(static_cast<const char*>(__func__));
        auto neid = static_cast<std::uint64_t>(new_epoch_id);
        if (auto switched = epoch_id_switched_.load(); neid <= switched) {
            LOG_LP(WARNING) << "switch to epoch_id_type of " << neid << " (<=" << switched << ") is curious";
        }

        on_switch_epoch_epoch_id_switched_store();    // for testing
        epoch_id_switched_.store(neid);
        if (state_ != state::not_ready) {
            update_min_epoch_id(true);
        }
    } catch (...) {
        TRACE_FINE_ABORT;
        HANDLE_EXCEPTION_AND_ABORT();
    }
    TRACE_FINE_END;
}

void datastore::update_min_epoch_id(bool from_switch_epoch) {  // NOLINT(readability-function-cognitive-complexity)
    TRACE_FINE_START << "from_switch_epoch=" << from_switch_epoch;
    
    on_update_min_epoch_id_epoch_id_switched_load(); // for testing
    auto upper_limit = epoch_id_switched_.load();
    if (upper_limit == 0) {
        return; // If epoch_id_switched_ is zero, it means no epoch has been switched, so updating epoch_id_to_be_recorded_ and epoch_id_informed_ is unnecessary.
    }
    upper_limit--;

    epoch_id_type max_finished_epoch = 0;

    for (const auto& e : impl_->log_channels()) {
        on_update_min_epoch_id_current_epoch_id_load(); // for testing
        auto working_epoch = e->current_epoch_id_.load();
        on_update_min_epoch_id_finished_epoch_id_load(); // for testing
        auto finished_epoch = e->finished_epoch_id_.load();
        if (working_epoch > finished_epoch && working_epoch != UINT64_MAX) {
            upper_limit = std::min(upper_limit, working_epoch - 1);
        }
        if (max_finished_epoch < finished_epoch && finished_epoch <= upper_limit) {
            max_finished_epoch = finished_epoch;
        }
    }

    TRACE_FINE << "epoch_id_switched_ = " << epoch_id_switched_.load() << ", upper_limit = " << upper_limit << ", max_finished_epoch = " << max_finished_epoch;

    // update recorded_epoch_
    auto to_be_epoch = std::min(upper_limit, static_cast<std::uint64_t>(max_finished_epoch));

    TRACE_FINE << "update epoch file part start with to_be_epoch = " << to_be_epoch;
    on_update_min_epoch_id_epoch_id_to_be_recorded_load();  // for testing
    auto old_epoch_id = epoch_id_to_be_recorded_.load();
    while (true) {
        if (old_epoch_id >= to_be_epoch) {
            break;
        }
        on_update_min_epoch_id_epoch_id_to_be_recorded_cas();  // for testing
        if (epoch_id_to_be_recorded_.compare_exchange_strong(old_epoch_id, to_be_epoch)) {
            TRACE_FINE << "epoch_id_to_be_recorded_ updated to " << to_be_epoch;
            on_update_min_epoch_id_epoch_id_to_be_recorded_load();  // for testing
            std::scoped_lock<std::mutex> lock(mtx_epoch_file_);
            if (to_be_epoch < epoch_id_to_be_recorded_.load()) {
                break;
            }           
            write_epoch_callback_(static_cast<epoch_id_type>(to_be_epoch));
            epoch_id_record_finished_.store(to_be_epoch);
            TRACE_FINE << "epoch_id_record_finished_ updated to " << to_be_epoch;
            break;
        }
    }
    on_update_min_epoch_id_epoch_id_record_finished_load();  // for testing
    if (to_be_epoch > epoch_id_record_finished_.load()) {
        TRACE_FINE << "skipping persistent callback part, to_be_epoch =  " << to_be_epoch << ", epoch_id_record_finished_ = " << epoch_id_record_finished_.load();
        TRACE_FINE_END;
        return;
    }

    // update informed_epoch_
    to_be_epoch = upper_limit;
    TRACE_FINE << "persistent callback part start with to_be_epoch =" << to_be_epoch;
    // In `informed_epoch_`, the update restriction based on the `from_switch_epoch` condition is intentionally omitted.
    // Due to the interface specifications of Shirakami, it is necessary to advance the epoch even if the log channel
    // is not updated. This behavior differs from `recorded_epoch_` and should be maintained as such.
    on_update_min_epoch_id_epoch_id_informed_load_1();  // for testing
    old_epoch_id = epoch_id_informed_.load();
    while (true) {
        if (old_epoch_id >= to_be_epoch) {
            break;
        }
        on_update_min_epoch_id_epoch_id_informed_cas();  // for testing
        if (epoch_id_informed_.compare_exchange_strong(old_epoch_id, to_be_epoch)) {
            TRACE_FINE << "epoch_id_informed_ updated to " << to_be_epoch;
            {
                on_update_min_epoch_id_epoch_id_informed_load_2();  // for testing
                std::scoped_lock<std::mutex> lock(mtx_epoch_persistent_callback_);
                if (to_be_epoch < epoch_id_informed_.load()) {
                    break;
                }
                if (persistent_callback_) {
                    TRACE_FINE <<  "start calling persistent callback to " << to_be_epoch;
                    persistent_callback_(to_be_epoch);
                    TRACE_FINE <<  "end calling persistent callback to " << to_be_epoch;
                }
            }
            {
                // Notify waiting threads in rotate_log_files() about the update to epoch_id_informed_
                std::scoped_lock<std::mutex> lock(informed_mutex);
                cv_epoch_informed.notify_all();  
            }
            break;
        }
    }
    TRACE_FINE_END;
}


void datastore::add_persistent_callback(std::function<void(epoch_id_type)> callback) noexcept {
    check_before_ready(static_cast<const char*>(__func__));
    persistent_callback_ = std::move(callback);
}

void datastore::remove_persistent_callback() noexcept {
    check_after_ready(static_cast<const char*>(__func__));
    std::scoped_lock<std::mutex> lock(mtx_epoch_persistent_callback_);
    persistent_callback_ = {};
}

void datastore::switch_safe_snapshot([[maybe_unused]] write_version_type write_version, [[maybe_unused]] bool inclusive) const noexcept {
    check_after_ready(static_cast<const char*>(__func__));
}

void datastore::add_snapshot_callback(std::function<void(write_version_type)> callback) noexcept {
    check_before_ready(static_cast<const char*>(__func__));
    snapshot_callback_ = std::move(callback);
}

std::future<void> datastore::shutdown() noexcept {
    VLOG_LP(log_info) << "start";
    state_ = state::shutdown;

    // Disable the start of the online compaction worker from now on. A snapshot or a cursor destroyed after this
    // does not start the worker. No start is in progress when close() returns, so the stop of the worker below
    // does not race with a start.
    if (impl_->get_compaction_worker_launcher()) {
        impl_->get_compaction_worker_launcher()->close();
    }

    // Stop the background threads of the remote recovery. The marker file is not removed
    impl_->stop_remote_recovery();

    // Disable the send of a compaction boundary message from now on. The control channel is closed and the RDMA
    // send streams are released below, while the online compaction worker is stopped only after that. No send is
    // in progress when this returns, and a compaction in progress does not send to the released channel when it
    // completes.
    impl_->disable_compaction_boundary_send();

    // shutdown replication control channel
    if (impl_->is_replication_configured() && impl_->is_master()) {
        auto control_channel = impl_->get_control_channel();
        if (control_channel) {
            control_channel->close_session();
        }
    }

    // shutdown log channels
    for (auto const& lc : impl_->log_channels()) {
        auto replica_connector = lc->get_impl()->get_replica_connector();
        if (replica_connector) {
            replica_connector->close_session();
        }
    }

    // The send streams must be released before shutdown_rdma_sender() below
    // destroys the sender that owns them.
    impl_->release_rdma_send_streams();
    impl_->shutdown_rdma_sender();
    impl_->shutdown_rdma_ack_receiver();

    // Stop the BLOB file GC for good. The online compaction worker is stopped only after this, and a compaction
    // in progress does not start the GC when it completes
    if (blob_file_garbage_collector_) {
        blob_file_garbage_collector_->close();
    }

    // Make an in-flight rotation request give up: once shirakami stops on
    // shutdown, neither epoch progression nor end_session arrives, so the
    // rotation waits can no longer be satisfied. Files not renamed yet simply
    // stay unrotated and are handled by a request after the next startup.
    {
        auto& rotation_state = impl_->get_rotation_state();
        rotation_state.shutdown_requested.store(true);
        {
            std::scoped_lock<std::mutex> lock(informed_mutex);
            cv_epoch_informed.notify_all();
        }
        {
            std::scoped_lock<std::mutex> lock(rotation_state.mutex);
            rotation_state.pending_cv.notify_all();
        }
    }

    stop_online_compaction_worker();
    if (!online_compaction_worker_future_.valid()) {
        LOG_LP(INFO) << "the online compaction worker has not been started";
    } else {
        VLOG(log_info) << "/:limestone:datastore:shutdown shutdown: waiting for compaction task to stop";
        online_compaction_worker_future_.wait();
        VLOG(log_info) << "/:limestone:datastore:shutdown compaction task has been stopped.";
    }

    impl_->release_manifest_lock();

    VLOG(log_info) << "/:limestone:datastore:shutdown end";
    return std::async(std::launch::async, [] {
    });
}

// old interface
backup& datastore::begin_backup() {
    try {
        impl_->start_backup_exclusion(blob_file_garbage_collector_.get());
        auto tmp_files = impl_->file_registry().files();
        
        // Use blob_file_scanner to add blob files to the backup target
        blob_file_scanner scanner(&impl_->blob_file_resolver());
        for (const auto& blob_file : scanner) {
            tmp_files.insert(blob_file);
        }
        
        backup_ = std::unique_ptr<backup>(new backup(tmp_files, *impl_));
        return *backup_;
    } catch (...) {
        HANDLE_EXCEPTION_AND_ABORT();
    }
    return *backup_; // Required to satisfy the compiler
}


std::unique_ptr<backup_detail> datastore::begin_backup(backup_type btype) {  // NOLINT(readability-function-cognitive-complexity)
    try {
        impl_->start_backup_exclusion(blob_file_garbage_collector_.get());
        rotate_epoch_file();
        rotation_result result = rotate_log_files();

        // LOG-0: all files are log file, so all files are selected in both standard/transaction mode.
        (void) btype;

        // calculate the files in the registry minus active-files
        std::set<boost::filesystem::path> inactive_files(result.get_rotation_end_files());
        inactive_files.erase(epoch_file_path_);
        for (const auto& lc : impl_->log_channels()) {
            if (lc->registered_) {
                inactive_files.erase(lc->file_path());
            }
        }

        // build entries
        std::vector<backup_detail::entry> entries;
        for (auto & ent : inactive_files) {
            // LOG-0: assume files are located flat in logdir.
            std::string filename = ent.filename().string();
            auto dst = filename;
            switch (filename[0]) {
                case 'p': {
                    if (filename.find("wal", 1) == 1) {
                        // "pwal"
                        // pwal files are type:logfile, detached

                        // Skip a file whose name matches the unrotated pwal naming rule: its
                        // log channel may still open and append to it, so it cannot be saved
                        // as an immutable backup entry. As a result, the backup may be
                        // incomplete.
                        if (internal::is_unrotated_pwal_name(filename)) {
                            boost::system::error_code error;
                            bool result = boost::filesystem::is_empty(ent, error);
                            if (!error && !result) {
                                LOG_LP(ERROR) << "skip the file with an unrotated pwal name: " << filename;
                            }
                            continue;
                        }
                        entries.emplace_back(ent.string(), dst, false, false);
                    } else {
                        // unknown type
                    }
                    break;
                }
                case 'e': {
                    if (filename.find("poch", 1) == 1) {
                        // "epoch"
                        // epoch file(s) are type:logfile, the last rotated file is non-detached

                        // skip active file
                        if (filename.length() == 5) {  // FIXME: too adohoc check
                            continue;
                        }

                        // TODO: only last epoch file is not-detached
                        entries.emplace_back(ent.string(), dst, false, false);
                    } else {
                        // unknown type
                    }
                    break;
                }
                case 'l': {
                    if (filename == internal::manifest::file_name) {
                        entries.emplace_back(ent.string(), dst, true, false);
                    } else {
                        // unknown type
                    }
                    break;
                }
                case 'c': {
                    if (filename == compaction_catalog::get_catalog_filename()) {
                        entries.emplace_back(ent.string(), dst, false, false);
                    }
                    break;
                }
                default: {
                    // unknown type
                }
            }
        }
        // Add blob files to the backup target
        blob_file_scanner scanner(&impl_->blob_file_resolver());
        // Use the parent of the blob root as the base for computing the relative path.
        boost::filesystem::path backup_root = impl_->blob_file_resolver().get_blob_root().parent_path();
        for (const auto& src : scanner) {
            entries.emplace_back(src, src.filename(), false, false);
        }
        

        return std::unique_ptr<backup_detail>(new backup_detail(entries, epoch_id_switched_.load(), *impl_));
    } catch (...) {
        HANDLE_EXCEPTION_AND_ABORT();
        throw; // Unreachable, but required to satisfy the compiler
    }
}

tag_repository& datastore::epoch_tag_repository() noexcept {
    return tag_repository_;
}

void datastore::recover([[maybe_unused]] const epoch_tag& tag) const noexcept {
    check_before_ready(static_cast<const char*>(__func__));
}

rotation_result datastore::rotate_log_files() {  // NOLINT(readability-function-cognitive-complexity)
    TRACE_START;
    std::scoped_lock<std::mutex> lock(rotate_mutex); 
    TRACE << "start rotate_log_files() critical section";
    // The boundary epoch of the rotation. The replica uses the epoch of the latest GROUP_COMMIT it received from
    // the master and persisted (the received epoch). The replica does not advance the epoch by itself, so
    // epoch_id_switched_ stays 0.
    const bool is_master = impl_->is_master();
    auto epoch_id = is_master ? epoch_id_switched_.load() : impl_->get_received_epoch();
    if (epoch_id == 0) {
        LOG_AND_THROW_EXCEPTION("rotation requires epoch_id > 0, but got epoch_id = 0");
    }
    TRACE << "epoch_id = " << epoch_id;
    auto& rotation_state = impl_->get_rotation_state();
    on_rotate_log_files(); // for testing
    // The replica does not wait for the persistence up to the boundary epoch to complete. The boundary epoch of
    // the replica is the received epoch, that is, the epoch of the latest GROUP_COMMIT received. The master fixes
    // an epoch and sends its GROUP_COMMIT only after the logs of the sessions have been persisted on the replica.
    // Therefore every session of an epoch at or below the boundary epoch has already been persisted on this
    // replica when the boundary is decided.
    if (is_master) {
        // Wait until epoch_id_informed_ is less than rotated_epoch_id to ensure safe rotation.
        std::unique_lock<std::mutex> ul(informed_mutex);
        while (epoch_id_informed_.load() < epoch_id && !rotation_state.shutdown_requested.load()) {
            cv_epoch_informed.wait(ul);
        }
    }
    // No rotation is performed in the stop-preparation state (after shirakami
    // stops, neither epoch progression nor end_session arrives, so the waits
    // can never be satisfied). See the comment on the give-up path at the end
    // of this function for how the exception is handled.
    if (rotation_state.shutdown_requested.load()) {
        LOG_AND_THROW_EXCEPTION("rotation request aborted: shutdown requested");
    }
    TRACE << "end waiting for epoch_id_informed_ to catch up";
    VLOG_LP(log_info) << "rotation request started: boundary epoch = " << epoch_id;
    rotation_result result(epoch_id);
    bool aborted_by_shutdown = false;
    try {
        // Rotation target selection: scan the directory and enumerate the pwal
        // files with unrotated names (walking the channels would miss orphan
        // files bound to no channel).
        std::vector<boost::filesystem::path> targets;
        for (auto const& entry : boost::filesystem::directory_iterator(location_)) {
            if (!boost::filesystem::is_directory(entry.path()) &&
                internal::is_unrotated_pwal_name(entry.path().filename().string())) {
                targets.emplace_back(entry.path());
            }
        }

        std::size_t waited_channels = 0;
        std::chrono::steady_clock::time_point wait_begin{};
        {
            std::unique_lock<std::mutex> ul(rotation_state.mutex);
            // Lookup table (file name -> channel). On the replica, a channel is registered concurrently with a
            // rotation, so the table is built under this mutex. A session takes this mutex before it opens its
            // file. Therefore a channel that has begun a session when the table is built is always in the table
            // and is judged active below. A channel not in the table cannot open its file until the immediate
            // renames below finish (they finish without ever releasing this mutex).
            std::map<std::string, log_channel*> channel_by_filename;
            for (log_channel* lc : impl_->registered_log_channels()) {
                channel_by_filename.emplace(lc->file_path().filename().string(), lc);
            }
            rotation_state.renamed_files.clear();
            for (auto const& target : targets) {
                log_channel* channel = nullptr;
                if (auto it = channel_by_filename.find(target.filename().string()); it != channel_by_filename.end()) {
                    channel = it->second;
                }
                if (channel == nullptr) {
                    // Orphan file: nobody has it open, so it can be renamed on the spot.
                    impl_->on_rotate_before_rename();  // for testing
                    boost::filesystem::path renamed = internal::rotate_pwal_file(target, 0);
                    impl_->file_registry().add(renamed);
                    impl_->file_registry().subtract(target);
                    result.add_rotated_file(renamed.filename().string());
                    VLOG_LP(log_info) << "rotated an orphan pwal file: " << target.filename().string()
                                      << " -> " << renamed.filename().string();
                } else if (!channel->get_impl()->is_session_active_locked()) {
                    // Inactive channel: rename on the spot.
                    impl_->on_rotate_before_rename();  // for testing
                    result.add_rotated_file(channel->do_rotate_file());
                } else {
                    // Active channel: delegate the rename to the channel itself and wait for it.
                    channel->get_impl()->set_rotation_requested_locked();
                    rotation_state.pending_channels.insert(channel);
                }
            }
            waited_channels = rotation_state.pending_channels.size();
            impl_->on_rotate_before_wait();  // for testing
            wait_begin = std::chrono::steady_clock::now();
            rotation_state.pending_cv.wait(ul, [&rotation_state] {
                return rotation_state.pending_channels.empty() || rotation_state.shutdown_requested.load();
            });
            if (!rotation_state.pending_channels.empty()) {
                // Give-up on shutdown: roll the requested statuses back. Files
                // renamed before the give-up stay valid as rotated files; files
                // not renamed yet stay unrotated and are handled by a request
                // after the next startup.
                for (log_channel* channel : rotation_state.pending_channels) {
                    channel->get_impl()->clear_rotation_requested_locked();
                }
                rotation_state.pending_channels.clear();
                rotation_state.renamed_files.clear();
                aborted_by_shutdown = true;
            } else {
                for (auto const& renamed : rotation_state.renamed_files) {
                    result.add_rotated_file(renamed);
                }
                rotation_state.renamed_files.clear();
            }
        }
        if (!aborted_by_shutdown) {
            // persist the results of all the renames by synchronizing the directory once here, not after every
            // rename: that would run under rotation_state.mutex and stall begin_session and end_session of all the
            // channels. A give-up does not synchronize; a pwal is handled at the next startup under either name
            if (impl_->file_ops().fsync_directory(location_) != 0) {
                LOG_AND_THROW_IO_EXCEPTION(
                    "Failed to fsync the log directory after the rotation: " + location_.string(), errno);
            }
            auto wait_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - wait_begin).count();
            VLOG_LP(log_info) << "rotation request completed: boundary epoch = " << epoch_id
                              << ", waited channels = " << waited_channels
                              << ", wait time = " << wait_ms << " ms";
        }
    } catch (...) {
        // A failure of the directory scan or a rename is unrecoverable (FATAL +
        // process exit); never leave the process running with a failed rename.
        HANDLE_EXCEPTION_AND_ABORT();
        throw; // Unreachable, but required to satisfy the compiler
    }
    if (aborted_by_shutdown) {
        // A give-up on shutdown is not an unrecoverable error, so it is thrown
        // here, outside the catch above (which turns errors into FATAL), and
        // returned to the caller as an exception. The online compaction worker
        // catches it and leaves its loop, letting the shutdown complete. Via
        // begin_backup it becomes FATAL through the existing error handling (a
        // backup during shutdown is an anomaly).
        LOG_AND_THROW_EXCEPTION("rotation request aborted: shutdown requested while waiting for in-flight sessions");
    }
    result.set_rotation_end_files(impl_->file_registry().files());
    TRACE_END;
    return result;
}

void datastore::rotate_epoch_file() {
    // XXX: multi-thread broken

    std::stringstream ss;
    ss << "epoch."
       << std::setw(14) << std::setfill('0') << current_unix_epoch_in_millis()
       << "." << epoch_id_switched_.load();
    std::string new_name = ss.str();
    boost::filesystem::path new_file = location_ / new_name;
    boost::system::error_code ec;
    boost::filesystem::rename(epoch_file_path_, new_file, ec);
    if (ec) {
        std::string err_msg = "Failed to rename epoch_file from " + epoch_file_path_.string() + " to " + new_file.string();
        LOG_AND_THROW_IO_EXCEPTION(err_msg, ec);
    }
    impl_->file_registry().add(new_file);

    // create new one
    boost::filesystem::ofstream strm{};
    strm.open(epoch_file_path_, std::ios_base::out | std::ios_base::app | std::ios_base::binary);
    if(!strm || !strm.is_open() || strm.bad() || strm.fail()){
        LOG_AND_THROW_IO_EXCEPTION("does not have write permission for the log_location directory, path: " + location_.string(), errno);
    }
    strm.close();
    // persist the rename and the creation of the new epoch file
    if (impl_->file_ops().fsync_directory(location_) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("Failed to fsync directory: " + location_.string(), errno);
    }
}

void datastore::check_after_ready(std::string_view func) const noexcept {
    if (state_ == state::not_ready) {
        LOG_LP(WARNING) << func << " called before ready()";
    }
}

void datastore::check_before_ready(std::string_view func) const noexcept {
    if (state_ != state::not_ready) {
        LOG_LP(WARNING) << func << " called after ready()";
    }
}

int64_t datastore::current_unix_epoch_in_millis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

void datastore::online_compaction_worker() {  // NOLINT(readability-function-cognitive-complexity)
    pthread_setname_np(pthread_self(), "cmpctn_worker");
    LOG_LP(INFO) << "online compaction worker started...";

    boost::filesystem::path start_file = location_ / "ctrl" / "start_compaction";

    const limestone::internal::compaction_settings& auto_compaction = impl_->get_compaction_settings();
    // The first measurement is taken right after the start
    std::chrono::steady_clock::time_point next_measurement = std::chrono::steady_clock::now();

    const bool is_master = impl_->is_master();
    // The reason why the auto compaction was postponed at the previous measurement; empty if it was not
    // postponed. The log of the postponement is not repeated while the same reason continues
    std::string_view last_postponement_reason{};

    while (!stop_online_compaction_worker_.load()) {
        // The request by the ctrl file is handled only in the master role. On the replica, the auto compaction
        // is the only trigger of a compaction
        if (is_master && boost::filesystem::exists(start_file)) {
            if (!boost::filesystem::remove(start_file)) {
                LOG_LP(ERROR) << "failed to remove file: " << start_file.string();
                return;
            }
            // Do not hold the mutex during the compaction (including the
            // rotation waits); otherwise stop_online_compaction_worker() cannot
            // set the stop flag and shutdown() blocks behind the rotation wait.
            try {
                run_online_compaction(limestone::internal::compaction_trigger::ctrl_file);
            } catch (const limestone_exception& e) {
                if (stop_online_compaction_worker_.load()) {
                    // A rotation given up by a normal shutdown is not an anomaly.
                    LOG_LP(INFO) << "online compaction aborted by shutdown: " << e.what();
                } else {
                    LOG_LP(ERROR) << "failed to compact with online: " << e.what();
                }
            }
        }
        // The auto compaction: at every measurement interval, measure the amount of the WAL that has not been
        // the input of a compaction, and run a rotation and a compaction if it exceeds the threshold. This is
        // handled on the same thread as the request by the ctrl file, one after another, so two compactions
        // never run concurrently.
        if (auto_compaction.threshold_bytes != 0 && std::chrono::steady_clock::now() >= next_measurement) {
            next_measurement = std::chrono::steady_clock::now() + auto_compaction.measurement_interval;
            constexpr std::uint64_t mib = std::uint64_t{1024} * 1024;
            const std::uint64_t amount =
                limestone::internal::measure_uncompacted_wal_bytes(location_, compaction_catalog_->get_detached_pwals());
            std::string_view postponement_reason{};
            if (amount > auto_compaction.threshold_bytes) {
                const epoch_id_type boundary_epoch =
                    is_master ? epoch_id_switched_.load() : impl_->get_received_epoch();
                if (boundary_epoch == 0) {
                    // There is no epoch yet to be the boundary of the rotation. Wait for the next measurement
                    postponement_reason = "no boundary epoch for the rotation yet";
                } else if (impl_->is_backup_in_progress()) {
                    // It cannot run during a backup. Wait for the next measurement
                    postponement_reason = "a backup is in progress";
                } else {
                    LOG_LP(INFO) << "the amount of the WAL exceeded the threshold of the auto compaction: amount = "
                                 << amount / mib << " MiB (" << amount << " bytes), threshold = "
                                 << auto_compaction.threshold_bytes / mib << " MiB";
                    try {
                        run_online_compaction(limestone::internal::compaction_trigger::threshold);
                    } catch (const limestone_exception& e) {
                        if (stop_online_compaction_worker_.load()) {
                            // A rotation given up by a normal shutdown is not an anomaly
                            LOG_LP(INFO) << "auto compaction aborted by shutdown: " << e.what();
                        } else {
                            LOG_LP(ERROR) << "failed to run the auto compaction: " << e.what();
                        }
                    }
                }
            }
            if (! postponement_reason.empty() && postponement_reason != last_postponement_reason) {
                VLOG_LP(log_info) << "auto compaction postponed: " << postponement_reason;
            }
            last_postponement_reason = postponement_reason;
        }
        {
            std::unique_lock<std::mutex> lock(mtx_online_compaction_worker_);
            cv_online_compaction_worker_.wait_for(lock, std::chrono::seconds(1), [this]() {
                return stop_online_compaction_worker_.load();
            });
        }
    }
}

void datastore::stop_online_compaction_worker() {
    {
        std::scoped_lock<std::mutex> lock(mtx_online_compaction_worker_);
        stop_online_compaction_worker_.store(true);
    }
    cv_online_compaction_worker_.notify_all();
}

void datastore::compact_with_online_for_tests() {
    check_after_ready(static_cast<const char*>(__func__));
    run_online_compaction(limestone::internal::compaction_trigger::ctrl_file);
}

void datastore::run_online_compaction(limestone::internal::compaction_trigger trigger) {  // NOLINT(readability-function-cognitive-complexity)
    TRACE_START;

    // Mutual exclusion with a backup: if the removal of the old generation ran between
    // the enumeration and the copy of a backup, the copy of an enumerated file would
    // fail. Compaction is therefore not run during a backup (as blob GC is not), and a
    // backup that begins while a compaction is running waits for the compaction to complete.
    if (! impl_->try_begin_compaction()) {
        LOG_LP(INFO) << "online compaction skipped because a backup is in progress";
        TRACE_END << "return compact_with_online() without compaction (backup in progress)";
        return;
    }
    compaction_running_mark running_mark(*impl_);

    // Take the blob GC boundary and the boundary_version before the rotation. The GC
    // boundary is the minimum of the current next_blob_id and the next_blob_id at the
    // creation of each live blob_pool. No live pool has handed out a blob below it, so a
    // live blob that the scan of the compaction inputs does not see (one not passed to
    // add_entry yet, or one whose entry goes to the pwal after the rotation) is at or
    // above the boundary. next_blob_id must be read before the registry is scanned,
    // which passing it as the argument guarantees.
    blob_id_type blob_gc_boundary =
        impl_->get_live_blob_pool_min_next_blob_id(next_blob_id_.load(std::memory_order_acquire));
    write_version_type boundary_version_copy;
    {
        std::scoped_lock<std::mutex> lock(boundary_mutex_);
        boundary_version_copy = available_boundary_version_;
    }

    // check blob file garbage collection runnable
    bool blob_file_gc_runnable = false;
    bool is_active = blob_file_garbage_collector_->is_active();
    const bool blob_gc_enabled = impl_->get_compaction_settings().blob_gc;
    // This decision is that of the master. The replica decides after the rotation, with the boundary received
    // from the master
    if (blob_gc_enabled && impl_->is_master() && boundary_version_copy.get_major() > compaction_catalog_->get_max_epoch_id() && !is_active) {
        blob_file_gc_runnable = true;
        blob_file_garbage_collector_->shutdown();
    }
    VLOG_LP(log_info) << "blob_gc_enabled: " << blob_gc_enabled
                            << ", blob_gc_boundary: " << blob_gc_boundary
                            << ", boundary_version_copy.get_major(): " << boundary_version_copy.get_major()
                            << ", compaction_catalog_->get_max_epoch_id(): " << compaction_catalog_->get_max_epoch_id()
                            << ", blob_file_garbage_collector_->is_active(): " << is_active
                            << ", blob_file_gc_runnable: " << blob_file_gc_runnable;

    // rotate first
    rotation_result result = rotate_log_files();
    LOG_LP(INFO) << "rotated the log files for the compaction: boundary epoch = " << result.get_epoch_id();

    // The BLOB file GC on the replica. The replica does not know up to which BLOB ID has been issued, so it cannot
    // decide the boundary of the GC by itself. It uses the pair the master sends at each compaction (the boundary
    // epoch of the master E_m and the BLOB ID boundary G_m). Let E_r be the boundary epoch of this compaction. If
    // E_m <= E_r, every reference to a live BLOB below G_m is in an entry of an epoch at or below E_r, and is
    // visible to the scan of this compaction.
    if (! impl_->is_master()) {
        const std::optional<datastore_impl::compaction_boundary> received = impl_->get_received_compaction_boundary();
        // The GC runs on other threads. Starting the next GC while one is running would stop the running one,
        // so the GC is skipped
        const bool previous_gc_active = blob_file_garbage_collector_->is_active();
        if (blob_gc_enabled && received.has_value() && received->boundary_epoch <= result.get_epoch_id()
            && ! previous_gc_active) {
            blob_file_gc_runnable = true;
            blob_gc_boundary = received->blob_id_boundary;
            // The scan of the GC collects the entries whose write_version is below the boundary. Target the
            // entries of the epochs at or below E_r
            boundary_version_copy = write_version_type(result.get_epoch_id() + 1, 0);
            blob_file_garbage_collector_->shutdown();
        }
        VLOG_LP(log_info) << "blob file GC on the replica: enabled = " << blob_gc_enabled
                          << ", boundary received = " << received.has_value()
                          << ", master boundary epoch = " << (received.has_value() ? received->boundary_epoch : 0)
                          << ", blob id boundary = " << (received.has_value() ? received->blob_id_boundary : 0)
                          << ", boundary epoch = " << result.get_epoch_id()
                          << ", previous GC active = " << previous_gc_active
                          << ", runnable = " << blob_file_gc_runnable;
    }

    // select files for compaction
    std::set<std::string> detached_pwals = compaction_catalog_->get_detached_pwals();

    
    for (const auto& filename : detached_pwals) {
        VLOG_LP(log_debug) << "detached_pwals:" << filename;
    }


    std::set<std::string> need_compaction_filenames = select_files_for_compaction(result.get_rotation_end_files(), detached_pwals);
    // Skip compaction when the only input is the current compacted file named by the
    // catalog.
    std::optional<std::string> current_compacted_file_name = impl_->get_current_compacted_file_name();
    if (need_compaction_filenames.empty() ||
        (need_compaction_filenames.size() == 1 && current_compacted_file_name.has_value() &&
         need_compaction_filenames.find(current_compacted_file_name.value()) != need_compaction_filenames.end())) {
        LOG_LP(INFO) << "compaction skipped: no files to compact (trigger = " << trigger << ")";
        TRACE_END << "return compact_with_online() without compaction";
        return;
    }

    for (const auto& filename : need_compaction_filenames) {
        VLOG_LP(log_debug) << "need_compaction_filenames: " << filename;
    }

    // create a temporary directory for online compaction
    boost::filesystem::path compaction_temp_dir = location_ / compaction_catalog::get_compaction_temp_dirname();
    ensure_directory_exists(compaction_temp_dir);

    // Set the appropriate options based on whether blob file GC is executable.
    compaction_options options = [&]() -> compaction_options {
        if (blob_file_gc_runnable) {
            auto gc_snapshot = std::make_unique<blob_file_gc_snapshot>(boundary_version_copy);
            return compaction_options{location_, compaction_temp_dir, recover_max_parallelism_, need_compaction_filenames, std::move(gc_snapshot)};
        }
        return compaction_options{location_, compaction_temp_dir, recover_max_parallelism_, need_compaction_filenames};
    }();
    // The compaction boundary is the rotation boundary (the epoch of rotation_result).
    // The durable epoch cannot serve as the boundary here: the inputs are only the
    // rotated files, so "every entry at or below the boundary is in the inputs" would
    // not hold for it.
    options.set_boundary_epoch(result.get_epoch_id());
    // The compacted WAL file of the current generation is not scanned but is given to the final merge.
    options.set_compacted_input_file_name(current_compacted_file_name);
    options.set_sort_settings(impl_->sort_arena_size_bytes(), impl_->sort_merge_fanin(), impl_->sort_work_dir_parent());
    options.set_locator_settings(impl_->get_locator_settings());

    // Determine the file names of the new generation. The generation number increases
    // monotonically across online and offline compactions.
    std::uint64_t new_generation = compaction_catalog_->get_generation() + 1;
    std::string compacted_file_name = compaction_catalog::get_compacted_filename_for_generation(new_generation);
    std::string carry_file_name = compaction_catalog::get_carry_filename_for_generation(new_generation);
    options.set_output_file_names(compacted_file_name, carry_file_name);

    // The amount of the input is computed only for the log. A file whose size cannot be taken is not counted
    std::uint64_t input_bytes = 0;
    for (const std::string& filename : need_compaction_filenames) {
        boost::system::error_code size_error;
        const boost::uintmax_t size = boost::filesystem::file_size(location_ / filename, size_error);
        if (! size_error) {
            input_bytes += size;
        }
    }
    const std::chrono::steady_clock::time_point compaction_start = std::chrono::steady_clock::now();
    LOG_LP(INFO) << "compaction started: trigger = " << trigger << ", generation = " << new_generation
                 << ", input = " << need_compaction_filenames.size() << " files, " << input_bytes << " bytes";
    // The locator file of the compacted WAL file (create_compaction_output writes it under the same naming rule)
    std::string locator_file_name = locator_format::locator_file_name(compacted_file_name);

    // Keep the file names of the old generation; they are removed after the commit
    // (the old generation leaves by removal, not by becoming a detached pwal).
    std::optional<std::string> old_compacted_file_name = compaction_catalog_->get_current_compacted_file_name();
    std::optional<std::string> old_carry_file_name = compaction_catalog_->get_carry_file();

    // Write phase: write the compacted file (and, if there are snippets beyond the
    // boundary, the carry file) into the temporary directory. An I/O error (a full disk,
    // for instance) has no visible effect because nothing is published yet, so the
    // temporary files are removed and the retry is left to the next compaction request.
    // A malformed compacted WAL file of the current generation (read by the merge) is
    // reported as an I/O error, and fails the compaction in the same way. A malformed
    // pwal file found by the scan terminates the process, as it does at startup.
    compaction_output_result output{};
    try {
        output = create_compaction_output(options);
    } catch (const limestone_io_exception& e) {
        LOG_LP(ERROR) << "online compaction failed while writing the temporary files"
                      << " (will be retried on the next compaction request): " << e.what();
        for (const std::string& name : {compacted_file_name, locator_file_name, carry_file_name}) {
            boost::system::error_code remove_error;
            boost::filesystem::remove(compaction_temp_dir / name, remove_error);
            if (remove_error) {
                LOG_LP(FATAL) << "failed to remove the temporary compaction file '"
                              << (compaction_temp_dir / name).string() << "': " << remove_error.message();
            }
        }
        TRACE_END << "return compact_with_online() after a temporary-file write failure";
        return;
    } catch (const limestone_exception& e) {
        LOG_LP(FATAL) << "online compaction failed: the input files are corrupted: " << e.what();
    } catch (const std::exception& e) {
        LOG_LP(FATAL) << "online compaction failed while writing the temporary files: " << e.what();
    }
    blob_id_type max_blob_id = output.max_blob_id;

    // Publish, commit, then remove the old generation. A failure from here on is
    // unrecoverable and terminates the process: continuing would leave a generation file
    // that the catalog does not record, and the retry would republish under the same
    // generation name. The recovery completes with the orphan removal at the next startup
    // and the restoration of the catalog from its backup.
    boost::filesystem::path compacted_file = location_ / compacted_file_name;
    try {
        // Publish: rename from the temporary directory into the log directory (the
        // generation-suffixed name is unique, so nothing is overwritten).
        // Publish the locator file first (even if the process stops halfway, this never leaves the compacted WAL
        // file without its locator file. A locator file left alone is removed as an orphan at startup)
        safe_rename(compaction_temp_dir / locator_file_name, location_ / locator_file_name);
        safe_rename(compaction_temp_dir / compacted_file_name, compacted_file);
        if (output.carry_written) {
            safe_rename(compaction_temp_dir / carry_file_name, location_ / carry_file_name);
        }
        // persist the result of the renames before recording them in the catalog
        if (impl_->file_ops().fsync_directory(location_) != 0) {
            LOG_AND_THROW_IO_EXCEPTION("Failed to fsync directory: " + location_.string(), errno);
        }
        impl_->on_compaction_after_publish();  // for testing

        // get a set of all files in the location_ directory
        std::set<std::string> files_in_location = get_files_in_directory(location_);

        // check if detached_pwals exist in location_
        for (auto it = detached_pwals.begin(); it != detached_pwals.end();) {
            if (files_in_location.find(*it) == files_in_location.end()) {
                VLOG_LP(log_debug) << "File " << *it << " does not exist in the directory and will be removed from detached_pwals.";
                auto p = location_ / *it;
                impl_->file_registry().subtract(p);
                it = detached_pwals.erase(it);  // Erase and move to the next iterator
            } else {
                ++it;  // Move to the next iterator
            }
        }

        // The compacted and carry files of the old generation have been selected as
        // inputs (so they are in detached_pwals), but they leave by removal rather than
        // as detached pwals, so they are taken out of the set.
        if (old_compacted_file_name.has_value()) {
            detached_pwals.erase(old_compacted_file_name.value());
        }
        if (old_carry_file_name.has_value()) {
            detached_pwals.erase(old_carry_file_name.value());
        }

        // Commit: the catalog update is the only atomic commit point.
        // update_catalog_file keeps max_blob_id monotonically non-decreasing, so the
        // high-water mark recorded by previous compactions is preserved even though
        // max_blob_id here reflects only the freshly compacted files.
        compacted_file_info compacted_file_info{compacted_file_name, 1};
        compaction_catalog_->update_catalog_file(result.get_epoch_id(), max_blob_id, new_generation,
                                                 {compacted_file_info},
                                                 output.carry_written ? std::optional<std::string>(carry_file_name)
                                                                      : std::nullopt,
                                                 detached_pwals);
        // Refresh the synchronized copy of the compacted file name right after the commit.
        impl_->set_current_compacted_file_name(compaction_catalog_->get_current_compacted_file_name());
        impl_->file_registry().add(compacted_file);
        impl_->file_registry().add(location_ / locator_file_name);
        if (output.carry_written) {
            impl_->file_registry().add(location_ / carry_file_name);
        }
        VLOG_LP(log_info) << "compaction generation " << new_generation
                          << " committed (carry: " << (output.carry_written ? "yes" : "no") << ")";
        impl_->on_compaction_after_commit();  // for testing

        // Removal of the old generation: the commit is already done, so continuing
        // after a failure would let the old compacted file be selected as an input of
        // the next compaction by the shape of its name, which could merge two baseline
        // generations.
        // Remove the locator file of the old generation before the compacted WAL file (this never leaves the
        // locator file alone)
        std::optional<std::string> old_locator_file_name{};
        if (old_compacted_file_name.has_value()) {
            old_locator_file_name = locator_format::locator_file_name(old_compacted_file_name.value());
        }
        for (const std::optional<std::string>& old_name :
             {old_locator_file_name, old_compacted_file_name, old_carry_file_name}) {
            if (!old_name.has_value()) {
                continue;
            }
            boost::filesystem::path old_path = location_ / old_name.value();
            boost::system::error_code remove_error;
            boost::filesystem::remove(old_path, remove_error);
            if (remove_error) {
                LOG_LP(FATAL) << "failed to remove the old-generation compaction file '"
                              << old_path.string() << "': " << remove_error.message();
            }
            impl_->file_registry().subtract(old_path);
        }
    } catch (const std::exception& e) {
        LOG_LP(FATAL) << "online compaction failed at the publish/commit/delete phase: " << e.what();
    }

    LOG_LP(INFO) << "compaction finished: trigger = " << trigger << ", generation = " << new_generation
                 << ", elapsed = "
                 << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()
                                                                           - compaction_start).count()
                 << " ms";

    // Notify the replica of the boundary of the compaction. The replica uses it to decide the boundary of the
    // BLOB file GC in its own compaction. The BLOB ID boundary is the value taken before the rotation. The message
    // is sent only on the master of a replication configuration, while a replica is connected
    impl_->send_compaction_boundary(result.get_epoch_id(), blob_gc_boundary);

    // The removal of the detached WAL files. Only the auto compaction does it. The targets are all the files
    // that are in the detached list of the catalog and exist (detached_pwals at this point): not only the input
    // of this compaction but also the files detached by earlier compactions and left. Therefore a file whose
    // removal failed, or a file left because the process stopped in the middle of the removal, is removed by the
    // next auto compaction.
    // The names of the removed files stay in the list of the catalog. The next compaction drops the names that
    // do not exist from the list.
    if (trigger == limestone::internal::compaction_trigger::threshold
        && impl_->get_compaction_settings().delete_detached) {
        std::size_t removed_count = 0;
        for (const std::string& filename : detached_pwals) {
            boost::filesystem::path detached_path = location_ / filename;
            boost::system::error_code remove_error;
            impl_->file_ops().remove(detached_path, remove_error);
            if (remove_error) {
                // The file left is a target of the removal again in the next auto compaction
                LOG_LP(ERROR) << "failed to remove the detached WAL file '" << detached_path.string()
                              << "': " << remove_error.message();
                continue;
            }
            // A backup enumerates the files from the registry of the files in the log directory, so drop the
            // removed file from it
            impl_->file_registry().subtract(detached_path);
            ++removed_count;
        }
        LOG_LP(INFO) << "removed the detached WAL files: " << removed_count << " of " << detached_pwals.size()
                     << " files";
    }

    // blob files garbage collection
    VLOG_LP(log_info) << "options.is_gc_enabled(): " << options.is_gc_enabled() << ", impl_->is_backup_in_progress(): " << impl_->is_backup_in_progress();
    if (options.is_gc_enabled() && !impl_->is_backup_in_progress()) {
        LOG_LP(INFO) << "start blob files garbage collection";
        blob_file_garbage_collector_->scan_blob_files(blob_gc_boundary);
        const blob_gc_entry_container& gc_entries = options.get_gc_snapshot().finalize_snapshot();
        blob_file_garbage_collector_->start_add_gc_exempt_blob_ids();
        for (const auto& entry : gc_entries) {
            for (const auto& blob_id : entry.blob_ids()) {
                blob_file_garbage_collector_->add_gc_exempt_blob_id(blob_id);
            }
        }
        blob_file_garbage_collector_->finalize_add_gc_exempt_blob_ids();
    }

    TRACE_END;
}

std::unique_ptr<blob_pool> datastore::acquire_blob_pool() {
    TRACE_START;

    // Define a lambda function for generating unique blob IDs in a thread-safe manner.
    // This function uses a CAS (Compare-And-Swap) loop to ensure atomic updates to the ID.
    // If the maximum value for blob IDs is reached, the function returns the max value, signaling an overflow condition.
    auto id_generator = [this]() {
        while (true) {
            blob_id_type current = next_blob_id_.load(std::memory_order_acquire); // Load the current ID atomically.
            if (current == std::numeric_limits<blob_id_type>::max()) {
                LOG_LP(ERROR) << "Blob ID overflow detected.";
                return current; // Return max value to indicate overflow.
            }
            if (next_blob_id_.compare_exchange_weak(
                    current,
                    current + 1,
                    std::memory_order_acq_rel, // Ensure atomicity of the update with acquire-release semantics.
                    std::memory_order_acquire)) {
                return current; // Return the successfully updated ID.
            }
        }
    };

    // Register the next_blob_id at the creation of the pool in the live pool registry. The
    // pool starts handing out ids only after it is returned and next_blob_id_ never
    // decreases, so every id the pool hands out is at or above this value. The pool's
    // destructor removes the registration.
    blob_id_type next_blob_id_at_creation = next_blob_id_.load(std::memory_order_acquire);

    // Create a blob_pool_impl instance by passing the ID generator lambda and blob_file_resolver.
    // This approach allows flexible configuration and dependency injection for the blob pool.
    auto pool = std::make_unique<limestone::internal::blob_pool_impl>(
            id_generator,
            impl_->blob_file_resolver(),
            *this);
    impl_->register_live_blob_pool(pool.get(), next_blob_id_at_creation);
    TRACE_END;
    return pool; // Return the constructed blob pool.
}

blob_file datastore::get_blob_file(blob_id_type reference) {
    TRACE_START << "reference=" << reference;
    check_after_ready(static_cast<const char*>(__func__));
    auto path = impl_->resolve_blob_path(reference);
    bool available = reference < next_blob_id_.load(std::memory_order_acquire);
    if (available) {
        try {
            available = boost::filesystem::exists(path);
        } catch (const boost::filesystem::filesystem_error& e) {
            LOG_LP(ERROR) << "Failed to check blob file existence: " << e.what();
            available = false;
        }
    }
    TRACE_END << "path=" << path.string() << ", available=" << available;
    return blob_file(path, available);
}

void datastore::switch_available_boundary_version(write_version_type version) {
    TRACE_FINE_START << "version=" << version.get_major() << "." << version.get_minor();
    {
        std::scoped_lock<std::mutex> lock(boundary_mutex_);
        if (version < available_boundary_version_) {
            LOG_LP(ERROR) << "The new boundary version (" << version.get_major() << ", " 
            << version.get_minor() << ") is smaller than the current boundary version (" 
            << available_boundary_version_.get_major() << ", " 
            << available_boundary_version_.get_minor() << ")";
            return;
        }
    }
    available_boundary_version_ = version;
    TRACE_FINE_END;
}

void datastore::add_persistent_blob_ids(const std::vector<blob_id_type>& blob_ids) {
    std::scoped_lock<std::mutex> lock(persistent_blob_ids_mutex_);
    for (const auto& blob_id : blob_ids) {
        persistent_blob_ids_.insert(blob_id);
    }
}


std::vector<blob_id_type> datastore::check_and_remove_persistent_blob_ids(const std::vector<blob_id_type>& blob_ids) {
    std::scoped_lock<std::mutex> lock(persistent_blob_ids_mutex_);
    std::vector<blob_id_type> not_found_blob_ids;

    for (const auto& blob_id : blob_ids) {
        auto it = persistent_blob_ids_.find(blob_id);
        if (it != persistent_blob_ids_.end()) {
            persistent_blob_ids_.erase(it);
        } else {
            not_found_blob_ids.push_back(blob_id);
        }
    }

    return not_found_blob_ids;
}

void datastore::wait_for_blob_file_garbace_collector_for_tests() const noexcept {
    if (blob_file_garbage_collector_) {
        blob_file_garbage_collector_->wait_for_all_threads();
    }
}

const std::set<boost::filesystem::path>& datastore::files_for_tests() const noexcept {
    return impl_->file_registry().files_for_tests();
}

std::vector<std::unique_ptr<log_channel>> const& datastore::log_channels_for_tests() const noexcept {
    return impl_->log_channels();
}

} // namespace limestone::api
