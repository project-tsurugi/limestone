/*
 * Copyright 2024-2026 Project Tsurugi.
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

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <iostream>
#include <set>
#include <string>
#include <stdlib.h>  // NOLINT(*-deprecated-headers): <cstdlib> does not provide std::mkdtemp
#include <glog/logging.h>
#include <limestone/logging.h>
#include "logging_helper.h"

#include "limestone/api/datastore.h"
#include "dblog_scan.h"
#include "internal.h"
#include "log_entry/log_entry.h"
#include "limestone_exception_helper.h"
#include "manifest.h"
#include "file_operations.h"
#include "remote_recovery/remote_recovery_marker.h"
#include "compaction_catalog.h"
#include "sort/sort_buffer.h"
#include "sort/sort_settings.h"

// NOLINTBEGIN(performance-avoid-endl)

using namespace limestone::api;
using namespace limestone::internal;

// common options
DEFINE_string(epoch, "", "specify valid epoch upper limit");
// the help of gflags is a const char*, so the string holding the default of compaction (sort_settings) is built first
static const std::string thread_num_help =  // NOLINT(cert-err58-cpp)
    "specify thread num of scanning wal file (subcommand compaction: the number of threads of the sort, default "
    + std::to_string(limestone::internal::sort_settings{}.threads) + ")";
DEFINE_int32(thread_num, 1, thread_num_help.c_str());
DEFINE_bool(h, false, "display help message");
DEFINE_bool(verbose, false, "verbose");

// inspect, repair
DEFINE_bool(cut, false, "repair by cutting for error-truncate and error-broken");
DEFINE_string(rotate, "all", "rotate files");
DEFINE_string(output_format, "human-readable", "format of output (human-readable/machine-readable)");

// compaction
DEFINE_bool(force, false, "(subcommand compaction) skip start prompt");
DEFINE_bool(dry_run, false, "(subcommand compaction) dry run");
DEFINE_bool(make_backup, false, "(subcommand compaction) make backup of target dblogdir");
DEFINE_uint64(sort_arena_size_mb, limestone::internal::sort_settings{}.arena_size_bytes / (std::uint64_t{1024} * 1024),
              "(subcommand compaction) size of the buffer per thread of the sort in MiB (1 to 4096)");
DEFINE_string(sort_work_dir, "",
              "(subcommand compaction) directory under which the sort creates its working directory sorting-XXXXXX, "
              "removed when the sort ends (a crash may leave it) (default: dblogdir)");
DEFINE_uint64(sort_merge_fanin, limestone::internal::sort_settings{}.merge_fanin,
              "(subcommand compaction) number of sorted files the sort merges at once (at least 2)");

enum class subcommand {
    cmd_inspect,
    cmd_repair,
    cmd_compaction,
};

namespace {

using namespace limestone;

void log_and_exit(int error) {
    VLOG(10) << "exiting with code " << error;
    exit(error);
}

/**
 * @brief The settings of the sort of compaction (from the --thread_num and --sort_* options).
 */
struct sort_options {
    limestone::internal::sort_settings settings{};
    boost::filesystem::path work_dir_parent{};  // dblogdir if empty
};

/**
 * @brief Checks the --sort_* options and makes the settings of the sort. A violation writes a LOG(ERROR) and exits
 *        with code 64.
 * @param thread_num the checked number of threads
 * @return the settings of the sort
 */
sort_options parse_sort_options(int thread_num) {
    constexpr std::uint64_t mib = std::uint64_t{1024} * 1024;
    constexpr std::uint64_t max_arena_size_mb = limestone::internal::sort_buffer::max_arena_size_bytes / mib;
    if (FLAGS_sort_arena_size_mb < 1 || FLAGS_sort_arena_size_mb > max_arena_size_mb) {
        LOG(ERROR) << "invalid value for --sort_arena_size_mb option: " << FLAGS_sort_arena_size_mb
                   << " (must be between 1 and " << max_arena_size_mb << ")";
        log_and_exit(64);
    }
    if (FLAGS_sort_merge_fanin < 2) {
        LOG(ERROR) << "invalid value for --sort_merge_fanin option: " << FLAGS_sort_merge_fanin
                   << " (must be at least 2)";
        log_and_exit(64);
    }
    boost::filesystem::path work_dir_parent{FLAGS_sort_work_dir};
    boost::system::error_code ec;
    if (! work_dir_parent.empty() && ! boost::filesystem::is_directory(work_dir_parent, ec)) {
        LOG(ERROR) << "invalid value for --sort_work_dir option: " << work_dir_parent.string()
                   << " (must be an existing directory)";
        log_and_exit(64);
    }
    sort_options sort{};
    sort.settings.threads = thread_num;
    sort.settings.arena_size_bytes = FLAGS_sort_arena_size_mb * mib;
    sort.settings.merge_fanin = FLAGS_sort_merge_fanin;
    sort.work_dir_parent = std::move(work_dir_parent);
    return sort;
}

// the names of the files recorded by the compaction catalog whose content is in the compacted WAL file: the compacted
// WAL files and the detached pwals (the inputs of the compaction, which remain until they are deleted by the operator)
std::set<std::string> compacted_file_names(const compaction_catalog& catalog) {
    std::set<std::string> names = catalog.get_detached_pwals();
    for (const compacted_file_info& info : catalog.get_compacted_files()) {
        names.insert(info.get_file_name());
    }
    return names;
}

void inspect(dblog_scan &ds, std::optional<epoch_id_type> epoch) {
    std::cout << "persistent-format-version: 1" << std::endl;
    epoch_id_type ld_epoch{};
    try {
        ld_epoch = ds.last_durable_epoch_in_dir();
    } catch (limestone_exception& ex) {
        LOG(ERROR) << "reading epoch file is failed: " << ex.what();
        log_and_exit(64);
    }
    std::cout << "durable-epoch: " << ld_epoch << std::endl;
    std::atomic_size_t count_normal_entry = 0;
    std::atomic_size_t count_remove_entry = 0;
    std::atomic_size_t count_storage_entry = 0;
    ds.set_process_at_nondurable_epoch_snippet(dblog_scan::process_at_nondurable::report);
    ds.set_process_at_truncated_epoch_snippet(dblog_scan::process_at_truncated::report);
    ds.set_process_at_damaged_epoch_snippet(dblog_scan::process_at_damaged::report);
    ds.set_fail_fast(false);
    dblog_scan::parse_error::code max_ec{};
    epoch_id_type max_appeared_epoch = ds.scan_pwal_files(epoch.value_or(ld_epoch), [&](log_entry& e, int){
        switch (e.type()) {
        case log_entry::entry_type::normal_entry:
        case log_entry::entry_type::normal_with_blob:
            VLOG(50) << "normal";
            count_normal_entry++;
            break;
        case log_entry::entry_type::remove_entry:
            VLOG(50) << "remove";
            count_remove_entry++;
            break;
        case log_entry::entry_type::clear_storage:
        case log_entry::entry_type::add_storage:
        case log_entry::entry_type::remove_storage:
            VLOG(50) << "storage";
            count_storage_entry++;
            break;
        default:
            LOG(ERROR) << static_cast<int>(e.type());
            break;
        }
    }, [](log_entry::read_error& ec){
        VLOG(30) << "ERROR " << ec.value() << " : " << ec.message();
        return false;
    }, &max_ec);
    std::cout << "max-appeared-epoch: " << max_appeared_epoch << std::endl;
    std::cout << "count-durable-wal-entries: " << (count_normal_entry + count_remove_entry + count_storage_entry) << std::endl;
    VLOG(10) << "scan_pwal_files done, max_ec = " << max_ec;
    switch (max_ec) {
    case dblog_scan::parse_error::ok:
        std::cout << "status: OK" << std::endl;
        log_and_exit(0);
    case dblog_scan::parse_error::repaired:
    case dblog_scan::parse_error::broken_after_tobe_cut:
        LOG(FATAL) << "status: unreachable " << max_ec;
    case dblog_scan::parse_error::broken_after:
    case dblog_scan::parse_error::broken_after_marked:
    case dblog_scan::parse_error::nondurable_entries:
        std::cout << "status: auto-repairable" << std::endl;
        log_and_exit(1);  // FIXME: conflicts with gflags error code
    case dblog_scan::parse_error::corrupted_durable_entries:
    case dblog_scan::parse_error::unexpected:
        std::cout << "status: unrepairable" << std::endl;
        log_and_exit(2);
    case dblog_scan::parse_error::failed:
        std::cout << "status: cannot-check" << std::endl;
        log_and_exit(64);
    }
}

void repair(dblog_scan &ds, std::optional<epoch_id_type> epoch) {
    epoch_id_type ld_epoch{};
    if (epoch.has_value()) {
        ld_epoch = epoch.value();
    } else {
        try {
            ld_epoch = ds.last_durable_epoch_in_dir();
        } catch (limestone_exception& ex) {
            LOG(ERROR) << "reading epoch file is failed: " << ex.what();
            log_and_exit(64);
        }
        std::cout << "durable-epoch: " << ld_epoch << std::endl;
    }
    ds.set_process_at_nondurable_epoch_snippet(dblog_scan::process_at_nondurable::repair_by_mark);
    ds.set_process_at_truncated_epoch_snippet(FLAGS_cut ? dblog_scan::process_at_truncated::repair_by_cut : dblog_scan::process_at_truncated::repair_by_mark);
    ds.set_process_at_damaged_epoch_snippet(FLAGS_cut ? dblog_scan::process_at_damaged::repair_by_cut : dblog_scan::process_at_damaged::repair_by_mark);
    ds.set_fail_fast(false);

    VLOG(30) << "detach all pwal files";
    ds.detach_wal_files();
    ds.rescan_directory_paths();
    std::atomic_size_t count_wal_entry = 0;
    dblog_scan::parse_error::code max_ec{};
    ds.scan_pwal_files(ld_epoch, [&count_wal_entry](log_entry&, int){ count_wal_entry++; },
                       [](log_entry::read_error& e) -> bool {
        LOG_LP(ERROR) << "this pwal file is broken: " << e.message();
        return false;
    }, &max_ec);
    VLOG(10) << "scan_pwal_files done, max_ec = " << max_ec;
    VLOG(10) << "count-durable-wal-entries: " << count_wal_entry;
    switch (max_ec) {
    case dblog_scan::parse_error::ok:
        std::cout << "status: OK" << std::endl;
        log_and_exit(0);
    case dblog_scan::parse_error::repaired:
    case dblog_scan::parse_error::broken_after_marked:
        std::cout << "status: repaired" << std::endl;
        log_and_exit(0);
    case dblog_scan::parse_error::broken_after_tobe_cut:
        LOG(FATAL) << "status: unreachable " << max_ec;
    case dblog_scan::parse_error::broken_after:
    case dblog_scan::parse_error::nondurable_entries:
    case dblog_scan::parse_error::corrupted_durable_entries:
    case dblog_scan::parse_error::unexpected:
        std::cout << "status: unrepairable" << std::endl;
        log_and_exit(16);
    case dblog_scan::parse_error::failed:
        std::cout << "status: cannot-check" << std::endl;
        log_and_exit(64);
    }
}


boost::filesystem::path make_work_dir_next_to(const boost::filesystem::path& target_dir) {
    // assume: already checked existence and is_dir
    return make_tmp_dir_next_to(target_dir, ".work_XXXXXX");
}

boost::filesystem::path make_backup_dir_next_to(const boost::filesystem::path& target_dir) {
    return make_tmp_dir_next_to(target_dir, ".backup_XXXXXX");
}

// synchronizes the data of file to disk
void sync_file(const boost::filesystem::path& file) {
    int fd = ::open(file.c_str(), O_RDONLY);  // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    if (fd < 0) {
        LOG_AND_THROW_IO_EXCEPTION("failed to open the file to synchronize it: " + file.string(), errno);
    }
    if (::fsync(fd) != 0) {
        int error_code = errno;
        ::close(fd);
        LOG_AND_THROW_IO_EXCEPTION("failed to synchronize the file: " + file.string(), error_code);
    }
    if (::close(fd) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("failed to close the synchronized file: " + file.string(), errno);
    }
}

// synchronizes the entries of dir to disk
void sync_directory(const boost::filesystem::path& dir) {
    real_file_operations ops;
    if (ops.fsync_directory(dir) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("failed to synchronize the directory: " + dir.string(), errno);
    }
}

// synchronizes the data of every file and the entries of every directory under dir, recursively
void sync_tree(const boost::filesystem::path& dir) {
    boost::system::error_code ec;
    for (boost::filesystem::recursive_directory_iterator it(dir, ec), end; it != end && !ec; it.increment(ec)) {
        if (boost::filesystem::is_directory(it->path())) {
            sync_directory(it->path());
        } else if (boost::filesystem::is_regular_file(it->path())) {
            sync_file(it->path());
        }
    }
    if (ec) {
        LOG_AND_THROW_IO_EXCEPTION("failed to scan the directory to synchronize it: " + dir.string(), ec);
    }
    sync_directory(dir);
}

// persists the contents of the work directory tmp before the swap, as tmp becomes from_dir itself. The catalog, the
// epoch file and the compacted file were synchronized when written; the copied manifest and (with a backup) the
// copied BLOB files were not, so they are synchronized here. Otherwise the BLOB directory was moved by rename and its
// contents are durable already, so synchronizing the entries of tmp is enough
void sync_work_directory(const boost::filesystem::path& tmp, bool blob_copied) {
    sync_file(tmp / std::string(manifest::file_name));
    if (blob_copied && boost::filesystem::exists(tmp / "blob")) {
        sync_tree(tmp / "blob");
    }
    sync_directory(tmp);
}

/**
 * @brief Carries over the existing compaction catalog (and its backup) from from_dir
 *        into the work directory tmp and loads it from there.
 *
 * If from_dir has no catalog (a directory that was never compacted), the empty catalog
 * created by setup_initial_logdir(tmp) is used instead.
 *
 * @param from_dir the original log directory
 * @param tmp the working directory, already initialized by setup_initial_logdir
 * @return the catalog loaded in tmp
 * @throws limestone_exception when the catalog cannot be read nor recovered from its backup
 */
compaction_catalog carry_over_compaction_catalog(boost::filesystem::path const& from_dir, boost::filesystem::path const& tmp) {
    // tmp eventually replaces from_dir, so carrying over the catalog preserves the
    // high-water marks recorded by previous compactions: update_catalog_file keeps
    // max_blob_id monotonically non-decreasing, so the freshly computed value (which
    // reflects only blobs still referenced by live entries) never lowers it and blob
    // IDs are never reused. Loading happens on the copy in tmp rather than on from_dir
    // because a recovery from the backup catalog renames files; keeping from_dir
    // untouched also preserves the invariance of a dry run.
    auto copy_catalog_file = [&](const std::string& filename) -> bool {
        boost::filesystem::path src = from_dir / filename;
        boost::system::error_code ec;
        bool present = boost::filesystem::exists(src, ec);
        // A non-existent file is the normal case (boost reports it via ec as ENOENT).
        // Any other error (permission, I/O, ...) must not be silently ignored: skipping
        // the copy would drop the catalog carry-over and let later processing run on an
        // inconsistent state.
        if (ec && ec != boost::system::errc::no_such_file_or_directory) {
            LOG_AND_THROW_IO_EXCEPTION("failed to check existence of compaction catalog file: " + src.string(), ec);
        }
        if (present) {
            boost::filesystem::copy_file(src, tmp / filename, boost::filesystem::copy_options::overwrite_existing, ec);
            if (ec) {
                LOG_AND_THROW_IO_EXCEPTION("failed to copy compaction catalog file: " + src.string(), ec);
            }
        }
        return present;
    };
    bool const catalog_copied = copy_catalog_file(compaction_catalog::get_catalog_filename());
    bool const backup_copied = copy_catalog_file(compaction_catalog::get_catalog_backup_filename());
    // "No catalog, backup present" is the window of a crash in the middle of a catalog
    // update. In that case, if the empty catalog that setup_initial_logdir created in
    // tmp remained, from_catalog_file would read it successfully and the recovery from
    // the backup would not fire. Remove the empty catalog so that the recovery path
    // (restore_from_backup) takes over.
    if (!catalog_copied && backup_copied) {
        boost::system::error_code remove_ec;
        boost::filesystem::remove(tmp / compaction_catalog::get_catalog_filename(), remove_ec);
        if (remove_ec) {
            LOG_AND_THROW_IO_EXCEPTION(
                "failed to remove the initial compaction catalog in the working directory: " +
                (tmp / compaction_catalog::get_catalog_filename()).string(), remove_ec);
        }
    }

    VLOG_LP(log_info) << "loading the carried-over compaction catalog in " << tmp;
    // tmp always has a catalog here (setup_initial_logdir created an empty one, possibly
    // overwritten by the carry-over above), so loading only fails when the carried-over
    // catalog and its backup are both unreadable. In that case abort with a clear message
    // rather than silently proceeding, which would lose the blob-id high-water mark.
    try {
        return compaction_catalog::from_catalog_file(tmp);
    } catch (const limestone_exception& ex) {
        LOG_AND_THROW_EXCEPTION(
            "the existing compaction catalog in " + from_dir.string() +
            " is unreadable and could not be recovered; offline compaction was aborted to"
            " avoid losing the blob-id high-water mark (cause: " + ex.what() + ")");
    }
}

/**
 * @brief copies the manifest file from the original log directory to the working directory.
 *
 * setup_initial_logdir() creates a brand-new manifest in the working directory, which would
 * replace the original instance_uuid with a freshly generated one. Overwrite it with the
 * original manifest so that the instance identity survives offline compaction. The manifest
 * in from_dir is guaranteed to exist and to be migrated to the current format version because
 * main() calls manifest::acquire_lock() and check_and_migrate_logdir_format() beforehand.
 * @param from_dir the original log directory
 * @param tmp the working directory the compacted log is assembled in
 */
void carry_over_manifest_file(
        boost::filesystem::path const& from_dir, boost::filesystem::path const& tmp) {
    boost::filesystem::path src = from_dir / std::string(manifest::file_name);
    boost::system::error_code ec;
    bool present = boost::filesystem::exists(src, ec);
    if (ec && ec != boost::system::errc::no_such_file_or_directory) {
        LOG_AND_THROW_IO_EXCEPTION(
                "failed to check existence of manifest file: " + src.string(), ec);
    }
    if (!present) {
        // must not happen: main() has already acquired the lock on this file
        LOG_AND_THROW_EXCEPTION("manifest file not found in dblogdir: " + src.string());
    }
    boost::filesystem::copy_file(src, tmp / std::string(manifest::file_name),
                                 boost::filesystem::copy_options::overwrite_existing, ec);
    if (ec) {
        LOG_AND_THROW_IO_EXCEPTION("failed to copy manifest file: " + src.string(), ec);
    }
}

/**
 * @brief recursively copies a directory tree.
 * @param src the source directory (must exist)
 * @param dst the destination directory (created by this function)
 */
void copy_directory_recursively(
        boost::filesystem::path const& src, boost::filesystem::path const& dst) {
    boost::system::error_code ec;
    boost::filesystem::create_directories(dst, ec);
    if (ec) {
        LOG_AND_THROW_IO_EXCEPTION("failed to create directory: " + dst.string(), ec);
    }
    boost::filesystem::copy(src, dst,
            boost::filesystem::copy_options::recursive |
            boost::filesystem::copy_options::overwrite_existing, ec);
    if (ec) {
        LOG_AND_THROW_IO_EXCEPTION("failed to copy directory: " + src.string(), ec);
    }
}

/**
 * @brief carries the blob directory over from the original log directory to the working directory.
 *
 * Without this step the blob data would be lost when from_dir is removed (or renamed away for
 * backup) and replaced by the working directory. When make_backup is requested the blob
 * directory is copied so that the backup keeps its own blob data; otherwise it is moved by
 * rename. The move requires from_dir and tmp to be on the same filesystem; the working
 * directory is created next to from_dir, so this holds, and the rename below is a
 * defense-in-depth check that should not normally fail.
 * @param from_dir the original log directory
 * @param tmp the working directory the compacted log is assembled in
 * @param make_backup true if from_dir is kept as a backup, so blob data must remain in it
 */
void carry_over_blob_directory(
        boost::filesystem::path const& from_dir, boost::filesystem::path const& tmp,
        bool make_backup) {
    boost::filesystem::path src = from_dir / "blob";
    boost::system::error_code ec;
    bool present = boost::filesystem::exists(src, ec);
    if (ec && ec != boost::system::errc::no_such_file_or_directory) {
        LOG_AND_THROW_IO_EXCEPTION(
                "failed to check existence of blob directory: " + src.string(), ec);
    }
    if (!present) {
        return;  // no blob data; nothing to carry over
    }
    boost::filesystem::path dst = tmp / "blob";
    if (make_backup) {
        VLOG_LP(log_info) << "copying blob directory " << src << " to " << dst;
        copy_directory_recursively(src, dst);
        return;
    }
    VLOG_LP(log_info) << "moving blob directory " << src << " to " << dst;
    boost::filesystem::rename(src, dst, ec);
    if (ec) {
        LOG_AND_THROW_IO_EXCEPTION("failed to move blob directory: " + src.string(), ec);
    }
}

void compaction(dblog_scan &ds, const sort_options& sort) {
    // The --epoch option is not meaningful for compaction: it never restricts the
    // compacted data, so it is ignored here (consistent with other options that do
    // not apply to a given subcommand). The durable epoch recorded in the log
    // directory is always used.
    epoch_id_type ld_epoch{};
    try {
        ld_epoch = ds.last_durable_epoch_in_dir();
    } catch (limestone_exception& ex) {
        LOG(ERROR) << "reading epoch file is failed: " << ex.what();
        log_and_exit(64);
    }
    std::cout << "durable-epoch: " << ld_epoch << std::endl;
    std::cout << "sort-threads: " << sort.settings.threads << std::endl;
    auto from_dir = ds.get_dblogdir();
    {
        auto p = from_dir;  // make copy
        remove_trailing_dir_separators(p);
        if (boost::filesystem::is_symlink(p)) {
            LOG(ERROR) << "dblogdir is symlink; compaction target must not be symlink";
            log_and_exit(64);
        }
    }
    // The working directory is created next to from_dir, on the same filesystem, so the
    // blob move and the final rename onto from_dir stay within one filesystem. It is a
    // freshly created empty directory dedicated to this run, so it never clobbers the
    // user's data.
    boost::filesystem::path tmp = make_work_dir_next_to(from_dir);
    std::cout << "working-directory: " << tmp << std::endl;

    if (!FLAGS_force) {
        // prompt
        char yn = 'N';
        std::cout << "execute? (y/N) ";
        std::cin >> yn;
        if (yn != 'y' && yn != 'Y') {
            LOG(ERROR) << "aborted";
            log_and_exit(0);
        }
    }

    setup_initial_logdir(tmp);

    // Carry over the original manifest so that the instance_uuid is preserved
    // (see the offline compaction blob-loss issue).
    carry_over_manifest_file(from_dir, tmp);

    // Carry over and load the catalog before the scan: it names the current generation,
    // which the orphan exclusion and the output naming below depend on.
    compaction_catalog catalog = carry_over_compaction_catalog(from_dir, tmp);

    // Input selection with the orphan rule of the startup path: a compaction output that
    // the catalog does not record is a crash remnant, and reading it as an ordinary WAL
    // could resurrect an old value through a tie of zero write versions. dblogutil does
    // not pass through the startup orphan removal (datastore::ready), so the same rule is
    // applied here by excluding orphans from the input; the rebuild of the log directory
    // then drops them physically (and leaves from_dir untouched under --dry_run).
    std::set<std::string> input_file_names;
    boost::system::error_code list_ec;
    for (boost::filesystem::directory_iterator it(from_dir, list_ec), end; it != end && !list_ec; it.increment(list_ec)) {
        if (!dblog_scan::is_wal(it->path())) {
            continue;
        }
        std::string filename = it->path().filename().string();
        if (catalog.is_orphan_compaction_file(filename)) {
            LOG_LP(INFO) << "excluding the orphan compaction file (not recorded by the compaction catalog)"
                            " from the compaction input: " << it->path().string();
            continue;
        }
        input_file_names.insert(filename);
    }
    if (list_ec) {
        LOG_AND_THROW_IO_EXCEPTION("failed to scan log directory: " + from_dir.string(), list_ec);
    }

    // Nothing to compact when the log directory holds no input pwal file: producing an
    // (empty) compacted file and registering it in the catalog would only add a file that
    // carries no data. Online compaction skips the compaction in this case as well. Note
    // that the compacted file itself is a pwal file, so a directory holding only a
    // compacted file is still compacted: the compacted file is an input of the compaction
    // and must be carried over into the rebuilt directory.
    bool const compacted_file_created = !input_file_names.empty();
    // The offline output takes the next generation name, with the same numbering as the
    // online compaction. No carry file is produced: the boundary of the offline
    // compaction is the durable epoch, and without a boundary epoch in the options the
    // carry pass does not run.
    std::uint64_t const new_generation = catalog.get_generation() + 1;
    blob_id_type max_blob_id{};
    if (compacted_file_created) {
        VLOG_LP(log_info) << "making compact pwal file to " << tmp;
        compaction_options options{from_dir, tmp, sort.settings.threads, input_file_names};
        options.set_output_file_names(compaction_catalog::get_compacted_filename_for_generation(new_generation),
                                      compaction_catalog::get_carry_filename_for_generation(new_generation));
        options.set_sort_settings(sort.settings.arena_size_bytes, sort.settings.merge_fanin, sort.work_dir_parent);
        // The compacted WAL file of the current generation is not scanned but is given to the final merge.
        options.set_compacted_input_file_name(catalog.get_current_compacted_file_name());
        max_blob_id = create_compaction_output(options).max_blob_id;
    } else {
        VLOG_LP(log_info) << "no pwal file to compact in " << from_dir;
    }

    // epoch file
    VLOG_LP(log_info) << "making compact epoch file to " << tmp;
    FILE* strm = fopen((tmp / "epoch").c_str(), "a");  // NOLINT(*-owning-memory)
    if (!strm) {
        LOG_AND_THROW_IO_EXCEPTION("fopen failed", errno);
    }
    // TODO: if to-flat mode, set ld_epoch := 1
    log_entry::durable_epoch(strm, ld_epoch);
    if (fflush(strm) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fflush failed", errno);
    }
    if (fsync(fileno(strm)) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fsync failed", errno);
    }
    if (fclose(strm) != 0) {  // NOLINT(*-owning-memory)
        LOG_AND_THROW_IO_EXCEPTION("fclose failed", errno);
    }

    // Update the carried-over catalog (kept in tmp) so that the compacted file is
    // registered. Without this, a subsequent startup treats the directory as if no
    // compaction had been performed, and remove entries are dropped from the snapshot,
    // resurrecting deleted records. The generation advances only when a new compacted
    // file was produced; no carry file is recorded.
    VLOG_LP(log_info) << "updating compaction catalog in " << tmp;
    std::set<compacted_file_info> compacted_files{};
    if (compacted_file_created) {
        compacted_files.emplace(compaction_catalog::get_compacted_filename_for_generation(new_generation), 1);
    }
    catalog.update_catalog_file(ld_epoch, max_blob_id,
                                compacted_file_created ? new_generation : catalog.get_generation(),
                                compacted_files, std::nullopt, {});

    if (FLAGS_dry_run) {
        std::cout << "compaction will be successfully completed (dry-run mode)" << std::endl;
        VLOG_LP(log_info) << "deleting work directory " << tmp;
        boost::filesystem::remove_all(tmp);
        return;
    }

    // Carry over the blob data after the dry-run check so that a dry run never
    // touches from_dir, and right before the directory swap below.
    carry_over_blob_directory(from_dir, tmp, FLAGS_make_backup);

    VLOG_LP(log_info) << "synchronizing the work directory " << tmp;
    sync_work_directory(tmp, FLAGS_make_backup);

    if (FLAGS_make_backup) {
        auto bkdir = make_backup_dir_next_to(from_dir);
        VLOG_LP(log_info) << "renaming " << from_dir << " to " << bkdir << " for backup";
        boost::filesystem::rename(from_dir, bkdir);
        // Report the backup destination so the user can locate it; the path is
        // generated internally and otherwise only visible in verbose logs.
        std::cout << "backup-directory: " << bkdir << std::endl;
    } else {
        VLOG_LP(log_info) << "deleting " << from_dir;
        boost::filesystem::remove_all(from_dir);
    }
    VLOG_LP(log_info) << "renaming " << tmp << " to " << from_dir;
    boost::filesystem::rename(tmp, from_dir);
    // persist the renames of the swap (and the removal of from_dir) before reporting the success. tmp is created
    // as a normalized absolute path, so its parent is the parent of from_dir
    sync_directory(tmp.parent_path());

    std::cout << "compaction was successfully completed: " << from_dir << std::endl;
}

}

namespace limestone {

int main(char *dir, subcommand mode) {  // NOLINT
    if (FLAGS_verbose) {
        if (FLAGS_v < log_debug) { // NOLINT(readability-use-std-min-max)
            FLAGS_v = log_debug;
        }
    }
    // --epoch is used only by the inspect and repair subcommands. For other
    // subcommands it is ignored without even being validated, so that options
    // belonging to other subcommands never affect the current one.
    bool const uses_epoch = (mode == subcommand::cmd_inspect || mode == subcommand::cmd_repair);
    std::optional<epoch_id_type> opt_epoch;
    if (!uses_epoch || FLAGS_epoch.empty()) {
        opt_epoch = std::nullopt;
    } else {
        std::size_t idx{};
        bool error = false;
        try {
            opt_epoch = std::stoul(FLAGS_epoch, &idx);
        } catch (std::exception& e) {
            error = true;
        }
        if (error || FLAGS_epoch[idx] != '\0') {
            LOG(ERROR) << "invalid value for --epoch option";
            log_and_exit(64);
        }
    }
    // --thread_num: the number of threads of the scan (inspect, repair) or of the sort (compaction). gflags has one
    // default, so compaction without the option uses the default of the sort. A value below 1 is a misconfiguration,
    // and the process exits without starting the processing
    int thread_num = FLAGS_thread_num;
    if (mode == subcommand::cmd_compaction && gflags::GetCommandLineFlagInfoOrDie("thread_num").is_default) {
        thread_num = sort_settings{}.threads;
    }
    if (thread_num < 1) {
        LOG(ERROR) << "invalid value for --thread_num option: " << thread_num << " (must be at least 1)";
        log_and_exit(64);
    }
    // --sort_* is used only by compaction (not even checked for the other subcommands, as with --epoch)
    sort_options sort{};
    if (mode == subcommand::cmd_compaction) {
        sort = parse_sort_options(thread_num);
    }
    boost::filesystem::path p(dir);
    std::cout << "dblogdir: " << p << std::endl;
    if (!boost::filesystem::exists(p)) {
        LOG(ERROR) << "dblogdir not exists";
        log_and_exit(64);
    }
    try {
        // A log directory with the marker file is incomplete: the remote recovery into it did not complete. It is
        // checked before the lock is acquired and the format version of the log directory is migrated
        real_file_operations file_ops;
        remote_recovery_marker::verify_absent(p, file_ops);
        int lock_fd = manifest::acquire_lock(p);
        if (lock_fd == -1) {
            int const lock_errno = errno;
            if (lock_errno == EWOULDBLOCK) {
                LOG(ERROR) << "Log directory " << p
                           << " is already in use by another process. Operation aborted.";
            } else {
                LOG(ERROR) << "Failed to acquire the lock of the manifest file in log directory " << p << ": "
                           << std::strerror(lock_errno)  // NOLINT(concurrency-mt-unsafe)
                           << ". Operation aborted.";
            }
            log_and_exit(64);
        }
        // The migration rewrites files, so it is performed after confirming that the lock is acquired
        check_and_migrate_logdir_format(p);
        dblog_scan ds(p);
        ds.set_thread_num(thread_num);
        if (mode == subcommand::cmd_inspect || mode == subcommand::cmd_repair) {
            // The files whose content is already in the compacted WAL file (the compacted WAL file itself and the
            // detached pwals recorded by the catalog) are not scanned, as at startup
            ds.set_excluded_file_names(compacted_file_names(compaction_catalog::from_catalog_file(p)));
            ds.rescan_directory_paths();
        }
        if (mode == subcommand::cmd_inspect) inspect(ds, opt_epoch);
        if (mode == subcommand::cmd_repair) repair(ds, opt_epoch);
        if (mode == subcommand::cmd_compaction) compaction(ds, sort);
        close(lock_fd);
    } catch (limestone_exception& e) {
        LOG(ERROR) << e.what();
        log_and_exit(64);
    }
    return 0;
}

}

int main(int argc, char *argv[]) {  // NOLINT
    gflags::SetUsageMessage("Tsurugi dblog maintenance command\n\n"
                            //"usage: tglogutil {inspect | repair | compaction} [options] <dblogdir>"
                            "usage: tglogutil {repair | compaction} [options] <dblogdir>"
                            );
    FLAGS_logtostderr = true;
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    const char *arg0 = argv[0];  // NOLINT(*-pointer-arithmetic)
    google::InitGoogleLogging(arg0);
    subcommand mode{};
    auto usage = [&arg0]() {
        //std::cout << "usage: " << arg0 << " {inspect | repair | compaction} [options] <dblogdir>" << std::endl;
        std::cout << "usage: " << arg0 << " {repair | compaction} [options] <dblogdir>" << std::endl;
        log_and_exit(1);
    };
    if (FLAGS_h) {
        gflags::ShowUsageWithFlags(arg0);
        exit(1);
    }
    if (argc < 3) {
        LOG(ERROR) << "missing parameters";
        usage();
    }
    const char *arg1 = argv[1];  // NOLINT(*-pointer-arithmetic)
    if (strcmp(arg1, "inspect") == 0) {
        LOG(WARNING) << "WARNING: subcommand 'inspect' is under development";
        mode = subcommand::cmd_inspect;
    } else if (strcmp(arg1, "repair") == 0) {
        mode = subcommand::cmd_repair;
    } else if (strcmp(arg1, "compaction") == 0) {
        mode = subcommand::cmd_compaction;
    } else {
        LOG(ERROR) << "unknown subcommand: " << arg1;
        usage();
    }
    return limestone::main(argv[2], mode);  // NOLINT(*-pointer-arithmetic)
}
// NOLINTEND(performance-avoid-endl)