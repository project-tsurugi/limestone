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

#include <cstdio>
#include <string_view>
#include <vector>

#include <boost/filesystem.hpp>

#include <limestone/api/blob_id_type.h>
#include <limestone/api/epoch_id_type.h>
#include <limestone/api/storage_id_type.h>
#include <limestone/api/write_version_type.h>

namespace limestone::testing {

/**
 * @brief writes one session of data in the WAL format to a file of the given name, for tests.
 * @details creates a file in the same format as log_channel does, without going through datastore and
 * log_channel. The constructor creates the file and writes the begin marker of the session; close() writes
 * the end marker and closes the file.
 */
class wal_file_writer {
public:
    /**
     * @brief creates the file and writes the begin marker of the session.
     * @param file the file to create
     * @param epoch the epoch of the session
     */
    explicit wal_file_writer(const boost::filesystem::path& file, limestone::api::epoch_id_type epoch = 0);
    /**
     * @brief calls close().
     */
    ~wal_file_writer();

    wal_file_writer(const wal_file_writer&) = delete;
    wal_file_writer& operator=(const wal_file_writer&) = delete;
    wal_file_writer(wal_file_writer&&) = delete;
    wal_file_writer& operator=(wal_file_writer&&) = delete;

    /**
     * @brief writes a normal entry.
     */
    void add_entry(limestone::api::storage_id_type storage_id, std::string_view key, std::string_view value,
                   limestone::api::write_version_type write_version);
    /**
     * @brief writes an entry with BLOB references. Writes a normal entry if large_objects is empty.
     */
    void add_entry(limestone::api::storage_id_type storage_id, std::string_view key, std::string_view value,
                   limestone::api::write_version_type write_version,
                   const std::vector<limestone::api::blob_id_type>& large_objects);
    /**
     * @brief writes a remove entry.
     */
    void remove_entry(limestone::api::storage_id_type storage_id, std::string_view key,
                      limestone::api::write_version_type write_version);
    /**
     * @brief writes an add-storage entry.
     */
    void add_storage(limestone::api::storage_id_type storage_id, limestone::api::write_version_type write_version);
    /**
     * @brief writes a remove-storage entry.
     */
    void remove_storage(limestone::api::storage_id_type storage_id, limestone::api::write_version_type write_version);
    /**
     * @brief writes a clear-storage entry.
     */
    void truncate_storage(limestone::api::storage_id_type storage_id, limestone::api::write_version_type write_version);

    /**
     * @brief writes the end marker of the session and closes the file. Subsequent calls do nothing.
     */
    void close();

private:
    FILE* strm_{};
    limestone::api::epoch_id_type epoch_{};
};

}  // namespace limestone::testing
