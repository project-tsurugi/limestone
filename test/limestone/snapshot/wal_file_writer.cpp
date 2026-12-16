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
#include "wal_file_writer.h"

#include <stdexcept>

#include "log_entry/log_entry.h"

namespace limestone::testing {

using limestone::api::log_entry;

wal_file_writer::wal_file_writer(const boost::filesystem::path& file, limestone::api::epoch_id_type epoch)
    : strm_(fopen(file.c_str(), "w")), epoch_(epoch) {  // NOLINT(*-owning-memory)
    if (strm_ == nullptr) {
        throw std::runtime_error("cannot create file: " + file.string());
    }
    log_entry::begin_session(strm_, epoch_);
}

wal_file_writer::~wal_file_writer() {
    close();
}

void wal_file_writer::add_entry(limestone::api::storage_id_type storage_id, std::string_view key,
                                std::string_view value, limestone::api::write_version_type write_version) {
    log_entry::write(strm_, storage_id, key, value, write_version);
}

void wal_file_writer::add_entry(limestone::api::storage_id_type storage_id, std::string_view key,
                                std::string_view value, limestone::api::write_version_type write_version,
                                const std::vector<limestone::api::blob_id_type>& large_objects) {
    if (large_objects.empty()) {
        add_entry(storage_id, key, value, write_version);
        return;
    }
    log_entry::write_with_blob(strm_, storage_id, key, value, write_version, large_objects);
}

void wal_file_writer::remove_entry(limestone::api::storage_id_type storage_id, std::string_view key,
                                   limestone::api::write_version_type write_version) {
    log_entry::write_remove(strm_, storage_id, key, write_version);
}

void wal_file_writer::add_storage(limestone::api::storage_id_type storage_id,
                                  limestone::api::write_version_type write_version) {
    log_entry::write_add_storage(strm_, storage_id, write_version);
}

void wal_file_writer::remove_storage(limestone::api::storage_id_type storage_id,
                                     limestone::api::write_version_type write_version) {
    log_entry::write_remove_storage(strm_, storage_id, write_version);
}

void wal_file_writer::truncate_storage(limestone::api::storage_id_type storage_id,
                                       limestone::api::write_version_type write_version) {
    log_entry::write_clear_storage(strm_, storage_id, write_version);
}

void wal_file_writer::close() {
    if (strm_ == nullptr) {
        return;
    }
    log_entry::end_session(strm_, epoch_);
    fclose(strm_);  // NOLINT(*-owning-memory)
    strm_ = nullptr;
}

}  // namespace limestone::testing
