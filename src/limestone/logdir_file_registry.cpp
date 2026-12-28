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
#include <logdir_file_registry.h>

namespace limestone::internal {

void logdir_file_registry::add(const boost::filesystem::path& file) noexcept {
    std::scoped_lock<std::mutex> lock(mtx_files_);

    files_.insert(file);
}

void logdir_file_registry::subtract(const boost::filesystem::path& file) {
    std::scoped_lock<std::mutex> lock(mtx_files_);

    files_.erase(file);
}

std::set<boost::filesystem::path> logdir_file_registry::files() {
    std::scoped_lock<std::mutex> lock(mtx_files_);

    return files_;
}

const std::set<boost::filesystem::path>& logdir_file_registry::files_for_tests() const noexcept {
    return files_;
}

} // namespace limestone::internal
