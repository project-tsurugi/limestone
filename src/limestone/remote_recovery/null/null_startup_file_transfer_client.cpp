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
#include <remote_recovery/null_startup_file_transfer_client.h>

namespace limestone::internal {

startup_file_transfer_client_base::operation_result null_startup_file_transfer_client::connect() {
    return {false, "RDMA is not enabled in this build (ENABLE_RDMA=OFF)"};
}

// Defined for base I/F completeness. Callers do not reach this method because connect()
// already returns failure.
startup_file_transfer_client_base::operation_result null_startup_file_transfer_client::list_files(
        boost::filesystem::path const& /*remote_dir*/,
        bool /*recursive*/,
        entries_callback_type const& /*callback*/) {
    return {false, "RDMA is not enabled in this build (ENABLE_RDMA=OFF)"};
}

// Defined for base I/F completeness. Callers do not reach this method because connect()
// already returns failure.
startup_file_transfer_client_base::operation_result null_startup_file_transfer_client::pull(
        boost::filesystem::path const& /*remote_path*/,
        boost::filesystem::path const& /*local_path*/) {
    return {false, "RDMA is not enabled in this build (ENABLE_RDMA=OFF)"};
}

// Callers do not get as far as creating the threads for pulls because connect() already
// returns failure.
std::size_t null_startup_file_transfer_client::max_concurrent_pulls() const {
    return 0;
}

startup_file_transfer_client_base::operation_result null_startup_file_transfer_client::disconnect() {
    return {true, ""};
}

} // namespace limestone::internal
