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
#include <remote_recovery/startup_file_transfer_client_factory.h>

#include <remote_recovery/rdma_startup_file_transfer_client.h>

namespace limestone::internal {

std::unique_ptr<startup_file_transfer_client_base> make_startup_file_transfer_client(
        boost::filesystem::path const& log_dir, startup_file_transfer_settings const& settings) {
    return std::make_unique<rdma_startup_file_transfer_client>(log_dir, settings);
}

} // namespace limestone::internal
