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
#include <iostream>
#include <string>
#include <vector>

#include <boost/filesystem.hpp>
#include <glog/logging.h>

#include "log_transfer_environment.h"
#include "remote_recovery/log_sender.h"
#include "remote_recovery/log_sender_settings.h"

// NOLINTBEGIN(performance-avoid-endl)

namespace {

/**
 * @brief Writes the usage to the standard error.
 * @param program_name the name of the executable
 */
void show_usage(std::string const& program_name) {
    std::cerr << "Usage: " << program_name << " <logdir>" << std::endl;
    std::cerr << "Note: The environment variable TSURUGI_LOG_TRANSFER_MODE must be set to remote-recovery-rdma."
              << std::endl;
    std::cerr << "      TSURUGI_RDMA_HANDSHAKE_SOCKET must be set with the socket path of the handshake daemon,"
              << std::endl;
    std::cerr << "      and TSURUGI_RDMA_SERVICE_ID with the service_id shared with the starting server." << std::endl;
    std::cerr << "      The file transfer can be configured with TSURUGI_RDMA_RECOVERY_IO_TIMEOUT_MS," << std::endl;
    std::cerr << "      TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB and TSURUGI_RDMA_RECOVERY_CHANNELS." << std::endl;
}

} // namespace

int main(int argc, char* argv[]) {
    // Copies argv into vector<string> to keep the pointer arithmetic in one place
    std::vector<std::string> const args(argv, argv + argc);  // NOLINT(*-pointer-arithmetic)

    FLAGS_logtostderr = true;
    google::InitGoogleLogging(args[0].c_str());

    std::string const program_name = boost::filesystem::path(args[0]).filename().string();
    if (args.size() != 2) {
        show_usage(program_name);
        return limestone::internal::log_sender::exit_code_failure;
    }

    limestone::internal::log_transfer_environment const environment =
        limestone::internal::read_log_transfer_environment();
    limestone::internal::log_sender_settings_parse_result const settings_result =
        limestone::internal::load_log_sender_settings(environment, boost::filesystem::path{args[1]});
    if (! settings_result.ok) {
        std::cerr << "Error: invalid configuration: " << settings_result.error_message << std::endl;
        show_usage(program_name);
        return limestone::internal::log_sender::exit_code_failure;
    }

    // run() checks the log directory
    limestone::internal::log_sender sender{settings_result.settings};
    return sender.run();
}

// NOLINTEND(performance-avoid-endl)
