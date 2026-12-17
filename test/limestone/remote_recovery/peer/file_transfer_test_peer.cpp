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
// The peer of the file transfer for tests. It is an executable separate from the test binary.
// With the mock RDMA, both ends of a connection must be in different processes.
//
// The first argument selects the role.
//
// holding-sender <handshake_socket> <service_id> <base_dir> <control_dir> <channel_count>
//   The accepting side (the sender), with channel_count transfer channels. It can hold a transfer in the hook
//   before reading. The hook does not
//   return while a file named hold exists in control_dir. On entering the hook, it creates a file named held
//   in control_dir to tell that it is held.
//   It exits when the peer disconnects.
//
// idle-receiver <handshake_socket> <service_id> <base_dir>
//   The connecting side (the receiver). It connects and keeps waiting without doing anything. It does not
//   disconnect. The test terminates it with a signal.

#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <sys/prctl.h>

#include <rdma_comm/file_transfer/file_transporter.h>
#include <rdma_comm/file_transfer/operation_result.h>

// NOLINTBEGIN(performance-avoid-endl)

namespace {

constexpr std::chrono::milliseconds poll_interval{10};

void print_usage() {
    std::cerr << "Usage: file_transfer_test_peer holding-sender <handshake_socket> <service_id> <base_dir>"
              << " <control_dir> <channel_count>\n";
    std::cerr << "       file_transfer_test_peer idle-receiver <handshake_socket> <service_id> <base_dir>\n";
}

int run_holding_sender(std::vector<std::string> const& args) {
    std::filesystem::path const control_dir{args[5]};

    rdma::file_transfer::file_transporter_server_params params{};
    params.daemon_socket_path = args[2];
    params.service_id = std::strtoull(args[3].c_str(), nullptr, 10);
    params.base_dir = std::filesystem::path{args[4]};
    params.channel_count = std::strtoull(args[6].c_str(), nullptr, 10);
    params.hooks.read_pre = [&control_dir](std::filesystem::path const&, std::uint64_t, std::uint64_t) noexcept {
        std::error_code ec{};
        if (! std::filesystem::exists(control_dir / "hold", ec)) {
            return true;
        }
        { std::ofstream held{control_dir / "held"}; }
        while (std::filesystem::exists(control_dir / "hold", ec)) {
            std::this_thread::sleep_for(poll_interval);
        }
        return true;
    };

    std::cerr << "file_transfer_test_peer: waiting for the connection" << std::endl;
    rdma::file_transfer::create_result created = rdma::file_transfer::file_transporter::listen(params);
    if (! created) {
        std::cerr << "file_transfer_test_peer: failed to listen: " << created.result().message() << std::endl;
        return 1;
    }
    std::unique_ptr<rdma::file_transfer::file_transporter> transporter = created.acquire_instance();
    std::cerr << "file_transfer_test_peer: connected" << std::endl;

    while (! transporter->is_peer_gone()) {
        std::this_thread::sleep_for(poll_interval);
    }
    (void) transporter->shutdown();
    std::cerr << "file_transfer_test_peer: exiting" << std::endl;
    return 0;
}

int run_idle_receiver(std::vector<std::string> const& args) {
    rdma::file_transfer::file_transporter_client_params params{};
    params.daemon_socket_path = args[2];
    params.service_id = std::strtoull(args[3].c_str(), nullptr, 10);
    params.base_dir = std::filesystem::path{args[4]};

    rdma::file_transfer::create_result created = rdma::file_transfer::file_transporter::connect(params);
    if (! created) {
        std::cerr << "file_transfer_test_peer: failed to connect: " << created.result().message() << std::endl;
        return 1;
    }
    std::unique_ptr<rdma::file_transfer::file_transporter> transporter = created.acquire_instance();
    std::cerr << "file_transfer_test_peer: connected" << std::endl;

    // Keeps waiting without disconnecting. The test terminates it with a signal
    for (;;) {
        std::this_thread::sleep_for(std::chrono::seconds{60});
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    std::vector<std::string> const args(argv, argv + argc);  // NOLINT(*-pointer-arithmetic)
    // Keeps this process from remaining when the test process terminates abnormally
    ::prctl(PR_SET_PDEATHSIG, SIGKILL);  // NOLINT(*-vararg)

    if (args.size() == 7 && args[1] == "holding-sender") {
        return run_holding_sender(args);
    }
    if (args.size() == 5 && args[1] == "idle-receiver") {
        return run_idle_receiver(args);
    }
    print_usage();
    return 1;
}

// NOLINTEND(performance-avoid-endl)
