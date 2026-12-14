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

#include <optional>
#include <string>

namespace limestone::internal {

/**
 * @brief 他のサーバとのやり取りの設定に使う、環境変数の値の写し。
 *
 * 値は、解釈する前の文字列である。設定されていない環境変数は、std::nullopt になる。
 */
struct log_transfer_environment {
    std::optional<std::string> log_transfer_mode{};     ///< TSURUGI_LOG_TRANSFER_MODE
    std::optional<std::string> rdma_handshake_socket{}; ///< TSURUGI_RDMA_HANDSHAKE_SOCKET
    std::optional<std::string> rdma_service_id{};       ///< TSURUGI_RDMA_SERVICE_ID
    std::optional<std::string> rdma_replication_buffer_size_mb{}; ///< TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB
    std::optional<std::string> tcp_endpoint{};          ///< TSURUGI_TCP_ENDPOINT
    std::optional<std::string> async_session_close{};   ///< REPLICATION_ASYNC_SESSION_CLOSE
    std::optional<std::string> async_group_commit{};    ///< REPLICATION_ASYNC_GROUP_COMMIT
};

/**
 * @brief 環境変数を読んで、値の写しを作る。
 * @return 呼び出した時点の、環境変数の値の写し
 */
[[nodiscard]] log_transfer_environment read_log_transfer_environment();

} // namespace limestone::internal
