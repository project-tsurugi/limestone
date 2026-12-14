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
#include <ostream>
#include <string>
#include <string_view>

namespace limestone::internal {

/**
 * @brief 他のサーバと永続化データをやり取りする動作のモード。
 */
enum class log_transfer_mode {
    none,                 ///< 通常の起動。レプリケーションもリモートからのリカバリも行わない。
    replication_tcp,      ///< tcp モードのレプリケーション。
    replication_rdma,     ///< rdma モードのレプリケーション。
    remote_recovery_rdma, ///< rdma モードのリモートからのリカバリ。
};

/**
 * @brief log_transfer_mode の値の文字列表現を返す。
 * @param mode 変換する値
 * @return 環境変数に指定する文字列。none は "none"
 */
[[nodiscard]] std::string_view to_string_view(log_transfer_mode mode) noexcept;

/**
 * @brief log_transfer_mode の文字列表現をストリームへ書く。
 * @param os 出力ストリーム
 * @param mode 書く値
 * @return 出力ストリーム
 */
std::ostream& operator<<(std::ostream& os, log_transfer_mode mode);

/**
 * @brief モードの指定を読んだ結果。
 */
struct log_transfer_mode_parse_result {
    bool ok{false};                                ///< 検査の結果。
    std::string error_message{};                   ///< 失敗の理由。ok のときは空。
    log_transfer_mode mode{log_transfer_mode::none}; ///< 読んだモード。ok でないときは none。
};

/**
 * @brief モードの指定の文字列を検査して、log_transfer_mode にする。
 *
 * - 指定なし (std::nullopt): none。
 * - "replication-tcp": replication_tcp。
 * - "replication-rdma"、"remote-recovery-rdma": RDMA を有効にしたビルドでだけ受け付ける。
 * - それ以外 (空文字列を含む): 失敗。
 *
 * 実行ファイルごとの、受け付けるモードの検査は行わない。
 *
 * @param text モードの指定。指定がなければ std::nullopt
 * @return 読んだモード、または失敗の理由
 */
[[nodiscard]] log_transfer_mode_parse_result parse_log_transfer_mode(std::optional<std::string> const& text);

/**
 * @brief 環境変数 TSURUGI_LOG_TRANSFER_MODE からモードを読む。
 * @return 読んだモード、または失敗の理由
 */
[[nodiscard]] log_transfer_mode_parse_result load_log_transfer_mode_from_environment();

} // namespace limestone::internal
