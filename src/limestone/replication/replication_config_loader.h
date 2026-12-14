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

#include <cstdint>
#include <optional>
#include <string>

#include <log_transfer_environment.h>
#include <log_transfer_mode.h>
#include <replication/replication_config.h>

namespace limestone::replication {

/**
 * @brief Source-independent, typed input for building a replication_config.
 */
struct replication_config_input {
    internal::log_transfer_mode mode{internal::log_transfer_mode::none}; ///< モードの指定。
    std::optional<std::string> handshake_socket{};   ///< UDS path of the handshake daemon.
    std::optional<std::uint64_t> service_id{};       ///< Handshake service_id.
    bool endpoint_defined{false};                    ///< Whether a TCP endpoint is configured.
};

/**
 * @brief Result of building a replication_config.
 */
struct replication_config_parse_result {
    bool ok{false};               ///< Outcome of the validation.
    std::string error_message{};  ///< Reason of the failure; empty when ok.
    replication_config config{};  ///< Built configuration; mode none when not ok.
};

/**
 * @brief Validates typed input values and builds a replication_config.
 *
 * レプリケーションのモードは、input.mode だけで決まる。接続の設定の有無は、モードの判定に使わない。
 * - replication_rdma: rdma モード。RDMA を有効にしたビルド、空でないソケットパス、予約された値
 *   (0 と uint64 の最大値は rdma-comm-lib が予約している) でない service_id が要る。
 *   endpoint_defined は参照しない。
 * - replication_tcp: tcp モード。endpoint_defined が要る。handshake_socket と service_id は参照しない。
 * - none、remote_recovery_rdma: レプリケーションは無効。接続の設定は参照しない。
 *
 * @param input Typed input values.
 * @return Result carrying the built configuration or the failure reason.
 */
[[nodiscard]] replication_config_parse_result make_replication_config(
    replication_config_input const& input);

/**
 * @brief Parses a service_id from its decimal string representation.
 *
 * Accepts decimal digits only: no sign, no whitespace, no trailing characters.
 *
 * @param text String to parse.
 * @return Parsed value, or std::nullopt when the string is not a valid
 *         unsigned 64-bit decimal integer.
 */
[[nodiscard]] std::optional<std::uint64_t> parse_service_id(std::string const& text);

/// @brief RDMA のレプリケーションの送信バッファの、1 MiB あたりのスロット数 (スロットは 4 KiB)
inline constexpr std::uint32_t rdma_slots_per_mib = 256;

/// @brief RDMA のレプリケーションの送信バッファの大きさの既定値 (MiB)
inline constexpr std::uint32_t default_rdma_replication_buffer_size_mb = 1;

/**
 * @brief RDMA のレプリケーションの送信バッファの大きさの指定を読んだ結果。
 */
struct rdma_replication_buffer_size_parse_result {
    bool ok{false};               ///< 検査の結果。
    std::string error_message{};  ///< 失敗の理由。ok のときは空。
    std::uint32_t slot_count{0};  ///< バッファの大きさ (スロット数)。ok でないときは 0。
};

/**
 * @brief RDMA のレプリケーションの送信バッファの大きさ (TSURUGI_RDMA_REPLICATION_BUFFER_SIZE_MB の値) を検査して、
 *        スロット数にする。
 *
 * 値は、MiB 単位の 10 進の整数で、1 以上、スロット数が符号つき 32 ビットに収まる範囲 (8388607 以下) であること。
 * 数字以外の文字 (符号、空白を含む) は受け付けない。指定がなければ、既定値 (1 MiB) を使う。
 *
 * @param text 環境変数の値。設定されていなければ std::nullopt
 * @return スロット数、または失敗の理由
 */
[[nodiscard]] rdma_replication_buffer_size_parse_result parse_rdma_replication_buffer_size_mb(
    std::optional<std::string> const& text);

/**
 * @brief Builds a replication_config from the values of the environment variables.
 *
 * モードが参照する値だけを使い (replication_rdma では TSURUGI_RDMA_HANDSHAKE_SOCKET と
 * TSURUGI_RDMA_SERVICE_ID、replication_tcp では TSURUGI_TCP_ENDPOINT)、検査を
 * make_replication_config() に任せる。
 *
 * @param environment 環境変数の値の写し
 * @param mode モードの指定
 * @return Result carrying the built configuration or the failure reason.
 */
[[nodiscard]] replication_config_parse_result load_replication_config_from_environment(
    internal::log_transfer_environment const& environment, internal::log_transfer_mode mode);

} // namespace limestone::replication
