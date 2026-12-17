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
#include <remote_recovery/log_sender_settings.h>

#include <limits>

#include <log_transfer_mode.h>
#include <unsigned_decimal.h>

namespace limestone::internal {

namespace {

/**
 * @brief The result of parse_positive_integer().
 */
struct positive_integer_parse_result {
    bool ok{false};                ///< The result of the validation.
    std::string error_message{};   ///< The reason of the failure. Empty if ok.
    std::uint32_t value{0};        ///< The parsed value. 0 if not ok.
};

/**
 * @brief Parses a decimal integer that consists only of digits, from 1 to 2147483647.
 * @param name the name of the environment variable, put in the failure message
 * @param text the string to parse
 * @return the parsed value, or the reason of the failure
 */
positive_integer_parse_result parse_positive_integer(char const* name, std::string const& text) {
    constexpr std::uint64_t max_value = std::numeric_limits<std::int32_t>::max();
    unsigned_decimal_parse_result const parsed = parse_unsigned_decimal(text);
    if (parsed.status == unsigned_decimal_status::malformed) {
        return {false, std::string{name} + " is not a valid decimal integer: " + text, 0};
    }
    std::uint64_t const value = parsed.value;
    if (parsed.status == unsigned_decimal_status::out_of_range || value < 1 || value > max_value) {
        return {false, std::string{name} + " must be 1.." + std::to_string(max_value) + ": " + text, 0};
    }
    return {true, {}, static_cast<std::uint32_t>(value)};
}

} // namespace

rdma_recovery_buffer_size_parse_result parse_rdma_recovery_buffer_size_mb(std::optional<std::string> const& text) {
    if (! text.has_value()) {
        return {true, {}, default_rdma_recovery_buffer_size_mb};
    }
    positive_integer_parse_result const parsed =
        parse_positive_integer("TSURUGI_RDMA_RECOVERY_BUFFER_SIZE_MB", *text);
    return {parsed.ok, parsed.error_message, parsed.value};
}

rdma_recovery_channels_parse_result parse_rdma_recovery_channels(std::optional<std::string> const& text) {
    if (! text.has_value()) {
        return {true, {}, default_rdma_recovery_channels};
    }
    positive_integer_parse_result const parsed = parse_positive_integer("TSURUGI_RDMA_RECOVERY_CHANNELS", *text);
    return {parsed.ok, parsed.error_message, parsed.value};
}

log_sender_settings_parse_result load_log_sender_settings(
        log_transfer_environment const& environment, boost::filesystem::path const& log_dir) {
    log_transfer_mode_parse_result const mode = parse_log_transfer_mode(environment.log_transfer_mode);
    if (! mode.ok) {
        return {false, mode.error_message, {}};
    }
    if (mode.mode != log_transfer_mode::remote_recovery_rdma) {
        return {false,
                "TSURUGI_LOG_TRANSFER_MODE must be remote-recovery-rdma: "
                    + environment.log_transfer_mode.value_or("(not set)"),
                {}};
    }
    startup_file_transfer_settings_parse_result const connection = load_startup_file_transfer_settings(environment);
    if (! connection.ok) {
        return {false, connection.error_message, {}};
    }
    rdma_recovery_buffer_size_parse_result const buffer_size =
        parse_rdma_recovery_buffer_size_mb(environment.rdma_recovery_buffer_size_mb);
    if (! buffer_size.ok) {
        return {false, buffer_size.error_message, {}};
    }
    rdma_recovery_channels_parse_result const channels =
        parse_rdma_recovery_channels(environment.rdma_recovery_channels);
    if (! channels.ok) {
        return {false, channels.error_message, {}};
    }
    log_sender_settings settings{};
    settings.log_dir = log_dir;
    settings.connection = connection.settings;
    settings.buffer_size_mb = buffer_size.size_mb;
    settings.channel_count = channels.channel_count;
    return {true, {}, settings};
}

} // namespace limestone::internal
