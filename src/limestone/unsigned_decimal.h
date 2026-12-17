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
#pragma once

#include <cstdint>
#include <string_view>

namespace limestone::internal {

/**
 * @brief How parse_unsigned_decimal() judged the string.
 */
enum class unsigned_decimal_status : std::uint8_t {
    ok,            ///< Parsed.
    malformed,     ///< Not a non-empty string that consists only of digits.
    out_of_range,  ///< Consists only of digits, but the value does not fit in uint64.
};

/**
 * @brief The result of parse_unsigned_decimal().
 */
struct unsigned_decimal_parse_result {
    unsigned_decimal_status status{unsigned_decimal_status::malformed};  ///< The judgment.
    std::uint64_t value{0};                                              ///< The parsed value. 0 if not ok.
};

/**
 * @brief Parses an unsigned decimal integer.
 *
 * It accepts a non-empty string that consists only of digits (0 to 9). A sign, whitespace, and characters
 * after the digits are not accepted. Leading zeros are accepted.
 *
 * @param text the string to parse.
 * @return the judgment and the parsed value.
 */
[[nodiscard]] unsigned_decimal_parse_result parse_unsigned_decimal(std::string_view text) noexcept;

} // namespace limestone::internal
