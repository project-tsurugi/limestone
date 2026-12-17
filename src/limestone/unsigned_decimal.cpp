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
#include "unsigned_decimal.h"

#include <charconv>
#include <cstddef>
#include <iterator>
#include <system_error>

namespace limestone::internal {

unsigned_decimal_parse_result parse_unsigned_decimal(std::string_view text) noexcept {
    char const* const first = text.data();
    char const* const last = std::next(first, static_cast<std::ptrdiff_t>(text.size()));
    std::uint64_t value{};
    // std::from_chars() into an unsigned type accepts neither a sign nor leading whitespace. Even when the
    // value does not fit in the type, ptr points to the end of the sequence of digits
    std::from_chars_result const parsed = std::from_chars(first, last, value);
    if (parsed.ec == std::errc::invalid_argument || parsed.ptr != last) {
        return {unsigned_decimal_status::malformed, 0};
    }
    if (parsed.ec == std::errc::result_out_of_range) {
        return {unsigned_decimal_status::out_of_range, 0};
    }
    return {unsigned_decimal_status::ok, value};
}

} // namespace limestone::internal
