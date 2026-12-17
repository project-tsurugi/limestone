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
#include <cstdint>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include <unsigned_decimal.h>

namespace limestone::testing {

using limestone::internal::parse_unsigned_decimal;
using limestone::internal::unsigned_decimal_parse_result;
using limestone::internal::unsigned_decimal_status;

// A string that consists only of digits is parsed as its value. Leading zeros are accepted.
TEST(unsigned_decimal_test, digits_are_parsed) {
    EXPECT_EQ(parse_unsigned_decimal("0").status, unsigned_decimal_status::ok);
    EXPECT_EQ(parse_unsigned_decimal("0").value, 0U);
    EXPECT_EQ(parse_unsigned_decimal("1").value, 1U);
    EXPECT_EQ(parse_unsigned_decimal("2147483647").value, 2147483647U);
    EXPECT_EQ(parse_unsigned_decimal("007").status, unsigned_decimal_status::ok);
    EXPECT_EQ(parse_unsigned_decimal("007").value, 7U);
}

// The maximum value of uint64 is parsed. The value larger by 1 and a value with more digits are out of range.
TEST(unsigned_decimal_test, values_beyond_uint64_are_out_of_range) {
    unsigned_decimal_parse_result max = parse_unsigned_decimal("18446744073709551615");
    unsigned_decimal_parse_result over = parse_unsigned_decimal("18446744073709551616");
    unsigned_decimal_parse_result huge = parse_unsigned_decimal("99999999999999999999999");

    EXPECT_EQ(max.status, unsigned_decimal_status::ok);
    EXPECT_EQ(max.value, 18446744073709551615ULL);
    EXPECT_EQ(over.status, unsigned_decimal_status::out_of_range);
    EXPECT_EQ(over.value, 0U);
    EXPECT_EQ(huge.status, unsigned_decimal_status::out_of_range);
    EXPECT_EQ(huge.value, 0U);
}

// An empty string and a string with a character other than digits (a sign, whitespace, a decimal point,
// a unit, a hexadecimal prefix) are malformed.
TEST(unsigned_decimal_test, strings_with_non_digits_are_malformed) {
    for (char const* text : {"", "-1", "+1", "-0", " 1", "1 ", "\t1", "1\n", "1.5", "64MB", "0x10", "abc", "1e3",
                             "-", "+"}) {
        unsigned_decimal_parse_result result = parse_unsigned_decimal(text);

        EXPECT_EQ(result.status, unsigned_decimal_status::malformed) << "text=[" << text << "]";
        EXPECT_EQ(result.value, 0U);
    }
}

// A string with a character other than digits is malformed, even if the value does not fit in uint64.
TEST(unsigned_decimal_test, overflowing_digits_followed_by_a_non_digit_are_malformed) {
    EXPECT_EQ(parse_unsigned_decimal("99999999999999999999999x").status, unsigned_decimal_status::malformed);
    EXPECT_EQ(parse_unsigned_decimal("-99999999999999999999999").status, unsigned_decimal_status::malformed);
}

// A NUL character in the middle of the string is treated as a character other than digits.
TEST(unsigned_decimal_test, embedded_nul_is_malformed) {
    std::string const text{"12\0" "34", 5};

    EXPECT_EQ(parse_unsigned_decimal(text).status, unsigned_decimal_status::malformed);
}

// The range to read is determined by the length of the given string. The characters after the range are not
// read.
TEST(unsigned_decimal_test, only_the_given_range_is_read) {
    std::string_view const whole{"123456"};

    unsigned_decimal_parse_result result = parse_unsigned_decimal(whole.substr(0, 3));

    EXPECT_EQ(result.status, unsigned_decimal_status::ok);
    EXPECT_EQ(result.value, 123U);
}

} // namespace limestone::testing
