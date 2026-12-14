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

#include "datastore_impl.h"
#include "log_transfer_environment.h"

namespace limestone::testing {

/**
 * @brief テストが datastore に渡す、環境変数の値の写し。
 *
 * 生きている間、以後に作る datastore は、環境変数を読まずに、この内容を使う。値は、メンバへの代入で設定する。
 * setenv を呼ばないので、裏のスレッドの getenv と競合しない。
 * テストのフィクスチャのメンバとして持つ。同時に 2 つ以上は作らないこと。
 */
class test_log_transfer_environment : public limestone::internal::log_transfer_environment {
public:
    test_log_transfer_environment() {
        limestone::api::datastore_impl::set_log_transfer_environment_for_test(this);
    }

    ~test_log_transfer_environment() {
        limestone::api::datastore_impl::set_log_transfer_environment_for_test(nullptr);
    }

    test_log_transfer_environment(test_log_transfer_environment const&) = delete;
    test_log_transfer_environment& operator=(test_log_transfer_environment const&) = delete;
    test_log_transfer_environment(test_log_transfer_environment&&) = delete;
    test_log_transfer_environment& operator=(test_log_transfer_environment&&) = delete;
};

} // namespace limestone::testing
