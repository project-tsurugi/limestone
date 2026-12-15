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

#include "datastore_impl.h"
#include "log_transfer_environment.h"

namespace limestone::testing {

/**
 * @brief The copy of the values of the environment variables that a test gives to the datastore.
 *
 * While it is alive, the datastores created after it use its content without reading the environment variables.
 * The values are set by assigning to the members. setenv is not called, so there is no race with the getenv of
 * a background thread.
 * A test fixture has it as a member. Do not create two or more at the same time.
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
