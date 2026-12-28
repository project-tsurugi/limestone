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
#include <datastore_impl.h>
#include <limestone/logging.h>
#include <logging_helper.h>
#include <cstdlib>
#include <iostream>
#include <cstring>
#include <stdexcept>
#include <string>
#include <cctype>
#include <string_view>
#include <limits>
#include <cerrno>
#include <functional>
#include <algorithm>
#include <mutex>
#include <pthread.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <openssl/evp.h>
#include <openssl/err.h>
#ifdef ENABLE_ALTIMETER
#include <altimeter/event/constants.h>
#include <altimeter/log_item.h>
#include <altimeter/logger.h>
#endif

#include <replication/log_channel_limits.h>
#include <replication/replica_connector.h>
#include <limestone_exception_helper.h>
#include <replication/message_session_begin.h>
#include <replication/message_log_channel_create.h>
#include <replication/message_compaction_boundary.h>
#include <replication/message_group_commit.h>
#include <replication/message_error.h>
#include <replication/replication_message.h>
#include <replication/replication_message_io.h>
#include <rdma/rdma_factory.h>
#include <rdma/rdma_handshake_payload.h>
#include <rdma/rdma_receive_event.h>
#include <log_channel_impl.h>
#include <internal.h>
#include <manifest.h>
#include <locator/locator.h>
#include <locator/locator_format.h>
#include <region_allocator.h>
#include <remote_recovery/remote_recovery_marker.h>
#include <remote_recovery/transfer_target.h>

namespace limestone::api {

// Default constructor initializes the backup counter to zero.
datastore_impl::datastore_impl()
    : backup_counter_(0)
    , replica_exists_(false)
    , async_session_close_enabled_(log_transfer_environment_.async_session_close.has_value())
    , async_group_commit_enabled_(log_transfer_environment_.async_group_commit.has_value())
    , rdma_slot_count_(std::nullopt)
    , migration_info_(std::nullopt)
{
    LOG_LP(INFO) << "REPLICATION_ASYNC_SESSION_CLOSE: "
                 << (async_session_close_enabled_ ? "enabled" : "disabled");
    LOG_LP(INFO) << "REPLICATION_ASYNC_GROUP_COMMIT: "
                 << (async_group_commit_enabled_ ? "enabled" : "disabled");
    initialize_rdma_slots();

    // The mark of the existence of the replica (replica_exists_) stays false here. In every mode it is set to true
    // when the connection with the replica is established
    LOG_LP(INFO) << "TCP replication endpoint " << (has_tcp_replication_endpoint() ? "enabled" : "disabled")
                    << "; endpoint valid: " << replication_endpoint_.is_valid();
    LOG_LP(INFO) << "Log transfer mode: " << log_transfer_mode_result_.mode;
    LOG_LP(INFO) << "Replication mode: " << replication_config_result_.config.mode();
    
    // Generate HMAC secret key for BLOB reference tag generation
    generate_hmac_secret_key();
}

// Default destructor.
datastore_impl::~datastore_impl() = default;

datastore_impl::rotation_state& datastore_impl::get_rotation_state() noexcept {
    return rotation_state_;
}

void datastore_impl::set_on_rotate_before_rename_for_test(std::function<void()> hook) noexcept {
    on_rotate_before_rename_ = std::move(hook);
}

void datastore_impl::set_on_rotate_before_wait_for_test(std::function<void()> hook) noexcept {
    on_rotate_before_wait_ = std::move(hook);
}

void datastore_impl::on_rotate_before_rename() const {
    if (on_rotate_before_rename_) {
        on_rotate_before_rename_();
    }
}

void datastore_impl::on_rotate_before_wait() const {
    if (on_rotate_before_wait_) {
        on_rotate_before_wait_();
    }
}

void datastore_impl::set_on_compaction_after_publish_for_test(std::function<void()> hook) noexcept {
    on_compaction_after_publish_ = std::move(hook);
}

void datastore_impl::set_on_compaction_after_commit_for_test(std::function<void()> hook) noexcept {
    on_compaction_after_commit_ = std::move(hook);
}

void datastore_impl::on_compaction_after_publish() const {
    if (on_compaction_after_publish_) {
        on_compaction_after_publish_();
    }
}

void datastore_impl::on_compaction_after_commit() const {
    if (on_compaction_after_commit_) {
        on_compaction_after_commit_();
    }
}

std::optional<std::string> datastore_impl::get_current_compacted_file_name() const {
    {
        std::scoped_lock<std::mutex> lock(current_compacted_file_name_mutex_);
        return current_compacted_file_name_;
    }
}

void datastore_impl::set_current_compacted_file_name(std::optional<std::string> file_name) {
    {
        std::scoped_lock<std::mutex> lock(current_compacted_file_name_mutex_);
        current_compacted_file_name_ = std::move(file_name);
    }
}

limestone::internal::file_operations& datastore_impl::file_ops() const noexcept {
    return *file_ops_;
}

void datastore_impl::set_log_transfer_environment_for_test(
    limestone::internal::log_transfer_environment const* environment) noexcept {
    log_transfer_environment_for_test_ = environment;
}

void datastore_impl::set_file_operations_for_test(limestone::internal::file_operations* ops) noexcept {
    file_ops_for_test_ = ops;
}

std::unique_ptr<limestone::internal::startup_file_transfer_client_base>
datastore_impl::create_startup_file_transfer_client(
    boost::filesystem::path const& log_dir,
    limestone::internal::startup_file_transfer_settings const& settings) {
    if (startup_file_transfer_client_factory_for_test_ != nullptr) {
        return startup_file_transfer_client_factory_for_test_->create(log_dir, settings);
    }
    return limestone::internal::make_startup_file_transfer_client(log_dir, settings);
}

void datastore_impl::set_startup_file_transfer_client_factory_for_test(
    limestone::internal::startup_file_transfer_client_factory* factory) noexcept {
    startup_file_transfer_client_factory_for_test_ = factory;
}

void datastore_impl::set_sort_settings(std::size_t arena_size_bytes, std::size_t merge_fanin,
                                       boost::filesystem::path work_dir_parent) noexcept {
    sort_arena_size_bytes_ = arena_size_bytes;
    sort_merge_fanin_ = merge_fanin;
    sort_work_dir_parent_ = std::move(work_dir_parent);
}

std::size_t datastore_impl::sort_arena_size_bytes() const noexcept {
    return sort_arena_size_bytes_;
}

std::size_t datastore_impl::sort_merge_fanin() const noexcept {
    return sort_merge_fanin_;
}

const boost::filesystem::path& datastore_impl::sort_work_dir_parent() const noexcept {
    return sort_work_dir_parent_;
}

void datastore_impl::set_locator_settings_for_test(const limestone::internal::locator_settings& settings) noexcept {
    locator_settings_ = settings;
}

const limestone::internal::locator_settings& datastore_impl::get_locator_settings() const noexcept {
    return locator_settings_;
}

epoch_id_type datastore_impl::get_received_epoch() const noexcept {
    return received_epoch_.load();
}

void datastore_impl::set_received_epoch(epoch_id_type epoch) noexcept {
    received_epoch_.store(epoch);
}

std::mutex& datastore_impl::control_channel_send_mutex() noexcept {
    return mtx_control_channel_send_;
}

void datastore_impl::send_compaction_boundary(epoch_id_type boundary_epoch, blob_id_type blob_id_boundary) {
    if (! is_master_ || ! replica_exists_.load(std::memory_order_acquire)) {
        return;
    }
    TRACE_START << "boundary_epoch=" << boundary_epoch << ", blob_id_boundary=" << blob_id_boundary;
    message_compaction_boundary message{boundary_epoch, blob_id_boundary};
    {
        std::scoped_lock<std::mutex> lock(mtx_control_channel_send_);
        if (compaction_boundary_send_disabled_) {
            TRACE_END << "the send is disabled";
            return;
        }
        if (replication_config_result_.config.mode() == replication_mode::rdma) {
            if (! rdma_control_send_stream_) {
                LOG_LP(ERROR) << "RDMA control channel send stream is not initialized.";
                return;
            }
            replication_message_io io{std::string{}};
            replication_message::send(io, message);
            // The message has no response, so the completion is not awaited with flush()
            auto result = rdma_control_send_stream_->send_all_bytes(io.get_out_view());
            if (! result.success) {
                // Cannot continue, for the same reason as a failed send of GROUP_COMMIT (every channel shares
                // the send ring)
                LOG_LP(FATAL) << "Failed to send the compaction boundary message over the RDMA control channel: "
                              << result.error_message;
            }
        } else {
            if (! control_channel_) {
                LOG_LP(ERROR) << "Control channel is not initialized.";
                return;
            }
            if (! control_channel_->send_message(message)) {
                LOG_LP(ERROR) << "Failed to send the compaction boundary message to replica.";
                return;
            }
        }
    }
    TRACE_END;
}

void datastore_impl::disable_compaction_boundary_send() {
    {
        std::scoped_lock<std::mutex> lock(mtx_control_channel_send_);
        compaction_boundary_send_disabled_ = true;
    }
}

std::optional<datastore_impl::compaction_boundary> datastore_impl::get_received_compaction_boundary() {
    {
        std::scoped_lock<std::mutex> lock(mtx_received_compaction_boundary_);
        return received_compaction_boundary_;
    }
}

void datastore_impl::set_received_compaction_boundary(const compaction_boundary& boundary) {
    {
        std::scoped_lock<std::mutex> lock(mtx_received_compaction_boundary_);
        received_compaction_boundary_ = boundary;
    }
}

void datastore_impl::set_compaction_settings(
        const limestone::internal::compaction_settings& settings) noexcept {
    compaction_settings_ = settings;
}

const limestone::internal::compaction_settings& datastore_impl::get_compaction_settings() const noexcept {
    return compaction_settings_;
}

void datastore_impl::set_compaction_worker_launcher(
        std::shared_ptr<limestone::internal::compaction_worker_launcher> launcher) noexcept {
    compaction_worker_launcher_ = std::move(launcher);
}

const std::shared_ptr<limestone::internal::compaction_worker_launcher>&
datastore_impl::get_compaction_worker_launcher() const noexcept {
    return compaction_worker_launcher_;
}

std::shared_ptr<limestone::internal::snapshot_use_marker> datastore_impl::create_snapshot_use_marker() const {
    if (!compaction_worker_launcher_) {
        return {};
    }
    return std::make_shared<limestone::internal::snapshot_use_marker>(compaction_worker_launcher_);
}

// Increments the backup counter.
void datastore_impl::increment_backup_counter() noexcept {
    {
        std::unique_lock<std::mutex> lock(mtx_backup_compaction_);
        cv_backup_compaction_.wait(lock, [this]() { return ! compaction_running_; });
        backup_counter_.fetch_add(1, std::memory_order_acq_rel);
    }
    LOG_LP(INFO) << "Beginning backup; active backup count: " << backup_counter_.load(std::memory_order_acquire);
}

// Decrements the backup counter.
void datastore_impl::decrement_backup_counter() noexcept {
    backup_counter_.fetch_sub(1, std::memory_order_acq_rel);
    LOG_LP(INFO) << "Ending backup; active backup count: " << backup_counter_.load(std::memory_order_acquire);
}

// Returns true if a backup operation is in progress.
bool datastore_impl::is_backup_in_progress() const noexcept {
    int count = backup_counter_.load(std::memory_order_acquire);
    VLOG_LP(log_trace) << "Checking if backup is in progress; active backup count: " << count;
    return count > 0;
}

void datastore_impl::start_backup_exclusion(limestone::internal::blob_file_garbage_collector* gc) {
    increment_backup_counter();
    // No new GC starts after the backup counter is incremented. A running GC is stopped, because it could
    // remove the files the backup has enumerated. The files it leaves are removed by the GC of the next compaction
    if (gc != nullptr && gc->is_active()) {
        LOG_LP(INFO) << "stopping the BLOB file GC because a backup begins";
        gc->shutdown();
    }
}

bool datastore_impl::try_begin_compaction() noexcept {
    std::scoped_lock<std::mutex> lock(mtx_backup_compaction_);
    if (backup_counter_.load(std::memory_order_acquire) > 0) {
        return false;
    }
    compaction_running_ = true;
    return true;
}

void datastore_impl::end_compaction() noexcept {
    {
        std::scoped_lock<std::mutex> lock(mtx_backup_compaction_);
        compaction_running_ = false;
    }
    cv_backup_compaction_.notify_all();
}

// Returns true if a replica exists.
bool datastore_impl::has_replica() const noexcept {
    bool exists = replica_exists_.load(std::memory_order_acquire);
    VLOG_LP(log_trace) << "Checking replica existence; replica exists: " << exists;
    return exists;
}

bool datastore_impl::has_tcp_replication_endpoint() const noexcept {
    // replication_endpoint_ is given the value of the endpoint only in TCP replication mode
    return replication_endpoint_.is_valid();
}

// Disables the replica.
void datastore_impl::disable_replica() noexcept {
    replica_exists_.store(false, std::memory_order_release);
    LOG_LP(INFO) << "Replica disabled";
}

bool datastore_impl::connect_control_channel() {
    if (!replication_endpoint_.is_valid()) {
        LOG_LP(ERROR) << "Invalid replication endpoint.";
        return false;
    }

    std::string host = replication_endpoint_.host();
    int port = replication_endpoint_.port();

    control_channel_ = std::make_shared<replica_connector>();
    if (!control_channel_->connect_to_server(host, port)) {
        LOG_LP(ERROR) << "Failed to connect to control channel at " << host << ":" << port;
        return false;
    }
    return true;
}

bool datastore_impl::send_session_begin() {
    auto request = message_session_begin::create();
    if (!control_channel_->send_message(*request)) {
        LOG_LP(ERROR) << "Failed to send session begin message.";
        return false;
    }

    auto response = control_channel_->receive_message();
    if (response == nullptr) {
        LOG_LP(ERROR) << "Failed to receive session begin acknowledgment.";
        return false;
    }

    if (response->get_message_type_id() == message_type_id::COMMON_ERROR) {
        auto* err = dynamic_cast<message_error*>(response.get());
        std::string msg = err ? err->get_error_message()
                              : "Session begin failed with unknown error response";
        LOG_LP(FATAL) << msg;
    }

    if (response->get_message_type_id() != message_type_id::SESSION_BEGIN_ACK) {
        LOG_LP(ERROR) << "Failed to receive session begin acknowledgment.";
        return false;
    }
    return true;
}

void datastore_impl::set_replica_exists_for_test() noexcept {
    replica_exists_.store(true, std::memory_order_release);
}

// Method to open the control channel
bool datastore_impl::open_control_channel() {
    TRACE_START;
    if (!connect_control_channel()) {
        replica_exists_.store(false, std::memory_order_release);
        TRACE_END;
        return false;
    }

    if (!send_session_begin()) {
        replica_exists_.store(false, std::memory_order_release);
        control_channel_->close_session();
        TRACE_END;
        return false;
    }

    replica_exists_.store(true, std::memory_order_release);
    LOG_LP(INFO) << "Control channel successfully opened to " << replication_endpoint_.host()
                 << ":" << replication_endpoint_.port();
    TRACE_END;
    return true;
}

bool datastore_impl::propagate_group_commit(uint64_t epoch_id) {
    if (!is_master_) {
        return false;
    }
    if (replica_exists_.load(std::memory_order_acquire)) {
        TRACE_START << "epoch_id=" << epoch_id;
        bool sent = false;
        if (group_commit_sender_for_tests_) {
            sent = group_commit_sender_for_tests_(epoch_id);
        } else if (replication_config_result_.config.mode() == replication_mode::rdma) {
            sent = propagate_group_commit_rdma(epoch_id);
        } else {
            if (!control_channel_) {
                LOG_LP(ERROR) << "Control channel is not initialized.";
                TRACE_END << "Failed to send group commit message.";
                sent = false;
            } else {
                message_group_commit message{epoch_id};
                sent = control_channel_->send_message(message);
            }
        }
        if (!sent) {
            LOG_LP(ERROR) << "Failed to send group commit message to replica.";
            TRACE_END << "Failed to send group commit message.";
#ifdef ENABLE_ALTIMETER
            if (::altimeter::logger::is_log_on(::altimeter::event::category,
                                               ::altimeter::event::level::log_data_store)) {
                ::altimeter::log_item log_item;
                log_item.category(::altimeter::event::category);
                log_item.type(::altimeter::event::type::wal_shipped);
                log_item.level(::altimeter::event::level::log_data_store);
                log_item.add(::altimeter::event::item::instance_id, instance_id_);
                log_item.add(::altimeter::event::item::dbname, db_name_);
                log_item.add(::altimeter::event::item::pid, static_cast<std::int64_t>(pid_));
                std::string wal_version = std::to_string(epoch_id);
                log_item.add(::altimeter::event::item::wal_version, wal_version);
                log_item.add(::altimeter::event::item::result, ::altimeter::event::result::failure);
                ::altimeter::logger::log(log_item);
            }
#endif
            return false;
        }
        TRACE_END;
#ifdef ENABLE_ALTIMETER
        if (::altimeter::logger::is_log_on(::altimeter::event::category,
                                           ::altimeter::event::level::log_data_store)) {
            ::altimeter::log_item log_item;
            log_item.category(::altimeter::event::category);
            log_item.type(::altimeter::event::type::wal_shipped);
            log_item.level(::altimeter::event::level::log_data_store);
            log_item.add(::altimeter::event::item::instance_id, instance_id_);
            log_item.add(::altimeter::event::item::dbname, db_name_);
            log_item.add(::altimeter::event::item::pid, static_cast<std::int64_t>(pid_));
            std::string wal_version = std::to_string(epoch_id);
            log_item.add(::altimeter::event::item::wal_version, wal_version);
            log_item.add(::altimeter::event::item::result, ::altimeter::event::result::success);
            ::altimeter::logger::log(log_item);
        }
#endif
        return true;
    }
    return false;
}

bool datastore_impl::propagate_group_commit_rdma(uint64_t epoch_id) {
    if (!rdma_control_send_stream_) {
        LOG_LP(ERROR) << "RDMA control channel send stream is not initialized.";
        return false;
    }
    replication_message_io io{std::string{}};
    message_group_commit message{epoch_id};
    replication_message::send(io, message);
    // rdma_send_stream is not thread-safe and no mutex is taken here: the caller is
    // already serialized by the CAS in update_min_epoch_id() and runs inside the
    // scoped_lock of mtx_epoch_file_ (plus one pre-threading call in ready()). If that
    // premise ever breaks, multiple threads would touch this stream concurrently.
    // The send of a compaction boundary message, which runs on another thread, is excluded by
    // control_channel_send_mutex() that the caller holds.
    auto result = rdma_control_send_stream_->send_all_bytes(io.get_out_view());
    if (!result.success) {
        // acquire_frame_buffer() absorbs backpressure by blocking, so a failure means
        // the send ring never drained within the transport timeout, i.e. the replica
        // is gone. Unlike the TCP path, dropping the replica and continuing is not an
        // option: the send buffer ring is shared by every channel, so undrained control
        // frames eventually stall the WAL data channels as well.
        LOG_LP(FATAL) << "Failed to send the group commit message over the RDMA control "
            << "channel: " << result.error_message;
        return false;
    }
    return true;
}

void datastore_impl::wait_for_propagated_group_commit_ack() {
    TRACE_START;
    if (group_commit_sender_for_tests_) {
        // The test hook sends synchronously in propagate_group_commit(), so there is
        // nothing to wait for; mirrors the hook-first branching on the send side.
        TRACE_END;
        return;
    }
    if (replication_config_result_.config.mode() == replication_mode::rdma) {
        if (!rdma_control_send_stream_) {
            LOG_LP(ERROR) << "RDMA control channel send stream is not initialized.";
            TRACE_END << "No RDMA control channel send stream.";
            return;
        }
        // The replica-side receive handler runs synchronously before the transport
        // sends the ACK frame back, so the completion of flush() means the replica
        // has finished persist_and_propagate_epoch_id() for every submitted frame.
        auto flush_result = rdma_control_send_stream_->flush(rdma_flush_timeout);
        if (!flush_result.success) {
            // Fatal for the same shared-ring reason as in propagate_group_commit_rdma().
            LOG_LP(FATAL) << "RDMA control channel flush failed: "
                << flush_result.error_message;
        }
        TRACE_END;
        return;
    }
    auto response = control_channel_->receive_message();
    if (response == nullptr || response->get_message_type_id() != message_type_id::COMMON_ACK) {
        LOG_LP(ERROR) << "Failed to receive acknowledgment for switch epoch message.";
        control_channel_->close_session();
        replica_exists_.store(false, std::memory_order_release);
        TRACE_END << "Failed to receive acknowledgment for switch epoch message.";
        return;
    }
    TRACE_END;
}

bool datastore_impl::is_replication_configured() const noexcept {
    return replication_config_result_.config.mode() != replication_mode::none;
}

internal::log_transfer_mode_parse_result const&
datastore_impl::get_log_transfer_mode_result() const noexcept {
    return log_transfer_mode_result_;
}

replication::replication_config_parse_result const&
datastore_impl::get_replication_config_result() const noexcept {
    return replication_config_result_;
}

// Getter for control_channel_
std::shared_ptr<replica_connector> datastore_impl::get_control_channel() const noexcept {
    return control_channel_;
}

std::unique_ptr<replication::replica_connector> datastore_impl::create_log_channel_connector(datastore& ds, std::uint64_t channel_id) {
    TRACE_START;
    if (!has_tcp_replication_endpoint()) {
        TRACE_END << "No TCP replication endpoint, cannot create log channel connector.";
        return nullptr;
    }
    if (log_channel_connector_factory_for_test_) {
        return log_channel_connector_factory_for_test_();
    }
    auto connector = std::make_unique<replica_connector>();

    std::string host = replication_endpoint_.host();  
    int port = replication_endpoint_.port();          
    if (!connector->connect_to_server(host, port, ds)) {  
        LOG_LP(ERROR) << "Failed to connect to control channel at " << host << ":" << port;
        replica_exists_.store(false, std::memory_order_release);
        return nullptr;
    }

    auto request = std::make_unique<message_log_channel_create>(channel_id);
    if (!connector->send_message(*request)) {
        LOG_LP(ERROR) << "Failed to send log channel create message.";
        replica_exists_.store(false, std::memory_order_release);
        connector->close_session();
        return nullptr;
    }

    auto response = connector->receive_message();
    if (response == nullptr || response->get_message_type_id() != message_type_id::COMMON_ACK) {
        LOG_LP(ERROR) << "Failed to receive acknowledgment.";
        replica_exists_.store(false, std::memory_order_release);
        connector->close_session();
        return nullptr;
    }

    LOG_LP(INFO) << "Log channel successfully created to " << host << ":" << port;
    TRACE_END;
    return connector;
}

log_channel& datastore_impl::register_log_channel(
    std::function<std::unique_ptr<log_channel>(std::uint64_t)> const& factory) {
    {
        std::scoped_lock<std::mutex> lock(mtx_channel_);
        auto id = log_channel_id_.fetch_add(1);
        log_channels_.emplace_back(factory(id));
        return *log_channels_.back();
    }
}

std::vector<std::unique_ptr<log_channel>> const& datastore_impl::log_channels() const noexcept {
    return log_channels_;
}

std::vector<log_channel*> datastore_impl::registered_log_channels() {
    std::vector<log_channel*> result{};
    {
        std::scoped_lock<std::mutex> lock(mtx_channel_);
        result.reserve(log_channels_.size());
        for (const std::unique_ptr<log_channel>& channel : log_channels_) {
            result.push_back(channel.get());
        }
    }
    return result;
}

void datastore_impl::maybe_register_rdma_stream(log_channel& channel, std::size_t id) {
    auto acquire_stream = [&](auto&& acquire_fn) {
        auto stream_result = acquire_fn(static_cast<std::uint16_t>(id));
        if (! stream_result.status.success || stream_result.stream == nullptr) {
            LOG_LP(FATAL) << "Failed to acquire RDMA send stream: "
                          << stream_result.status.error_message;
        }
        channel.get_impl()->set_rdma_send_stream(std::move(stream_result.stream));
    };

    if (rdma_stream_factory_for_test_) {
        acquire_stream(rdma_stream_factory_for_test_);
        return;
    }

    if (rdma_sender_ == nullptr || ! is_rdma_enabled()) {
        return;
    }
    if (id > std::numeric_limits<std::uint16_t>::max()) {
        LOG_LP(FATAL) << "RDMA channel_id overflow: id=" << id;
    }
    acquire_stream([this](std::uint16_t cid) {
        return rdma_sender_->get_send_stream(cid);
    });
}

void datastore_impl::set_replica_role() noexcept {
    is_master_ = false;
}

bool datastore_impl::is_master() const noexcept {
    return is_master_;
}

bool datastore_impl::is_async_session_close_enabled() const noexcept {
    return async_session_close_enabled_;
}

bool datastore_impl::is_async_group_commit_enabled() const noexcept {
    return async_group_commit_enabled_;
}

void datastore_impl::set_group_commit_sender_for_tests(std::function<bool(uint64_t)> const& sender) {
    group_commit_sender_for_tests_ = sender;
}

void datastore_impl::set_instance_id(std::string_view instance_id) {
    instance_id_ = instance_id;
}

const std::string& datastore_impl::instance_id() const noexcept {
    return instance_id_;
}

void datastore_impl::set_db_name(std::string_view db_name) {
    db_name_ = db_name;
}

const std::string& datastore_impl::db_name() const noexcept {
    return db_name_;
}

void datastore_impl::set_pid(pid_t pid) noexcept {
    pid_ = pid;
}

pid_t datastore_impl::pid() const noexcept {
    return pid_;
}

bool datastore_impl::is_rdma_enabled() const noexcept {
    return rdma_slot_count_.has_value();
}

std::optional<std::int32_t> datastore_impl::rdma_slot_count() const noexcept {
    return rdma_slot_count_;
}

void datastore_impl::initialize_rdma_slots() {
    // The size of the send buffer is referred to only in RDMA replication mode
    if (replication_config_result_.config.mode() != replication_mode::rdma) {
        return;
    }
    rdma_replication_buffer_size_result_ = replication::parse_rdma_replication_buffer_size_mb(
        log_transfer_environment_.rdma_replication_buffer_size_mb);
    if (!rdma_replication_buffer_size_result_.ok) {
        LOG_LP(ERROR) << "Invalid RDMA replication buffer size: " << rdma_replication_buffer_size_result_.error_message;
        return;
    }
    rdma_slot_count_ = static_cast<std::int32_t>(rdma_replication_buffer_size_result_.slot_count);
    LOG_LP(INFO) << "RDMA replication buffer: " << rdma_slot_count_.value() << " slots (4KB each)";
}

const replication::rdma_replication_buffer_size_parse_result&
datastore_impl::get_rdma_replication_buffer_size_result() const noexcept {
    return rdma_replication_buffer_size_result_;
}

bool datastore_impl::establish_rdma_session() {
    auto const& config = replication_config_result_.config;
    if (config.mode() != replication_mode::rdma) {
        LOG_LP(ERROR) << "RDMA session establishment requested but the replication mode is "
            << config.mode() << ".";
        return false;
    }
    // This branch should be unreachable because RDMA mode requires a valid buffer size
    // at startup, but kept for defense.
    if (!rdma_slot_count_.has_value() || rdma_slot_count_.value() <= 0) {
        LOG_LP(ERROR) << "RDMA slot count is not configured.";
        return false;
    }
    auto slot_count = static_cast<std::uint32_t>(rdma_slot_count_.value());

    // The replica rejects a channel_count of zero or above log_channel_slots_limit
    // during establishment, so apply the same two-sided check on the master: sending
    // an out-of-range count would only fail the establishment with the cause logged
    // nowhere but on the replica.
    if (log_channels_.empty() || log_channels_.size() > replication::log_channel_slots_limit) {
        LOG_LP(ERROR) << "Invalid log channel count for RDMA replication: " << log_channels_.size()
                      << " (valid range: 1-" << replication::log_channel_slots_limit << ")";
        return false;
    }
    auto channel_count = static_cast<std::uint16_t>(log_channels_.size());
    // Data channels take ids 0 .. channel_count - 1; the control channel takes the
    // next id. The value is carried in the payload, so the replica does not rely on
    // this assignment rule.
    auto control_channel_id = channel_count;

    auto master_dma_address = initialize_rdma_ack_receiver(slot_count);
    if (!master_dma_address.has_value()) {
        LOG_LP(ERROR) << "Failed to initialize the RDMA ACK receiver.";
        return false;
    }

    auto fail = [this]() {
        // Streams must be released before the sender that owns them is shut down.
        release_rdma_send_streams();
        (void) shutdown_rdma_sender();
        (void) shutdown_rdma_ack_receiver();
        return false;
    };

    // Our own (master) instance_id. The same value is used throughout this connection: in the
    // start payload and in the finalization of the ACK receiver and the data sender.
    auto const master_instance_id = make_rdma_instance_id();

    // configuration_id and epoch_number follow the TCP SESSION_BEGIN behavior, which
    // sends the message default values (see send_session_begin()).
    rdma_handshake_start_payload start_payload{};
    start_payload.protocol_version = replication_protocol_version;
    start_payload.slot_count = slot_count;
    start_payload.master_dma_address = master_dma_address.value();
    start_payload.master_instance_id = master_instance_id;
    start_payload.channel_count = channel_count;
    start_payload.control_channel_id = control_channel_id;

    auto connector_result = handshake_connector_factory_for_test_
        ? handshake_connector_factory_for_test_(
              config.handshake_socket_path(), rdma_handshake_operation_timeout)
        : make_handshake_connector(
              config.handshake_socket_path(), rdma_handshake_operation_timeout);
    if (!connector_result.status.success) {
        LOG_LP(ERROR) << "Failed to create the handshake connector: "
            << connector_result.status.error_message;
        return fail();
    }
    auto connector = std::move(connector_result.instance);

    auto start_result = connector->start(config.service_id(), encode(start_payload));
    if (!start_result.success) {
        LOG_LP(ERROR) << "Handshake start failed (is the replica already waiting on the "
            << "handshake daemon?): " << start_result.error_message;
        return fail();
    }

    auto response_result = connector->receive_response();
    if (!response_result.success) {
        LOG_LP(ERROR) << "Failed to receive the handshake response: "
            << response_result.error_message;
        return fail();
    }
    auto response = decode_response_payload(response_result.payload);
    if (!response.has_value()) {
        LOG_LP(ERROR) << "Received a malformed handshake response payload.";
        return fail();
    }
    if (!response->accepted) {
        LOG_LP(ERROR) << "Replica rejected the replication session: " << response->error_message;
        return fail();
    }
    if (response->replica_instance_id == 0U) {
        LOG_LP(ERROR) << "Replica accepted the replication session with an unset instance_id.";
        return fail();
    }

    if (!initialize_rdma_sender(slot_count, response->replica_dma_address)) {
        return fail();
    }

    for (std::size_t id = 0; id < log_channels_.size(); ++id) {
        auto* channel = log_channels_[id].get();
        if (channel == nullptr) {
            continue;
        }
        maybe_register_rdma_stream(*channel, id);
    }

    auto stream_result = rdma_sender_->get_send_stream(control_channel_id);
    if (!stream_result.status.success || stream_result.stream == nullptr) {
        LOG_LP(ERROR) << "Failed to acquire the control channel send stream: "
            << stream_result.status.error_message;
        return fail();
    }
    rdma_control_send_stream_ = std::move(stream_result.stream);

    // Bind the ack_receiver to the data sender so that ACK frames received from the replica
    // are routed to the data sender's send_streams (enabling flush() completion). Must happen
    // before the data sender transitions to TRANSFER phase.
    auto bind_result = ack_receiver_->finalize_channel_setup_with_sender(
        rdma_sender_.get(), master_instance_id, response->replica_instance_id);
    if (!bind_result.success) {
        LOG_LP(ERROR) << "ack_receiver::finalize_channel_setup_with_sender() failed: "
            << bind_result.error_message;
        return fail();
    }

    auto finalize_result = rdma_sender_->finalize_channel_setup(master_instance_id);
    if (!finalize_result.success) {
        LOG_LP(ERROR) << "rdma_sender::finalize_channel_setup() failed: "
            << finalize_result.error_message;
        return fail();
    }

    auto send_finalize_result = connector->send_finalize({});
    if (!send_finalize_result.success) {
        LOG_LP(ERROR) << "Handshake finalize failed: " << send_finalize_result.error_message;
        return fail();
    }
    auto ready_result = connector->send_ready();
    if (!ready_result.success) {
        LOG_LP(ERROR) << "Handshake ready failed: " << ready_result.error_message;
        return fail();
    }
    auto completion_result = connector->receive_completion();
    if (!completion_result.success) {
        LOG_LP(ERROR) << "Handshake completion failed: " << completion_result.error_message;
        return fail();
    }

    replica_exists_.store(true, std::memory_order_release);
    LOG_LP(INFO) << "RDMA session established: " << start_payload
        << ", replica_dma_address=" << response->replica_dma_address
        << ", replica_instance_id=0x" << std::hex << response->replica_instance_id << std::dec;
    return true;
}

bool datastore_impl::establish_tcp_control_channel() {
    return open_control_channel();
}

rdma_send_stream_base* datastore_impl::get_rdma_control_send_stream() const noexcept {
    return rdma_control_send_stream_.get();
}

bool datastore_impl::initialize_rdma_sender(uint32_t slot_count, uint64_t remote_dma_address) {
    rdma_sender_ = rdma_data_sender_factory_for_test_
        ? rdma_data_sender_factory_for_test_(slot_count)
        : make_rdma_data_sender(slot_count);
    auto result = rdma_sender_->initialize(remote_dma_address);
    if (! result.success) {
        rdma_sender_.reset();
        LOG_LP(ERROR) << "rdma_sender::initialize() failed: " << result.error_message;
        return false;
    }
    return true;
}

rdma_sender_base* datastore_impl::get_rdma_sender() const noexcept {
    return rdma_sender_.get();
}

void datastore_impl::release_rdma_send_streams() noexcept {
    for (auto const& channel : log_channels_) {
        if (channel != nullptr) {
            channel->get_impl()->set_rdma_send_stream(nullptr);
        }
    }
}

bool datastore_impl::shutdown_rdma_sender() noexcept {
    rdma_control_send_stream_.reset();
    if (! rdma_sender_) {
        return true;
    }

    auto result = rdma_sender_->shutdown();
    if (! result.success) {
        LOG_LP(ERROR) << "rdma_sender::shutdown() failed: " << result.error_message;
        return false;
    }

    rdma_sender_.reset();
    return true;
}

std::optional<std::uint64_t> datastore_impl::initialize_rdma_ack_receiver(std::uint32_t slot_count) {
    if (ack_receiver_) {
        LOG_LP(ERROR) << "ack_receiver already initialized.";
        return std::nullopt;
    }

    ack_receiver_ = rdma_ack_receiver_factory_for_test_
        ? rdma_ack_receiver_factory_for_test_(slot_count)
        : make_rdma_ack_receiver(slot_count);
    auto result = ack_receiver_->initialize(
        // ACK frames are routed internally by the lib once finalize_channel_setup_with_sender
        // binds this receiver to the data sender; the user-supplied callback is unused.
        [](rdma_receive_event const&) {});
    if (! result.success) {
        LOG_LP(ERROR) << "ack_receiver::initialize() failed: " << result.error_message;
        ack_receiver_.reset();
        return std::nullopt;
    }

    auto dma_address = ack_receiver_->get_dma_address();
    if (! dma_address.has_value()) {
        LOG_LP(ERROR) << "ack_receiver::get_dma_address() returned no address.";
        [[maybe_unused]] auto const shutdown_result = ack_receiver_->shutdown();
        ack_receiver_.reset();
        return std::nullopt;
    }
    return dma_address;
}

bool datastore_impl::shutdown_rdma_ack_receiver() noexcept {
    if (! ack_receiver_) {
        return true;
    }

    auto result = ack_receiver_->shutdown();
    if (! result.success) {
        LOG_LP(ERROR) << "ack_receiver::shutdown() failed: " << result.error_message;
        return false;
    }

    ack_receiver_.reset();
    return true;
}

void datastore_impl::set_rdma_sender_for_test(std::unique_ptr<rdma_sender_base> sender) noexcept {
    rdma_sender_ = std::move(sender);
}

void datastore_impl::set_log_channel_connector_factory_for_test(
    std::function<std::unique_ptr<replication::replica_connector>()> factory) noexcept {
    log_channel_connector_factory_for_test_ = std::move(factory);
}

void datastore_impl::set_rdma_stream_factory_for_test(
        std::function<rdma_sender_base::stream_acquire_result(std::uint16_t)> factory) noexcept {
    rdma_stream_factory_for_test_ = std::move(factory);
}

void datastore_impl::set_rdma_control_send_stream_for_test(
        std::unique_ptr<rdma_send_stream_base> stream) noexcept {
    rdma_control_send_stream_ = std::move(stream);
}

void datastore_impl::set_handshake_connector_factory_for_test(
        handshake_connector_factory factory) noexcept {
    handshake_connector_factory_for_test_ = std::move(factory);
}

void datastore_impl::set_rdma_ack_receiver_factory_for_test(
        rdma_ack_receiver_factory factory) noexcept {
    rdma_ack_receiver_factory_for_test_ = std::move(factory);
}

void datastore_impl::set_rdma_data_sender_factory_for_test(
        rdma_data_sender_factory factory) noexcept {
    rdma_data_sender_factory_for_test_ = std::move(factory);
}

const std::optional<manifest::migration_info>& datastore_impl::get_migration_info() const noexcept {
    return migration_info_;
}

void datastore_impl::set_migration_info(const manifest::migration_info& info) noexcept {
    migration_info_ = info;
}

epoch_id_type datastore_impl::get_startup_durable_epoch() const noexcept {
    return startup_durable_epoch_;
}

void datastore_impl::set_startup_durable_epoch(epoch_id_type epoch) noexcept {
    startup_durable_epoch_ = epoch;
}

void datastore_impl::generate_hmac_secret_key() {
    // Generate 16 random bytes using OpenSSL RAND_bytes()
    // TODO: Future improvement - throw exception instead of abort when public API allows it
    if (RAND_bytes(hmac_secret_key_.data(), static_cast<int>(hmac_secret_key_.size())) != 1) {
        LOG_LP(ERROR) << "Failed to generate random bytes for BLOB access control secret key";
        std::abort(); // Current: abort due to noexcept constraint in public API
    }
}

const std::array<std::uint8_t, 16>& datastore_impl::get_hmac_secret_key() const noexcept {
    return hmac_secret_key_;
}

blob_reference_tag_type datastore_impl::generate_reference_tag(
        blob_id_type blob_id,
        std::uint64_t transaction_id) const {
    std::array<unsigned char, sizeof(blob_id_type) + sizeof(std::uint64_t)> input_bytes{};
    std::memcpy(input_bytes.data(), &blob_id, sizeof(blob_id_type));
    std::memcpy(input_bytes.data() + sizeof(blob_id_type),  // NOLINT(*-pointer-arithmetic)
            &transaction_id, sizeof(std::uint64_t));

    auto const& secret_key = get_hmac_secret_key();

    ERR_clear_error();

    std::array<unsigned char, EVP_MAX_MD_SIZE> md{};
    unsigned int md_len = 0;

    unsigned char* result = HMAC(EVP_sha256(),
            secret_key.data(),
            static_cast<int>(secret_key.size()),
            input_bytes.data(),
            input_bytes.size(),
            md.data(),
            &md_len);

    if (! result) {
        std::string msg = "Failed to calculate reference tag: ";
        // NOLINTNEXTLINE(google-runtime-int) : OpenSSL API requires unsigned long
        unsigned long openssl_err = 0;
        bool has_error = false;
        while ((openssl_err = ERR_get_error()) != 0) {
            has_error = true;
            std::array<char, 256> err_msg_buf{};
            ERR_error_string_n(openssl_err,
                    err_msg_buf.data(),
                    err_msg_buf.size());
            msg += "[" + std::to_string(openssl_err) + ": "
                    + err_msg_buf.data() + "] ";
        }
        if (! has_error) {
            msg += "No OpenSSL error code available.";
        }
        LOG_AND_THROW_BLOB_EXCEPTION_NO_ERRNO(msg);
    }

    blob_reference_tag_type tag = 0;
    std::memcpy(&tag, md.data(), sizeof(blob_reference_tag_type));

    return tag;
}

limestone::internal::logdir_file_registry& datastore_impl::file_registry() noexcept {
    return file_registry_;
}

void datastore_impl::acquire_manifest_lock(boost::filesystem::path const& location) {
    // acquire lock for manifest file
    fd_for_flock_ = internal::manifest::acquire_lock(location);
    if (fd_for_flock_ == -1) {
        // Saved first: the following steps (building the string, writing the log) may change errno
        int const lock_errno = errno;
        if (lock_errno == EWOULDBLOCK) {
            std::string err_msg = "another process is using the log directory: " + location.string();
            LOG(FATAL) << "/:limestone:config:datastore " << err_msg;
            throw limestone_exception(exception_type::initialization_failure, err_msg);
        }
        std::string err_msg = "failed to acquire lock for manifest in directory: " + location.string()
            + ": " + std::strerror(lock_errno);  // NOLINT(concurrency-mt-unsafe)
        LOG(FATAL) << "/:limestone:config:datastore " << err_msg;
        throw limestone_io_exception(exception_type::initialization_failure, err_msg, lock_errno);
    }
}

void datastore_impl::release_manifest_lock() noexcept {
    if (fd_for_flock_ != -1) {
        if (::close(fd_for_flock_) == -1) {
            VLOG(log_error) << "Failed to close lock file descriptor: " << strerror(errno);
        } else {
            fd_for_flock_ = -1;
        }
    }
}

void datastore_impl::create_log_directory(boost::filesystem::path const& location) const {
    boost::system::error_code error;
    const bool result_mkdir = boost::filesystem::create_directory(location, error);
    if (!result_mkdir || error) {
        LOG_AND_THROW_IO_EXCEPTION("fail to create directory: " + location.string(), error);
    }
    // persist the name of the created directory. location.parent_path() is empty for a relative location of
    // one element such as "data" and is the location itself for "data/", so the created directory is made
    // canonical and its trailing separators are removed before taking the parent
    boost::filesystem::path created = boost::filesystem::canonical(location, error);
    if (error) {
        LOG_AND_THROW_IO_EXCEPTION("fail to resolve the created directory: " + location.string(), error);
    }
    internal::remove_trailing_dir_separators(created);
    if (file_ops().fsync_directory(created.parent_path()) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fail to fsync the parent directory of " + created.string(), errno);
    }
}

void datastore_impl::create_blob_directories(boost::filesystem::path const& location) {
    boost::system::error_code error;
    initialize_blob_file_resolver(location);
    auto blob_root = blob_file_resolver().get_blob_root();
    const bool blob_root_exists = boost::filesystem::exists(blob_root, error);
    if (!blob_root_exists || error) {
        const bool result_mkdir = boost::filesystem::create_directories(blob_root, error);
        if (!result_mkdir || error) {
            LOG_AND_THROW_IO_EXCEPTION("fail to create directory: " + blob_root.string(), error);
        }
        // persist the name of the created directory (blob_root is right under the location)
        if (file_ops().fsync_directory(blob_root.parent_path()) != 0) {
            LOG_AND_THROW_IO_EXCEPTION("fail to fsync the parent directory of " + blob_root.string(), errno);
        }
    }
    // create the subdirectories for the BLOB files here and synchronize their parent once. Creating one when the
    // first BLOB is registered or received lets another thread see it before its parent is synchronized, and
    // return as if the name were persisted
    bool subdirectory_created = false;
    for (const boost::filesystem::path& subdirectory : blob_file_resolver().get_subdirectories()) {
        if (boost::filesystem::exists(subdirectory, error)) {
            continue;
        }
        if (!boost::filesystem::create_directory(subdirectory, error) || error) {
            LOG_AND_THROW_IO_EXCEPTION("fail to create directory: " + subdirectory.string(), error);
        }
        subdirectory_created = true;
    }
    if (subdirectory_created && file_ops().fsync_directory(blob_root) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fail to fsync the blob directory: " + blob_root.string(), errno);
    }
}

bool datastore_impl::is_remote_recovery() const noexcept {
    return log_transfer_mode_result_.mode == internal::log_transfer_mode::remote_recovery_rdma;
}

limestone::internal::startup_file_transfer_settings_parse_result const&
datastore_impl::get_startup_file_transfer_settings_result() const noexcept {
    return startup_file_transfer_settings_result_;
}

void datastore_impl::remove_blob_list_file(boost::filesystem::path const& location) const {
    const boost::filesystem::path blob_root = limestone::internal::blob_file_resolver(location).get_blob_root();
    const boost::filesystem::path list_file =
        blob_root / std::string(limestone::internal::remote_recovery::blob_list_file_name);
    boost::system::error_code error{};
    const bool removed = boost::filesystem::remove(list_file, error);
    if (error) {
        LOG_AND_THROW_IO_EXCEPTION("fail to remove the list file of the BLOB files: " + list_file.string(), error);
    }
    if (removed && file_ops().fsync_directory(blob_root) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fail to fsync the blob directory: " + blob_root.string(), errno);
    }
}

std::vector<limestone::internal::remote_file_entry> datastore_impl::begin_remote_recovery(
    boost::filesystem::path const& location) {
    remote_recovery_completion_->begin();

    // verify that the log directory does not exist or is empty. The existing files are neither overwritten nor
    // mixed with the transferred files
    boost::system::error_code error{};
    const bool location_exists = boost::filesystem::exists(location, error);
    if (error && error != boost::system::errc::no_such_file_or_directory) {
        LOG_AND_THROW_IO_EXCEPTION("fail to check the existence of the log directory: " + location.string(), error);
    }
    if (location_exists) {
        const bool location_empty = boost::filesystem::is_empty(location, error);
        if (error) {
            LOG_AND_THROW_IO_EXCEPTION("fail to check that the log directory is empty: " + location.string(), error);
        }
        if (! location_empty) {
            LOG_AND_THROW_EXCEPTION("the log directory must be empty or absent to start with the remote recovery: "
                                    + location.string());
        }
    } else {
        create_log_directory(location);
    }

    // create the marker file before the first transfer. From here until the lock (flock) is acquired, the marker
    // file is the only sign that the log directory is in use
    limestone::internal::remote_recovery_marker::create(location, file_ops());

    // create the place for the list file of the BLOB files and the BLOB files before the transfer
    create_blob_directories(location);

    remote_recovery_ = std::make_unique<limestone::internal::remote_recovery>(
        create_startup_file_transfer_client(location, startup_file_transfer_settings_result_.settings), location,
        file_ops(), file_registry_);
    remote_recovery_->connect();

    std::vector<limestone::internal::remote_file_entry> root_entries = remote_recovery_->list_root_files();
    const limestone::internal::control_file_selection selection =
        limestone::internal::select_control_files(root_entries);
    if (! selection.ok) {
        LOG_AND_THROW_EXCEPTION("fail to select the control files: " + selection.error_message);
    }
    remote_recovery_->pull_control_files(selection.control_files);

    // the manifest file has arrived, so the lock (flock) can be acquired. Acquire it before the background
    // threads are started
    acquire_manifest_lock(location);
    verify_remote_manifest(location);
    return root_entries;
}

void datastore_impl::verify_remote_manifest(boost::filesystem::path const& location) const {
    const boost::filesystem::path manifest_path = location / std::string(internal::manifest::file_name);
    const boost::optional<internal::manifest> received =
        internal::manifest::load_manifest_from_path(manifest_path, file_ops());
    if (! received) {
        LOG_AND_THROW_EXCEPTION("the manifest file received from the source server cannot be read: "
                                + manifest_path.string());
    }
    // the format version is not migrated. If it does not match, the startup fails
    const int version = received->get_persistent_format_version();
    if (version != internal::manifest::default_persistent_format_version) {
        LOG_AND_THROW_EXCEPTION("the persistent format version of the source server does not match: version "
                                + std::to_string(version) + ", this server requires version "
                                + std::to_string(internal::manifest::default_persistent_format_version));
    }
}

void datastore_impl::start_remote_transfers(
    boost::filesystem::path const& location,
    std::vector<limestone::internal::remote_file_entry> const& root_entries,
    limestone::internal::compaction_catalog const& catalog) {
    // at most one compacted WAL file may be registered. The name of the current compacted WAL file is taken from
    // the first record
    if (catalog.get_compacted_files().size() > 1) {
        LOG_AND_THROW_EXCEPTION("compaction catalog is inconsistent: multiple compacted files are recorded, "
                                "log directory: " + location.string());
    }
    const limestone::internal::transfer_targets targets =
        limestone::internal::determine_transfer_targets(root_entries, catalog);
    if (! targets.ok) {
        LOG_AND_THROW_EXCEPTION("fail to determine the files to transfer: " + targets.error_message);
    }
    for (limestone::internal::remote_file_entry const& entry : targets.unclassified_files) {
        LOG_LP(INFO) << "the file is not transferred because its name matches none of the kinds: "
                     << entry.path.string();
    }

    // the free space is measured only once, at this point where the files to transfer are determined
    boost::system::error_code error{};
    const boost::filesystem::space_info space = boost::filesystem::space(location, error);
    if (error) {
        LOG_AND_THROW_IO_EXCEPTION("fail to get the free space of the log directory: " + location.string(), error);
    }
    const limestone::internal::free_space_check_result space_check =
        limestone::internal::check_free_space(space.available, targets.total_size);
    if (! space_check.ok) {
        LOG_AND_THROW_EXCEPTION("fail to check the free space: " + space_check.error_message);
    }

    // the background threads are started after all the checks that may fail. The listing of the blob directory
    // is started before the pulls, because the pull threads read the list file of the BLOB files
    if (! targets.compacted_files.empty()) {
        remote_compacted_file_size_ = targets.compacted_files.front().size;
    }
    remote_recovery_->start_blob_listing();
    remote_recovery_->start_pulls(targets, space_check.blob_capacity);
}

void datastore_impl::wait_for_files_required_by_cursors(boost::filesystem::path const& location) {
    if (! remote_recovery_->wait_for_locator_files()) {
        LOG_AND_THROW_EXCEPTION(remote_transfer_cancellation_message());
    }
    const std::optional<std::string> compacted_file_name = get_current_compacted_file_name();
    if (! compacted_file_name.has_value() || ! remote_compacted_file_size_.has_value()) {
        return;
    }

    // read the locator files of the snapshot file and the compacted WAL file, to determine which is the primary
    // file
    const boost::filesystem::path snapshot_file =
        location / std::string(limestone::api::snapshot::subdirectory_name_)
        / std::string(limestone::api::snapshot::file_name_);
    boost::system::error_code error{};
    const boost::uintmax_t snapshot_size = boost::filesystem::file_size(snapshot_file, error);
    if (error) {
        LOG_AND_THROW_IO_EXCEPTION("cannot get the size of the file: " + snapshot_file.string(), error);
    }
    const limestone::internal::locator snapshot_locator{
        limestone::internal::locator_format::locator_file_path(snapshot_file),
        static_cast<std::uint64_t>(snapshot_size)};
    const limestone::internal::locator compacted_locator{
        limestone::internal::locator_format::locator_file_path(location / *compacted_file_name),
        *remote_compacted_file_size_};
    if (limestone::internal::region_allocator::compacted_file_is_primary(snapshot_locator, compacted_locator)) {
        // the cursors can read the compacted WAL file in order as it arrives, so do not wait for its pull to
        // complete
        return;
    }
    // if the snapshot file is the primary file, the cursors find the boundaries of the regions by a binary search
    // on the compacted WAL file. This binary search assumes that the whole file is accessible, so wait for the
    // pull to complete
    if (! remote_recovery_->wait_for_compacted_files()) {
        LOG_AND_THROW_EXCEPTION(remote_transfer_cancellation_message());
    }
}

std::string datastore_impl::remote_transfer_cancellation_message() const {
    const std::optional<limestone::internal::transfer_failure> failure = remote_recovery_->failure();
    if (! failure.has_value()) {
        // the transfer is cancelled only by a failure or by a stop request. With no failure recorded, it was
        // cancelled by a stop request
        return "the transfer of the remote recovery was cancelled by a stop request";
    }
    std::string message = "the transfer of the remote recovery failed: operation: " + failure->operation;
    if (! failure->target.empty()) {
        message += ", target: " + failure->target.string();
    }
    message += ", cause: " + failure->cause;
    return message;
}

std::optional<limestone::internal::compacted_file_transfer> datastore_impl::get_compacted_file_transfer() const {
    if (! remote_recovery_ || ! remote_compacted_file_size_.has_value()) {
        return std::nullopt;
    }
    // both remote_recovery and the function passed to the cursors hold the state. It is shared by shared_ptr, and
    // released when both are gone
    std::shared_ptr<std::atomic<limestone::internal::file_write_state>> state =
        remote_recovery_->compacted_file_state();
    if (state->load() == limestone::internal::file_write_state::written) {
        // a file that has been written can be read as a normal file
        return std::nullopt;
    }
    return limestone::internal::compacted_file_transfer{[state]() { return state->load(); },
                                                        *remote_compacted_file_size_};
}

void datastore_impl::start_remote_recovery_completion(boost::filesystem::path const& location,
                                                      blob_gc_startup_scan const& scan) {
    remote_recovery_completion_thread_ =
        std::thread(&datastore_impl::run_remote_recovery_completion, this, location, scan);
}

void datastore_impl::run_remote_recovery_completion(boost::filesystem::path const& location,
                                                    blob_gc_startup_scan const& scan) noexcept {
    pthread_setname_np(pthread_self(), "lstone_rr_done");
    // no exception leaves this thread. A failure is recorded in the state of the completion, and the waiting side
    // (a thread the upper layer called on) turns it into an exception

    // a cancellation of the transfer is not treated as an error here. If a failure of a pull caused it, the thread
    // that failed has already written an ERROR log there. If a stop request caused it, it is not an error
    if (! remote_recovery_->wait_until_finished()) {
        std::string const message = remote_transfer_cancellation_message();
        LOG_LP(INFO) << "the remote recovery ends without completing: " << message;
        remote_recovery_completion_->fail(message);
        return;
    }
    try {
        complete_remote_recovery(location, scan);
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "The completion of the remote recovery failed: " << e.what();
        remote_recovery_completion_->fail(e.what());
        return;
    } catch (...) {
        LOG_LP(ERROR) << "The completion of the remote recovery failed: unknown exception";
        remote_recovery_completion_->fail("unknown exception");
        return;
    }
    remote_recovery_completion_->complete();
    LOG_LP(INFO) << "the remote recovery has completed";
}

void datastore_impl::complete_remote_recovery(boost::filesystem::path const& location,
                                              blob_gc_startup_scan const& scan) {
    remote_recovery_->disconnect();
    // close the list file before removing it. Removing it while it is open removes only its name, and its space is
    // not released until it is closed
    remote_recovery_->close_blob_list_file();
    remove_blob_list_file(location);

    // fsync the directories that contain the received files. pull() fsyncs the content of a file but not its
    // parent directory. Without the fsync here, a received file may be missing from its directory after a power
    // failure. The files other than the BLOB files arrive directly under the log directory. The BLOB files arrive
    // in the subdirectories of the blob directory, all of which were created before the transfer
    if (file_ops().fsync_directory(location) != 0) {
        LOG_AND_THROW_IO_EXCEPTION("fail to fsync directory: " + location.string(), errno);
    }
    for (const boost::filesystem::path& subdirectory : blob_file_resolver().get_subdirectories()) {
        if (file_ops().fsync_directory(subdirectory) != 0) {
            LOG_AND_THROW_IO_EXCEPTION("fail to fsync directory: " + subdirectory.string(), errno);
        }
    }

    // remove the marker file after the fsync of the directories above. If it were removed first, a power failure
    // could leave a log directory that lacks some files and has no marker file
    limestone::internal::remote_recovery_marker::remove(location, file_ops());

    // start here the scans of the BLOB file GC, which a normal startup starts in ready()
    if (scan.enabled) {
        scan.collector->scan_blob_files(scan.boundary);
        scan.collector->scan_snapshot(scan.snapshot_file, scan.compacted_file);
    } else {
        LOG_LP(INFO) << "the BLOB file GC at startup is disabled";
    }

    // if the snapshot and the cursors have already been destroyed, the compaction worker thread starts here
    compaction_worker_launcher_->release();
}

void datastore_impl::wait_for_remote_recovery_completion() {
    const std::optional<std::string> failure_cause = remote_recovery_completion_->wait();
    if (failure_cause.has_value()) {
        LOG_AND_THROW_EXCEPTION("the remote recovery did not complete: " + failure_cause.value());
    }
}

std::shared_ptr<limestone::internal::remote_recovery_completion> datastore_impl::get_remote_recovery_completion()
    const noexcept {
    return remote_recovery_completion_;
}

void datastore_impl::stop_remote_recovery() {
    if (remote_recovery_) {
        remote_recovery_->stop();
    }
    // after stop(), the transfer has either completed or been cancelled, so the thread that processes the
    // completion is no longer waiting for the transfer
    if (remote_recovery_completion_thread_.joinable()) {
        remote_recovery_completion_thread_.join();
    }
    // if it is stopped before the thread that processes the completion is started (before ready()), the failure
    // is recorded here. It changes nothing if the completion or a failure has been recorded
    remote_recovery_completion_->fail("the remote recovery was stopped before it completed");
}

limestone::internal::remote_recovery* datastore_impl::get_remote_recovery() const noexcept {
    return remote_recovery_.get();
}

void datastore_impl::initialize_blob_file_resolver(boost::filesystem::path const& location) {
    blob_file_resolver_ = std::make_unique<limestone::internal::blob_file_resolver>(location);
}

limestone::internal::blob_file_resolver& datastore_impl::blob_file_resolver() noexcept {
    return require_blob_file_resolver();
}

limestone::internal::blob_file_resolver const& datastore_impl::blob_file_resolver() const noexcept {
    return require_blob_file_resolver();
}

boost::filesystem::path datastore_impl::resolve_blob_path(blob_id_type blob_id) const noexcept {
    return require_blob_file_resolver().resolve_path(blob_id);
}

void datastore_impl::register_live_blob_pool(limestone::internal::blob_pool_impl const* pool, blob_id_type next_blob_id) {
    {
        std::scoped_lock<std::mutex> lock(live_blob_pools_mutex_);
        live_blob_pools_[pool] = next_blob_id;
    }
}

void datastore_impl::unregister_live_blob_pool(limestone::internal::blob_pool_impl const* pool) noexcept {
    {
        std::scoped_lock<std::mutex> lock(live_blob_pools_mutex_);
        live_blob_pools_.erase(pool);
    }
}

blob_id_type datastore_impl::get_live_blob_pool_min_next_blob_id(blob_id_type next_blob_id) const {
    blob_id_type min_next_blob_id = next_blob_id;
    {
        std::scoped_lock<std::mutex> lock(live_blob_pools_mutex_);
        for (const auto& entry : live_blob_pools_) {
            min_next_blob_id = std::min(min_next_blob_id, entry.second);
        }
    }
    return min_next_blob_id;
}

limestone::internal::blob_file_resolver& datastore_impl::require_blob_file_resolver() noexcept {
    if (!blob_file_resolver_) {
        LOG_LP(FATAL) << "BLOB file resolver is not initialized.";
    }
    return *blob_file_resolver_;
}

limestone::internal::blob_file_resolver const& datastore_impl::require_blob_file_resolver() const noexcept {
    if (!blob_file_resolver_) {
        LOG_LP(FATAL) << "BLOB file resolver is not initialized.";
    }
    return *blob_file_resolver_;
}

}  // namespace limestone::api
