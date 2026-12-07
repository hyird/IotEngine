#include "service/features/edge/projection/projection.runtime.h"

namespace service::edge::projection {

auto ProjectionRuntime::start(ruvia::web_worker_ref worker) -> void {
    if (running_.exchange(true)) {
        return;
    }
    failed_.store(false);
    if (!worker.valid()) {
        running_.store(false);
        throw std::runtime_error("edge projector requires Service Workers");
    }
    stopSource_.emplace();
    try {
        service::utils::startWorkerTask(worker, stopSource_->token(), stopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
            stop_ = stop;
            leaseScope_ = std::make_unique<ruvia::task_scope>(context.worker());
            return run(context, ready);
        });
    } catch (...) {
        stop();
        throw;
    }
}

auto ProjectionRuntime::stop() noexcept -> void {
    running_.store(false);
    if (stopSource_) {
        stopSource_->request_stop();
        service::utils::joinWorkerTask(stopped_);
        leaseScope_.reset();
        stopSource_.reset();
    }
}

auto ProjectionRuntime::run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready) -> ruvia::task<void> {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    workerIndex_ = identity.index;
    instance_ = identity.instanceId;
    ReadSet reads{ .current = ProjectorStreams::current(workerIndex_, instance_) };
    std::exception_ptr failure;
    try {
        co_await acquire(context, reads);
        while (active(context)) {
            const auto revision = reads.revision;
            const auto notificationStreams = reads.streams;
            co_await service::utils::redis::withConsumerNotifications(
                ruvia::redis(context),
                context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                context.worker(),
                notificationStreams,
                kIngressGroup,
                stop_,
                [this, &context, &reads, &ready, revision](ruvia::channel_receiver<std::uint8_t>& notifications) -> ruvia::task<void> {
                    ready.set_value();
                    co_await consume(context, reads, notifications, revision);
                }
            );
        }
    } catch (...) {
        failed_.store(true);
        failure = std::current_exception();
    }
    co_await release(context, reads);
    running_.store(false);
    if (failure) {
        std::rethrow_exception(failure);
    }
}

auto ProjectionRuntime::acquire(ruvia::web_worker_context& context, ReadSet& reads) -> ruvia::task<void> {
    const auto redis = ruvia::redis(context);
    recoveryLeases_.clear();
    lostRecoveryLeases_.clear();
    state_ = {};
    leaseLost_.store(false);
    failed_.store(false);
    // NX is the only operation allowed to establish this Worker's lease; all
    // later renewals require the exact original token.
    if (!co_await ProjectorStreams::claimLease(redis, reads.current.lease, reads.current.token)) {
        throw std::runtime_error("edge projector lease is owned by another worker");
    }
    leaseAcquired_ = true;
    if (!leaseScope_) {
        throw std::runtime_error("edge projector lease scope is not ready");
    }
    // Renewal runs as its own task on this Worker so hydration and large
    // batches cannot starve it.
    leaseScope_->spawn(maintainLeases(context, reads.current, leaseScope_->token()));
    heartbeatStarted_ = true;

    co_await ProjectorStreams::registerStream(redis, reads.current.stream);
    reads.streams.push_back(reads.current.stream);
    co_await adoptDeadStreams(redis, reads);
    co_await service::utils::redis::ensureGroup(redis, reads.current.stream, kIngressGroup);
    co_await ProjectionService::initialize(context, state_);
    reads.nextDiscovery = std::chrono::steady_clock::now();
}

auto ProjectionRuntime::consume(ruvia::web_worker_context& context, ReadSet& reads, ruvia::channel_receiver<std::uint8_t>& notifications, std::size_t revision) -> ruvia::task<void> {
    const auto redis = ruvia::redis(context);
    const auto consumer = instance_ + ":service-" + std::to_string(workerIndex_);
    while (active(context)) {
        dropLostRecoveryStreams(reads);
        if (reads.revision != revision) {
            co_return;
        }
        bool discoveryFailed = false;
        try {
            if (std::chrono::steady_clock::now() >= reads.nextDiscovery) {
                co_await adoptDeadStreams(redis, reads);
                reads.nextDiscovery = std::chrono::steady_clock::now() + co_await ProjectorStreams::nextRecoveryDelay(redis);
            }
        } catch (const std::exception& error) {
            LOG_WARN << "edge stream discovery failed: " << error.what();
            discoveryFailed = true;
        }
        if (discoveryFailed) {
            if (active(context)) {
                co_await pause(context);
            }
            continue;
        }
        if (reads.revision != revision) {
            co_return;
        }
        if (!active(context)) {
            break;
        }

        const auto batches = co_await read(context, reads, consumer, notifications);
        if (!batches) {
            continue;
        }
        if (batches->empty()) {
            if (!co_await eraseDrainedStreams(context, reads)) {
                continue;
            }
            continue;
        }
        bool projectionFailed = false;
        bool drainedAny = false;
        try {
            for (const auto& batch : *batches) {
                if (!co_await projectBatch(context, reads, batch)) {
                    break;
                }
                drainedAny = true;
            }
        } catch (const std::exception& error) {
            reads.recovering = true;
            LOG_WARN << "edge projection failed: " << error.what();
            projectionFailed = true;
        }
        if (drainedAny && !reads.dead.empty()) {
            (void)co_await eraseDrainedStreams(context, reads);
        }
        if (projectionFailed && !leaseLost_.load()) {
            co_await pause(context);
        }
    }
}

auto ProjectionRuntime::read(ruvia::web_worker_context& context, ReadSet& reads, const std::string& consumer, ruvia::channel_receiver<std::uint8_t>& notifications) -> ruvia::task<std::optional<std::vector<service::utils::redis::StreamBatch>>> {
    std::optional<std::vector<service::utils::redis::StreamBatch>> batches;
    try {
        std::optional<std::chrono::milliseconds> delay;
        if (reads.dead.empty()) {
            delay = std::max(std::chrono::milliseconds(1), std::chrono::duration_cast<std::chrono::milliseconds>(reads.nextDiscovery - std::chrono::steady_clock::now()));
        } else {
            delay = std::chrono::milliseconds(0);
        }
        batches = co_await service::utils::redis::consumeGroup(
            ruvia::redis(context),
            context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
            reads.streams,
            kIngressGroup,
            consumer,
            reads.recovering,
            notifications,
            stop_,
            delay,
            kBatchSize,
            std::chrono::milliseconds(0)
        );
    } catch (const std::exception& error) {
        if (active(context)) {
            LOG_WARN << "edge stream read failed: " << error.what();
            reads.recovering = true;
        }
    }
    if (!batches && active(context)) {
        co_await pause(context);
    }
    co_return batches;
}

auto ProjectionRuntime::eraseDrainedStreams(ruvia::web_worker_context& context, ReadSet& reads) -> ruvia::task<bool> {
    try {
        for (auto dead = reads.dead.begin(); dead != reads.dead.end();) {
            if (co_await ProjectorStreams::eraseDeadStream(ruvia::redis(context), dead->second)) {
                recoveryLeases_.erase(dead->second.lease);
                dead = reads.drop(dead);
            } else {
                ++dead;
            }
        }
        co_return true;
    } catch (const std::exception& error) {
        LOG_WARN << "edge stream cleanup failed: " << error.what();
    }
    if (active(context)) {
        co_await pause(context);
    }
    co_return false;
}

auto ProjectionRuntime::dropLostRecoveryStreams(ReadSet& reads) -> void {
    if (lostRecoveryLeases_.empty()) {
        return;
    }
    for (auto dead = reads.dead.begin(); dead != reads.dead.end();) {
        if (!lostRecoveryLeases_.contains(dead->second.lease)) {
            ++dead;
            continue;
        }
        recoveryLeases_.erase(dead->second.lease);
        dead = reads.drop(dead);
        reads.recovering = true;
    }
    lostRecoveryLeases_.clear();
}

auto ProjectionRuntime::projectBatch(ruvia::web_worker_context& context, ReadSet& reads, const service::utils::redis::StreamBatch& batch) -> ruvia::task<bool> {
    const auto redis = ruvia::redis(context);
    if (leaseLost_.load()) {
        co_return false;
    }
    const ProjectorStreamOwner* owner = nullptr;
    if (batch.stream == reads.current.stream) {
        owner = &reads.current;
    } else if (const auto dead = reads.dead.find(batch.stream); dead != reads.dead.end()) {
        owner = &dead->second;
    }
    if (!owner) {
        throw std::runtime_error("edge projector batch is outside the owned stream set");
    }
    if (!co_await ProjectorStreams::leaseOwned(redis, owner->lease, owner->token)) {
        lostLease(context, reads, *owner);
        co_return false;
    }

    ProjectionBatch projected;
    projected.telemetry.reserve(batch.messages.size());
    for (const auto& message : batch.messages) {
        if (leaseLost_.load()) {
            co_return false;
        }
        const auto kind = message.get("kind");
        if (kind == service::message::edge::projector_stream::kMetadataKind) {
            const auto nodeId = message.get("node_id");
            if (!nodeId.empty()) {
                cancelDerivedExpiries(nodeId);
                co_await ProjectionService::refreshMetadata(context, state_, nodeId);
            }
        } else if (kind == service::message::edge::projector_stream::kIngressKind) {
            co_await ProjectionService::project(context, workerIndex_, state_, message.get("wire"), message.get("received_at_ms"), projected);
        }
    }
    if (leaseLost_.load()) {
        co_return false;
    }
    for (auto& expiry : co_await ProjectionService::publishTelemetry(context, projected)) {
        scheduleDerivedExpiry(context, std::move(expiry.parsed), std::move(expiry.config), expiry.deadline);
    }
    if (leaseLost_.load()) {
        co_return false;
    }
    if (!co_await ProjectorStreams::acknowledgeFenced(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, *owner, batch.messages)) {
        lostLease(context, reads, *owner);
        co_return false;
    }
    co_return true;
}

auto ProjectionRuntime::lostLease(ruvia::web_worker_context& context, ReadSet& reads, const ProjectorStreamOwner& owner) -> void {
    if (owner.stream == reads.current.stream) {
        markLeaseLost(context);
    } else {
        lostRecoveryLeases_.insert(owner.lease);
        reads.recovering = true;
    }
}

auto ProjectionRuntime::release(ruvia::web_worker_context& context, const ReadSet& reads) -> ruvia::task<void> {
    for (const auto& [id, expiry] : derivedExpiry_) {
        expiry.stop->request_stop();
    }
    derivedExpiry_.clear();
    if (heartbeatStarted_ && leaseScope_) {
        leaseScope_->request_stop();
        try {
            co_await leaseScope_->join();
        } catch (const std::exception& error) {
            LOG_WARN << "edge projector heartbeat stopped with error: " << error.what();
        } catch (...) {
            LOG_WARN << "edge projector heartbeat stopped with unknown error";
        }
    }
    heartbeatStarted_ = false;
    if (!leaseAcquired_) {
        co_return;
    }
    leaseAcquired_ = false;
    try {
        const auto redis = ruvia::redis(context);
        for (const auto& [key, token] : recoveryLeaseSnapshot()) {
            (void)co_await ProjectorStreams::releaseLease(redis, key, token);
        }
        (void)co_await ProjectorStreams::releaseLease(redis, reads.current.lease, reads.current.token);
    } catch (const std::exception& error) {
        LOG_WARN << "edge projector lease release failed: " << error.what();
    } catch (...) {
        LOG_WARN << "edge projector lease release failed: unknown error";
    }
}

auto ProjectionRuntime::markLeaseLost(ruvia::web_worker_context& context) noexcept -> void {
    failed_.store(true);
    if (leaseLost_.exchange(true)) {
        return;
    }
    try {
        ProjectionService::failWorker(context, diagnostics_);
    } catch (const std::exception& error) {
        LOG_WARN << "edge projector worker failure update failed: " << error.what();
    } catch (...) {
        LOG_WARN << "edge projector worker failure update failed: unknown error";
    }
    stopSource_->request_stop();
}

auto ProjectionRuntime::maintainLeases(ruvia::web_worker_context& context, ProjectorStreamOwner current, ruvia::stop_token scopeStop) -> ruvia::task<void> {
    const auto redis = ruvia::redis(context);
    const ruvia::stop_group leaseStop{ stop_, scopeStop };
    const auto stop = leaseStop.token();
    while (running_.load() && !stop.stop_requested()) {
        (void)co_await ruvia::sleep_for(context.worker(), kLeaseRenewInterval, stop);
        if (stop.stop_requested() || !running_.load()) {
            break;
        }
        try {
            if (!co_await ProjectorStreams::renewLease(redis, current.lease, current.token)) {
                markLeaseLost(context);
                co_return;
            }
            std::vector<std::string> lost;
            for (const auto& [key, token] : recoveryLeaseSnapshot()) {
                if (!co_await ProjectorStreams::renewLease(redis, key, token)) {
                    lost.push_back(key);
                }
            }
            for (const auto& key : lost) {
                recoveryLeases_.erase(key);
                lostRecoveryLeases_.insert(key);
            }
        } catch (const std::exception& error) {
            markLeaseLost(context);
            LOG_WARN << "edge projector lease renewal failed: " << error.what();
            co_return;
        }
    }
}

auto ProjectionRuntime::cancelDerivedExpiries(std::string_view nodeId) -> void {
    for (auto expiry = derivedExpiry_.begin(); expiry != derivedExpiry_.end();) {
        if (expiry->second.nodeId == nodeId) {
            expiry->second.stop->request_stop();
            expiry = derivedExpiry_.erase(expiry);
        } else {
            ++expiry;
        }
    }
}

auto ProjectionRuntime::scheduleDerivedExpiry(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage parsed, service::configuration::DerivedConfiguration config, std::optional<std::int64_t> deadline) -> void {
    const auto id = parsed.deviceId;
    if (const auto old = derivedExpiry_.find(id); old != derivedExpiry_.end()) {
        old->second.stop->request_stop();
        derivedExpiry_.erase(old);
    }
    if (!deadline || !running_.load() || leaseLost_.load()) {
        return;
    }
    const auto delay = std::chrono::milliseconds((std::max)(std::int64_t{ 1 }, *deadline - service::message::utcNowMilliseconds()));
    scheduleDerivedExpiryAfter(context, std::move(parsed), std::move(config), delay);
}

auto ProjectionRuntime::scheduleDerivedExpiryAfter(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage parsed, service::configuration::DerivedConfiguration config, std::chrono::milliseconds delay) -> void {
    const auto id = parsed.deviceId;
    if (const auto old = derivedExpiry_.find(id); old != derivedExpiry_.end()) {
        old->second.stop->request_stop();
        derivedExpiry_.erase(old);
    }
    if (!running_.load() || leaseLost_.load()) {
        return;
    }
    const auto generation = ++derivedGeneration_;
    auto stop = std::make_shared<ruvia::stop_source>();
    derivedExpiry_[id] = { parsed.connectionId, generation, stop };
    leaseScope_->spawn(expireDerived(context, std::move(parsed), std::move(config), (std::max)(std::chrono::milliseconds(1), delay), generation, std::move(stop)));
}

auto ProjectionRuntime::expireDerived(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage parsed, service::configuration::DerivedConfiguration config, std::chrono::milliseconds delay, std::uint64_t generation, std::shared_ptr<ruvia::stop_source> stop) -> ruvia::task<void> {
    const ruvia::stop_group expiryStop{ stop_, leaseScope_->token(), stop->token() };
    (void)co_await ruvia::sleep_for(
        context.worker(),
        delay,
        expiryStop.token()
    );
    if (expiryStop.token().stop_requested() || !running_.load() || leaseLost_.load()) {
        co_return;
    }
    const auto current = derivedExpiry_.find(parsed.deviceId);
    if (current == derivedExpiry_.end() || current->second.generation != generation) {
        co_return;
    }
    derivedExpiry_.erase(current);
    try {
        const auto next = co_await ProjectionService::expireDerived(context, parsed, config);
        if (!expiryStop.token().stop_requested() && running_.load() && !leaseLost_.load() &&
            !derivedExpiry_.contains(parsed.deviceId)) {
            scheduleDerivedExpiry(context, std::move(parsed), std::move(config), next);
        }
    } catch (const std::exception& error) {
        LOG_WARN << "edge derived expiry failed: " << error.what();
        if (!expiryStop.token().stop_requested() && running_.load() && !leaseLost_.load() &&
            !derivedExpiry_.contains(parsed.deviceId)) {
            scheduleDerivedExpiryAfter(context, std::move(parsed), std::move(config), std::chrono::seconds(1));
        }
    }
}

} // namespace service::edge::projection
