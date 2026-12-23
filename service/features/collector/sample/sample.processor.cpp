#include "service/features/collector/sample/sample.processor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <span>
#include <system_error>
#include <utility>

#include <ruvia/worker_signal.h>

#include "service/common/messaging/envelope.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/features/collector/sample/sample.types.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/ingest/journal.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

namespace {

constexpr std::size_t kBatchSamples = 256;
constexpr std::size_t kBatchBytes = 512 * 1024;
constexpr auto kBatchDelay = std::chrono::milliseconds(5);
constexpr std::size_t kActiveBatches = 4;
constexpr std::size_t kActiveBytes = kActiveBatches * kBatchBytes;

// 预留字段名、数值和 RESP 封装开销；只遍历变长字段，不为估算重复编码样本。
std::size_t journalBytes(const message::ParsedDeviceMessage& sample) noexcept {
    std::size_t bytes = 1024 + sample.acquisitionId.size() + sample.configurationDigest.size() + sample.eventKind.size() +
        2 * sample.messageId.size() + sample.causationId.size() + sample.linkId.size() + 2 * sample.deviceId.size() +
        sample.modelId.size() + sample.deviceCode.size() + sample.protocol.size() + sample.connectionId.size() +
        sample.storagePolicy.size() + sample.source.size() + sample.sequence.size() + sample.valuesJson.size();
    for (const auto& id : sample.rawPacketIds) {
        bytes += id.size() + 3;
    }
    for (const auto& payload : sample.rawPayloads) {
        bytes += 2 * payload.size() + 3;
    }
    return bytes;
}

[[noreturn]] void publicationStopped() {
    throw std::system_error(std::make_error_code(std::errc::operation_canceled), "collector sample publication stopped");
}

} // namespace

struct CollectorDerivedProcessor::Batch {
    explicit Batch(const ruvia::worker_ref& worker) : flush(worker), completed(worker) {}

    infra::WakeLatch flush;
    ruvia::worker_signal completed;
    std::exception_ptr failure;
    std::array<telemetry::JournalEntry, kBatchSamples> entries;
    std::size_t size = 0;
    std::size_t bytes = 0;
};

// 背压节点只存在于调用方的协程帧内。按到达顺序放行，避免超大样本被小样本持续抢占。
struct CollectorDerivedProcessor::Admission {
    ruvia::worker_signal ready;
    Admission* previous_ = nullptr;
    Admission* next_ = nullptr;
    bool queued_ = false;
};

CollectorDerivedProcessor::CollectorDerivedProcessor(ruvia::redis_executor redis, service::common::UuidV7State& uuidState, const common::WorkerIdentity& identity, ruvia::worker_ref worker, ruvia::task_group& scope)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity), worker_(std::move(worker)), scope_(scope) {}

bool CollectorDerivedProcessor::canAdmit(std::size_t bytes) {
    if (collecting_ && bytes > kBatchBytes - collecting_->bytes) {
        collecting_->flush.notify();
        collecting_.reset();
    }
    // 单条超过整个预算时独占发布器，不切分或丢弃原始报文。
    return activeBatches_ == 0 || ((collecting_ || activeBatches_ < kActiveBatches) && bytes <= kActiveBytes && activeBytes_ <= kActiveBytes - bytes);
}

void CollectorDerivedProcessor::wakeNext() {
    if (auto* next = blocked_.front()) {
        next->ready.notify();
    }
}

ruvia::task<void> CollectorDerivedProcessor::publish(const std::shared_ptr<Batch>& batch) {
    ++activeBatches_;
    activeBytes_ += batch->bytes;
    try {
        if (batch->bytes < kBatchBytes) {
            collecting_ = batch;
            const auto status = co_await batch->flush.wait({ .timeout_ = kBatchDelay, .stop_token_ = scope_.token() });
            // 满批唤醒到恢复执行之间，后续样本可能已经打开了新批次。
            if (collecting_ == batch) {
                collecting_.reset();
            }
            if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                publicationStopped();
            }
        }
        const auto redis = redis_.with_options({ .stop_token_ = scope_.token() });
        co_await telemetry::publishJournal(redis, identity_.channels, std::span(batch->entries).first(batch->size));
    } catch (...) {
        if (collecting_ == batch) {
            collecting_.reset();
        }
        batch->failure = std::current_exception();
    }
    activeBytes_ -= batch->bytes;
    --activeBatches_;
    batch->completed.notify();
    wakeNext();
}

void CollectorDerivedProcessor::reload(const RuntimeSnapshot& snapshot) {
    std::map<std::string, Entry, std::less<>> next;
    for (const auto& device : snapshot.devices) {
        if (device.calculationConfig.empty()) {
            continue;
        }
        if (const auto previous = calculations_.find(device.id);
            previous != calculations_.end() && previous->second.calculation->configuration == device.calculationConfig) {
            next.insert_or_assign(device.id, previous->second);
            continue;
        }
        try {
            if (auto prepared = service::derived::DerivedPointProcessor::prepare(device.id, device.calculationConfig)) {
                next.insert_or_assign(device.id, Entry{ std::make_shared<const service::derived::DeviceCalculation>(std::move(*prepared)), ++revision_ });
            }
        } catch (const std::exception& error) {
            LOG_WARN << "[Collector] derived_config_invalid: device_id=" << device.id << " " << error.what();
        }
    }
    calculations_ = std::move(next);
}

ruvia::task<CollectorDerivedProcessor::Outcome> CollectorDerivedProcessor::append(message::ParsedDeviceMessage& parsed, bool deduplicate) {
    const auto current = calculations_.find(parsed.deviceId);
    if (current == calculations_.end()) {
        const auto bytes = journalBytes(parsed);
        if (scope_.stop_requested()) {
            publicationStopped();
        }
        if (blocked_.front() || !canAdmit(bytes)) {
            Admission admission{ ruvia::worker_signal(worker_) };
            blocked_.push_back(admission);
            do {
                co_await admission.ready.wait();
            } while (!scope_.stop_requested() && !canAdmit(bytes));
            (void)blocked_.remove(admission);
            wakeNext();
            if (scope_.stop_requested()) {
                publicationStopped();
            }
        }

        // 首个调用者负责限时和提交；其余调用者在原协程中持有各自的样本，直至同一结果返回。
        const auto batch = collecting_ ? collecting_ : std::make_shared<Batch>(worker_);
        batch->entries[batch->size++] = { &parsed, deduplicate };
        batch->bytes += bytes;
        if (!collecting_) {
            co_await publish(batch);
        } else {
            activeBytes_ += bytes;
            if (batch->size == kBatchSamples || batch->bytes == kBatchBytes) {
                collecting_.reset();
                batch->flush.notify();
            }
            co_await batch->completed.wait();
        }
        if (batch->failure) {
            std::rethrow_exception(batch->failure);
        }
        co_return Outcome{};
    }
    // 持有本次使用的解析结果；等待 Redis 期间快照更新不会使其失效。
    const auto entry = current->second;
    const auto result = co_await service::derived::DerivedPointProcessor::append(redis_, identity_.channels, *entry.calculation, parsed, false, deduplicate);
    const auto latest = calculations_.find(parsed.deviceId);
    if (latest == calculations_.end() || latest->second.revision != entry.revision) {
        co_return Outcome{};
    }
    co_return Outcome{ result.nextDeadline, entry.revision };
}

ruvia::task<CollectorDerivedProcessor::Outcome> CollectorDerivedProcessor::expire(const DeviceDefinition& device, std::string_view connectionId, std::optional<std::uint64_t> revision) {
    const auto current = calculations_.find(device.id);
    if (current == calculations_.end() || (revision && current->second.revision != *revision)) {
        co_return Outcome{};
    }
    const auto entry = current->second;
    message::ParsedDeviceMessage parsed;
    parsed.messageId = service::infra::nextUuidV7(uuidState_);
    parsed.acquisitionId = parsed.messageId;
    parsed.causationId = parsed.messageId;
    parsed.linkId = device.linkId;
    parsed.deviceId = device.id;
    parsed.modelId = device.modelId;
    parsed.deviceCode = device.code;
    parsed.protocol = device.protocol;
    parsed.connectionId = connectionId;
    parsed.observedAtMs = parsed.occurredAtMs = message::utcNowMilliseconds();
    parsed.storagePolicy = device.storagePolicy;
    parsed.storageIntervalSeconds = device.storageIntervalSeconds;
    parsed.onlineWindowMs = std::clamp<std::int64_t>(device.onlineTimeout, 1, 86400) * 1000;
    parsed.source = "derived";
    AcquisitionSummary summary;
    summary.set<"values">(ruvia::model_map<ruvia::json_value>{});
    parsed.valuesJson = ruvia::to_json(summary);
    Outcome outcome{ .revision = entry.revision };
    try {
        const auto result = co_await service::derived::DerivedPointProcessor::append(redis_, identity_.channels, *entry.calculation, parsed, true);
        outcome.nextDeadline = result.nextDeadline;
    } catch (const std::exception& error) {
        LOG_WARN << "[Collector] derived_expiry_failed: " << error.what();
        outcome.nextDeadline = message::utcNowMilliseconds() + 1000;
    }
    const auto latest = calculations_.find(parsed.deviceId);
    if (latest == calculations_.end() || latest->second.revision != entry.revision) {
        co_return Outcome{};
    }
    co_return outcome;
}

} // namespace service::collector
