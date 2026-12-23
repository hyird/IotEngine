#include "service/features/collector/sample/sample.processor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <deque>
#include <exception>
#include <span>
#include <system_error>
#include <utility>

#include <ruvia/worker_signal.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/ingest/journal.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

namespace {

constexpr std::size_t kBatchSamples = 256;
constexpr std::size_t kPollsPerConnection = 32;
constexpr std::size_t kBatchBytes = 512 * 1024;
constexpr auto kBatchDelay = std::chrono::milliseconds(5);
constexpr std::size_t kActiveBatches = 4;
constexpr std::size_t kActiveBytes = kActiveBatches * kBatchBytes;

// 预留字段名、数值和 RESP 封装开销；只遍历变长字段，不为估算重复编码样本。
std::size_t journalBytes(const message::ParsedDeviceMessage& sample) noexcept {
    std::size_t bytes = 1024 + sample.acquisitionId.size() + sample.configurationDigest.size() + sample.eventKind.size() +
        2 * sample.messageId.size() + sample.causationId.size() + sample.linkId.size() + 2 * sample.deviceId.size() +
        sample.modelId.size() + sample.deviceCode.size() + sample.protocol.size() + sample.connectionId.size() +
        sample.storagePolicy.size() + sample.source.size() + sample.sequence.size() + sample.valuesJson.size() + sample.derivedJson.size();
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

struct CollectorSampleProcessor::Batch {
    explicit Batch(const ruvia::worker_ref& worker) : flush(worker), completed(worker) {}

    infra::WakeLatch flush;
    ruvia::worker_signal completed;
    std::exception_ptr failure;
    std::array<telemetry::JournalEntry, kBatchSamples> entries;

    struct Poll {
        message::ParsedDeviceMessage sample;
        std::uint64_t epoch;
    };

    // JournalEntry 借用样本；同批追加不能移动先前接管的样本。
    std::deque<Poll> polls;
    std::size_t size = 0;
    std::size_t bytes = 0;
};

// 背压节点只存在于调用方的协程帧内。按到达顺序放行，避免超大样本被小样本持续抢占。
struct CollectorSampleProcessor::Admission {
    ruvia::worker_signal ready;
    Admission* previous_ = nullptr;
    Admission* next_ = nullptr;
    bool queued_ = false;
};

CollectorSampleProcessor::CollectorSampleProcessor(ruvia::redis_executor redis, const common::WorkerIdentity& identity, ruvia::worker_ref worker, ruvia::task_group& scope, PollFailure pollFailure)
    : redis_(std::move(redis)), identity_(identity), worker_(std::move(worker)), scope_(scope), pollFailure_(std::move(pollFailure)) {}

bool CollectorSampleProcessor::canAdmit(std::size_t bytes) {
    if (collecting_ && bytes > kBatchBytes - collecting_->bytes) {
        collecting_->flush.notify();
        collecting_.reset();
    }
    // 单条超过整个预算时独占发布器，不切分或丢弃原始报文。
    return activeBatches_ == 0 || ((collecting_ || activeBatches_ < kActiveBatches) && bytes <= kActiveBytes && activeBytes_ <= kActiveBytes - bytes);
}

void CollectorSampleProcessor::wakeNext() {
    if (auto* next = blocked_.front()) {
        next->ready.notify();
    }
}

void CollectorSampleProcessor::stage(Batch& batch, const message::ParsedDeviceMessage& sample, bool deduplicate, std::size_t bytes) {
    batch.entries[batch.size++] = { &sample, deduplicate };
    batch.bytes += bytes;
    if (collecting_) {
        activeBytes_ += bytes;
        if (batch.size == kBatchSamples || batch.bytes == kBatchBytes) {
            collecting_.reset();
            batch.flush.notify();
        }
    }
}

bool CollectorSampleProcessor::trySubmitPoll(ProtocolAction& action, std::uint64_t sessionEpoch) {
    auto& parsed = action.parsed;
    if (action.kind != ProtocolActionKind::PublishParsed || !action.acquisitionSummary || action.publicationToken != 0 ||
        !action.commandId.empty() || blocked_.front() || scope_.stop_requested()) {
        return false;
    }
    // 同一连接只能追加到同一未封口批。跨批须等前批确认，不能依赖 Redis 池的连接顺序。
    const auto pending = pendingPolls_.find(parsed.connectionId);
    if (pending != pendingPolls_.end() && (pending->second.epoch != sessionEpoch || pending->second.batch != collecting_ || pending->second.count >= kPollsPerConnection)) {
        return false;
    }
    attachPlan(parsed);
    const auto bytes = journalBytes(parsed);
    if (bytes >= kBatchBytes || !canAdmit(bytes) || (pending != pendingPolls_.end() && !collecting_)) {
        return false;
    }
    const auto batch = collecting_ ? collecting_ : std::make_shared<Batch>(worker_);
    auto& poll = batch->polls.emplace_back();
    const auto window = pending == pendingPolls_.end() ? pendingPolls_.try_emplace(parsed.connectionId, Window{ batch, sessionEpoch }).first : pending;
    ++window->second.count;
    poll.epoch = sessionEpoch;
    poll.sample = std::move(parsed);
    const bool first = !collecting_;
    stage(*batch, poll.sample, false, bytes);
    if (first) {
        try {
            scope_.spawn(publish(batch));
        } catch (...) {
            pendingPolls_.erase(window);
            parsed = std::move(poll.sample);
            throw;
        }
    }
    return true;
}

ruvia::task<void> CollectorSampleProcessor::flushPolls(std::optional<std::string_view> connectionId) {
    do {
        const auto pending = connectionId ? pendingPolls_.find(*connectionId) : pendingPolls_.begin();
        if (pending == pendingPolls_.end()) {
            co_return;
        }
        const auto batch = pending->second.batch;
        if (collecting_ == batch) {
            collecting_.reset();
            batch->flush.notify();
        }
        co_await batch->completed.wait();
    } while (!connectionId);
}

ruvia::task<void> CollectorSampleProcessor::publish(std::shared_ptr<Batch> batch) {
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
    for (const auto& poll : batch->polls) {
        pendingPolls_.erase(poll.sample.connectionId);
    }
    batch->completed.notify();
    wakeNext();
    // 先摘掉整个批次再报告：失败处理可以同步关闭连接、触发断开事件。
    if (batch->failure && !batch->polls.empty()) {
        const auto report = [&](std::string_view reason) {
            for (const auto& poll : batch->polls) {
                pollFailure_(poll.sample, poll.epoch, reason);
            }
        };
        try {
            std::rethrow_exception(batch->failure);
        } catch (const std::exception& error) {
            report(error.what());
        } catch (...) {
            report("unknown_publication_exception");
        }
    }
}

void CollectorSampleProcessor::reload(const RuntimeSnapshot& snapshot) {
    plans_.clear();
    for (const auto& device : snapshot.devices) {
        if (device.calculationConfig.empty()) {
            continue;
        }
        try {
            auto plan = derived::DerivedPointProcessor::project(device.id, device.calculationConfig);
            if (!plan.empty()) {
                plans_.insert_or_assign(device.id, std::move(plan));
            }
        } catch (const std::exception& error) {
            LOG_WARN << "[Collector] derived_config_invalid: device_id=" << device.id << " " << error.what();
        }
    }
}

void CollectorSampleProcessor::attachPlan(message::ParsedDeviceMessage& parsed) const {
    if (const auto plan = plans_.find(parsed.deviceId); plan != plans_.end()) {
        parsed.derivedJson = plan->second;
    } else {
        parsed.derivedJson.clear();
    }
}

ruvia::task<void> CollectorSampleProcessor::append(message::ParsedDeviceMessage& parsed, bool deduplicate) {
    attachPlan(parsed);
    if (pendingPolls_.contains(parsed.connectionId)) {
        co_await flushPolls(parsed.connectionId);
    }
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
    const bool first = !collecting_;
    stage(*batch, parsed, deduplicate, bytes);
    if (first) {
        co_await publish(batch);
    } else {
        co_await batch->completed.wait();
    }
    if (batch->failure) {
        std::rethrow_exception(batch->failure);
    }
}

} // namespace service::collector
