#include "service/features/collector/collector.runtime.h"

#include <cstdint>
#include <functional>
#include <span>
#include <utility>

#include <ruvia/asio_bridge.h>
#include <ruvia/operation_options.h>
#include <ruvia/timeout_duration.h>

#include "service/common/messaging/envelope.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::collector {

CollectorWorker::CollectorWorker(ruvia::event_loop_ref loop, std::unique_ptr<ruvia::redis_client> redisClient, common::WorkerIdentity identity, std::shared_ptr<service::common::LivePort> hub)
    : identity_(std::move(identity)), workerInstanceId_(service::infra::nextUuidV7(uuidState_)), consumer_("collector-" + std::to_string(identity_.index)),
      config_{ message::configStream(identity_.index, identity_.instanceId) },
      control_{ message::controlStream(identity_.index, identity_.instanceId) },
      high_{ message::commandStream(identity_.index, true, identity_.instanceId) },
      normal_{ message::commandStream(identity_.index, false, identity_.instanceId) },
      loop_(std::move(loop)), workerHandle_(loop_.worker()), redisClient_(std::move(redisClient)), redis_(redisClient_->executor().with_options({ .timeout_ = std::chrono::seconds(30) })),
      hub_(std::move(hub)), workWake_(workerHandle_), scheduler_(loop_), scope_(workerHandle_),
      tcp_(uuidState_, ruvia::asio_context(loop_), scheduler_.borrowTcpDeadlines(), identity_.index, identity_.count, [this](ProtocolConnectionInfo info) {
          sessions_.connected(std::move(info));
      },
           [this](IngressPacket packet) {
               sessions_.received(std::move(packet));
           },
           [this](std::string id, std::string reason) {
               sessions_.disconnected(std::move(id), std::move(reason));
           },
           [this](LinkState state) {
               snapshots_.update(std::move(state));
           },
           [this](std::string link, std::string target, std::string id, std::function<void(bool)> completed) {
               targets_.request({ std::move(link), std::move(target) }, std::move(id), std::move(completed));
           },
           [this](std::string link, std::string target, std::string id) {
               targets_.release({ std::move(link), std::move(target) }, std::move(id));
           }),
      targets_(redis_, identity_, scheduler_, scope_, [this](std::string_view id, std::string reason) {
          tcp_.revokeTarget(id, std::move(reason));
      }),
      sessions_(redis_, uuidState_, identity_, workerInstanceId_, group_, consumer_, scope_, scheduler_, tcp_, targets_), snapshots_(redis_, uuidState_, identity_, workerInstanceId_, scope_, sessions_) {}

CollectorWorker::~CollectorWorker() {
    if (!stopping_) {
        stop();
    }
}

ruvia::task<void> CollectorWorker::initialize() {
    for (const auto* input : { &config_, &high_, &normal_, &control_ }) {
        co_await infra::redis::ensureGroup(redis_, input->stream, group_);
    }
    if (hub_) {
        std::vector<std::string> channels;
        channels.reserve(4);
        for (const auto* input : { &config_, &control_, &high_, &normal_ }) {
            channels.emplace_back(message::consumer::inputChannel(identity_.channels, input->stream));
        }
        workWatcher_ = hub_->watch(std::move(channels), [this](std::string_view, std::string_view) {
            workWake_.notify();
        },
                                   [this](bool ready) {
                                       if (ready) {
                                           recoverInputs();
                                           workWake_.notify();
                                       }
                                   });
    }
    co_await snapshots_.initialize();
    scheduleTick();
}

void CollectorWorker::stop() noexcept {
    stopping_ = true;
    workWatcher_.reset();
    scheduler_.cancel(tickToken_);
    snapshots_.stop();
    sessions_.stop();
    targets_.stop();
    tcp_.stop();
    scope_.request_stop();
}

ruvia::task<void> CollectorWorker::shutdown() {
    if (stopping_) {
        co_return;
    }
    stop();
    try {
        co_await scope_.join();
    } catch (...) {
        logShutdownFailure("task_group");
    }
    co_await sessions_.releaseRoutes();
    co_await targets_.releaseAll();
    try {
        co_await snapshots_.erase();
    } catch (...) {
        logShutdownFailure("snapshot_cleanup");
    }
    scheduler_.stop();
}

void CollectorWorker::recoverInputs() noexcept {
    for (auto* input : { &config_, &control_, &high_, &normal_ }) {
        input->recovering = true;
    }
}

auto CollectorWorker::scheduleTick(std::chrono::milliseconds delay) -> void {
    if (stopping_) {
        return;
    }
    tickToken_ = scheduler_.scheduleAfter(delay, [this] {
        tickToken_ = 0;
        if (!stopping_) {
            scope_.spawn(tick());
        }
    });
}

auto CollectorWorker::recoverClaimedMessages(std::string_view error) -> void {
    LOG_WARN << "[Collector] " << error;
    // A successful XREADGROUP can assign messages to this consumer before a broken
    // connection prevents the reply from reaching us. Every local stream must therefore
    // drain its own PEL after either a blocking or non-blocking read fails.
    recoverInputs();
    snapshots_.requestRecovery();
    scheduleTick(kFailureDelay);
}

auto CollectorWorker::tick() -> ruvia::task<void> {
    try {
        bool handled = co_await consumeConfig();
        handled = co_await consumeControl() || handled;
        handled = co_await consumeCommand(true) || handled;
        handled = co_await consumeCommand(false) || handled;
        if (stopping_) {
            co_return;
        }
        if (handled) {
            scheduleTick();
        } else {
            scope_.spawn(waitForWork());
        }
    } catch (const std::exception& error) {
        // XREADGROUP assigns a whole batch to this worker before the individual messages
        // are processed. If one item fails, the remaining items are already in the PEL and
        // a subsequent `>` read cannot see them. Re-enter recovery for every local stream;
        // each stream is partitioned by worker, so this only replays messages already owned
        // by this worker and does not introduce cross-worker claiming or polling.
        recoverClaimedMessages(error.what());
    } catch (...) {
        recoverClaimedMessages("unknown_collector_exception");
    }
}

ruvia::task<bool> CollectorWorker::consumeConfig() {
    const auto messages = co_await readAvailable(config_, 16);
    const bool changed = co_await snapshots_.poll(!messages.empty());
    for (const auto& message : messages) {
        co_await infra::redis::acknowledgeAndDelete(redis_, identity_.channels, config_.stream, group_, message.id);
    }
    co_return changed || !messages.empty();
}

ruvia::task<bool> CollectorWorker::consumeCommand(bool high) {
    auto& input = high ? high_ : normal_;
    const auto messages = co_await readAvailable(input, kCommandConsumeBatch);
    for (const auto& message : messages) {
        co_await sessions_.dispatch(input.stream, message, high);
    }
    co_return !messages.empty();
}

ruvia::task<bool> CollectorWorker::consumeControl() {
    const auto messages = co_await readAvailable(control_, 32);
    for (const auto& message : messages) {
        const auto connectionId = message.get("connection_id");
        if (!connectionId.empty()) {
            tcp_.close(connectionId, message.get("reason").empty() ? "device_re_registered" : std::string(message.get("reason")));
        }
        co_await infra::redis::acknowledgeAndDelete(redis_, identity_.channels, control_.stream, group_, message.id);
    }
    co_return !messages.empty();
}

auto CollectorWorker::waitForWork() -> ruvia::task<void> {
    try {
        while (!stopping_) {
            const auto deadline = snapshots_.nextDeadline();
            const auto remaining = *ruvia::operation_deadline(deadline).remaining();
            const auto status = remaining <= std::chrono::milliseconds(0)
                ? ruvia::wait_status::timed_out
                : co_await workWake_.wait({ .timeout_ = remaining, .stop_token_ = scope_.token() });
            if (stopping_) {
                co_return;
            }
            if (status == ruvia::wait_status::value) {
                scheduleTick();
                co_return;
            }
            co_await snapshots_.onTimeout();
        }
    } catch (const std::exception& error) {
        if (!stopping_) {
            recoverClaimedMessages(error.what());
        }
    } catch (...) {
        if (!stopping_) {
            recoverClaimedMessages("unknown_wait_exception");
        }
    }
}

static auto appendStreamMessages(std::vector<message::StreamMessage>& messages, std::span<const ruvia::redis_stream_entry> entries) -> void {
    if (messages.empty()) {
        messages.reserve(entries.size());
    }
    for (const auto& entry : entries) {
        // Deleted pending entries still need their ID so the consumer can finalize them.
        message::StreamMessage message{ std::string(entry.id()), {} };
        const auto fields = entry.fields();
        message.fields.reserve(fields.size());
        for (const auto& field : fields) {
            auto& target = message.fields.emplace_back();
            target.name.assign(field.key());
            target.value.assign(field.value());
        }
        messages.push_back(std::move(message));
    }
}

auto CollectorWorker::readAvailable(Input& input, std::size_t count) -> ruvia::task<std::vector<message::StreamMessage>> {
    const ruvia::redis_stream_read_view reads[]{ { .stream_ = input.stream, .id_ = input.recovering ? "0" : ">" } };
    const auto batches = co_await redis_.xread_group(group_, consumer_, reads, { .count_ = count });
    std::vector<message::StreamMessage> messages;
    if (batches && !batches->empty()) {
        appendStreamMessages(messages, batches->front().entries());
    }
    if (messages.empty()) {
        input.recovering = false;
    }
    co_return messages;
}

} // namespace service::collector
