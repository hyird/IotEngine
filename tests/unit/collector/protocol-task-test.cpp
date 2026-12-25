#include <array>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/task.h>
#include <ruvia/worker_pool.h>

#include "service/common/collector/protocol_task.h"
#include "service/features/collector/command/command.processor.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/command/result/result_projector.h"
#include "service/infra/worker/wake.h"

namespace {

using service::collector::CollectorCommandProcessor;
using service::collector::Commands;
using service::collector::CommandStep;
using service::infra::WakeLatch;
using service::message::ProtocolTask;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

ProtocolTask command(std::string id) {
    ProtocolTask task;
    task.messageId = std::move(id);
    task.deviceId = "motor";
    task.linkId = "broker";
    task.protocol = "MQTT";
    task.connectionId = "socket";
    task.executionVersion = "validated-writer";
    task.sessionEpoch = 17;
    task.mqttMessageId = "switch";
    task.elements.emplace_back("state", "1");
    task.createdAtMs = 100000;
    return task;
}

// Both loops may dispatch and settle independently. Only loop 0 starts with a device.
class Fixture final {
  public:
    Fixture() {
        pool_.start();
        on(0, [&] {
            const auto loop = pool_.loop(0);
            consumer = std::make_shared<WakeLatch>(loop.worker());
            commands.bind(0, loop.worker(), consumer);
        });
        for (std::size_t i = 0; i < dispatch.size(); ++i) {
            on(i, [&] {
                const auto loop = pool_.loop(i);
                dispatch[i] = commands.local(i).dispatch.listen(loop.worker());
                receipts[i] = commands.local(i).receipts.listen(loop.worker());
            });
        }
    }

    ~Fixture() {
        for (std::size_t i = 0; i < dispatch.size(); ++i) {
            on(i, [&] {
                commands.unbind(i);
                dispatch[i].reset();
                receipts[i].reset();
                if (i == 0) {
                    consumer.reset();
                } else {
                    other_.reset();
                }
            });
        }
        pool_.request_stop();
        pool_.join();
    }

    template <typename Operation>
    void on(std::size_t index, Operation operation) {
        pool_.loop(index).submit(call(operation)).take_value().take_value();
    }

    void expectWake(std::size_t index, WakeLatch& latch) {
        const auto result = pool_.loop(index).submit(wait(latch)).take_value().take_value();
        require(result == ruvia::wait_status::value, "a cross-worker notification was lost");
    }

    void expectIdle(std::size_t index, WakeLatch& latch) {
        const auto result = pool_.loop(index).submit(wait(latch, std::chrono::milliseconds(1))).take_value().take_value();
        require(result == ruvia::wait_status::timed_out, "unexpected activation of an idle lane");
    }

    void bindOther() {
        on(1, [&] {
            const auto loop = pool_.loop(1);
            other_ = std::make_shared<WakeLatch>(loop.worker());
            commands.bind(1, loop.worker(), other_);
        });
    }

    Commands commands{ 2 };
    std::array<std::shared_ptr<WakeLatch>, 2> dispatch;
    std::array<std::shared_ptr<WakeLatch>, 2> receipts;
    std::shared_ptr<WakeLatch> consumer;

  private:
    template <typename Operation>
    static ruvia::task<void> call(Operation& operation) {
        operation();
        co_return;
    }

    static ruvia::task<ruvia::wait_status> wait(WakeLatch& latch, std::chrono::milliseconds timeout = std::chrono::seconds(2)) {
        co_return co_await latch.wait({ .timeout_ = timeout });
    }

    ruvia::worker_pool pool_{ { .loop_count_ = 2 } };
    std::shared_ptr<WakeLatch> other_;
};

void testPriorityAndSettlement() {
    Fixture f;
    auto& box = f.commands;
    require(box.recover() && !box.recover(), "startup must recover previously committed rows exactly once");
    require(box.enqueue(1, true, command("unbound"), 2) == "stale_session_epoch", "unbound slot took ownership");
    require(box.enqueue(2, true, command("outside"), 2) == "stale_session_epoch", "invalid slot was redirected");
    require(box.enqueue(0, false, command("normal"), 1).empty(), "normal command rejected");
    require(box.enqueue(0, true, command("first"), 2).empty(), "high command rejected");
    require(box.enqueue(0, true, command("second"), 2).empty(), "second high command rejected");
    auto overflow = command("overflow");
    require(box.enqueue(0, true, std::move(overflow), 2) == "queue_capacity_exceeded" && overflow.messageId == "overflow", "overflow consumed or evicted an operation");
    f.expectWake(0, *f.consumer);
    f.on(0, [&] {
        CollectorCommandProcessor processor(box, 0);
        auto first = box.take(0, true, 1);
        require(first.size() == 1 && first[0].messageId == "first", "high-priority FIFO or batch bound violated");
        auto& task = first.front();
        require(task.sessionEpoch == 17 && task.executionVersion == "validated-writer" && task.mqttMessageId == "switch" && task.elements == overflow.elements, "the validated configuration, route generation or selected control message changed in transit");
        require(!task.expired(159999) && task.expired(160000), "the last permitted send instant changed");
        processor.track(std::move(task));
        require(processor.startSend("first", 159998, CommandStep::Prepare) && processor.startSend("first", 159999, CommandStep::Request) && processor.startSend("first", 160001, CommandStep::Continuation), "crossing the deadline blocked verification of an already-written command");
        require(!processor.startSend("first", 160001, CommandStep::Request), "a second write borrowed the readback allowance");
        processor.finish("first", true, "", "");
        processor.finish("first", false, "lost_ack", "");
        auto second = box.take(0, true, 4);
        require(second.size() == 1 && second[0].messageId == "second", "another lane overtook the high queue");
        processor.track(std::move(second[0]));
        require(processor.startSend("second", 159999, CommandStep::Prepare), "valid S7 preparation was not admitted");
        require(!processor.startSend("second", 160000, CommandStep::Request) && !processor.startSend("second", 160000, CommandStep::Continuation), "S7 pre-read admitted an expired write or verification");
        processor.finish("second", false, "dispatch_deadline_expired", "");
        box.unbind(0);
        require(box.take(0, false, 1).empty(), "detached commands may be delivered on a new socket");
    });
    f.expectWake(0, *f.receipts[0]);
    f.expectIdle(0, *f.dispatch[0]);
    f.expectIdle(1, *f.receipts[1]);
    f.on(0, [&] {
        auto& local = box.local(0);
        const auto results = local.takeResults({});
        require(results.size() == 3 && results[0].commandId == "first" && results[0].deviceId == "motor" && results[0].success, "a late failure replaced or duplicated the confirmed result");
        require(results[1].commandId == "second" && !results[1].success && results[1].reason == "dispatch_deadline_expired", "the reason for an unsent command was discarded");
        require(results[2].commandId == "normal" && !results[2].success && results[2].reason == "engine_device_offline", "shutdown lost a queued command");
        require(local.takeResults({}).empty(), "failed transaction can be retried by two consumers");
        box.settled(results);
    });
}

void testOfflineRecoveryAndBatching() {
    Fixture f;
    auto& box = f.commands;
    require(box.recover(), "startup did not recover previously committed rows");
    const ruvia::uuid first("da609b21-b56c-4757-9b40-96e42189a811");
    const ruvia::uuid other("aca0d8dc-8381-4a27-9dbf-621a23eca485");
    const auto now = Commands::Time{};
    const auto later = now + std::chrono::seconds(1);
    f.on(1, [&] {
        auto& queue = box.local(1).dispatch;
        queue.request(first, later);
        queue.request(ruvia::uuid("DA609B21-B56C-4757-9B40-96E42189A811"), now);
    });
    f.on(0, [&] {
        box.local(0).dispatch.request(other, now);
    });
    f.expectWake(1, *f.dispatch[1]);
    f.expectWake(0, *f.dispatch[0]);
    f.expectIdle(1, *f.dispatch[1]);
    f.on(1, [&] {
        std::array<ruvia::uuid, 1> storage;
        auto& queue = box.local(1).dispatch;
        const auto batch = queue.take(now, storage);
        require(batch.size() == 1 && batch.front() == first && !queue.next(), "duplicate UUIDs or a different Worker's device entered the claim");
        // A new submission arrives while the previous claim is still in flight.
        queue.request(first, now);
        queue.request(first, later);
        queue.request(other, now);
        const auto fresh = queue.take(now, storage);
        require(fresh.size() == 1 && fresh.front() == first, "a failed claim postponed an intervening submission");
        const auto next = queue.take(now, storage);
        require(next.size() == 1 && next.front() == other && !queue.next(), "a full claim window dropped the next device");
        auto& expiry = box.local(1).expiry;
        expiry.request(first, later);
        expiry.request(other, now);
        const auto due = expiry.take(now, storage);
        require(due.size() == 1 && due.front() == other && expiry.next() == later, "a later command replaced an earlier per-device deadline");
        require(expiry.take(now, storage).empty(), "an old claim expired early");
        const auto retained = expiry.take(later, storage);
        require(retained.size() == 1 && retained.front() == first && !expiry.next(), "an old claim's deadline was lost");
    });
    f.on(0, [&] {
        std::array<ruvia::uuid, 1> storage;
        const auto batch = box.local(0).dispatch.take(now, storage);
        require(batch.size() == 1 && batch.front() == other, "another Worker consumed local dispatch");
    });
    auto large = command("large");
    large.payload.assign(256 * 1024, 'x');
    require(box.enqueue(0, false, std::move(large), 3).empty(), "one large legal task cannot make progress");
    require(box.enqueue(0, false, command("tail"), 3).empty(), "small task rejected behind large task");
    auto batch = box.take(0, false, 3);
    require(batch.size() == 1 && batch[0].messageId == "large", "byte-bounded handoff consumed another task");
    f.on(0, [&] {
        box.complete(0, std::move(batch[0]), true, "");
    });
    auto tail = box.take(0, false, 3);
    require(tail.size() == 1 && tail[0].messageId == "tail", "batch truncation dropped a following task");
    f.on(0, [&] {
        CollectorCommandProcessor processor(box, 0);
        processor.track(std::move(tail[0]));
        require(processor.startSend("tail", 100001, CommandStep::Request), "valid write was blocked");
        processor.finish("tail", false, "stale_session_epoch", "");
    });
    for (int i = 0; i < 255; ++i) {
        require(box.enqueue(0, true, command(std::to_string(i)), 255).empty(), "unexpected admission failure");
    }
    f.on(0, [&] {
        box.unbind(0);
    });
    f.expectWake(0, *f.receipts[0]);
    f.on(0, [&] {
        const auto head = box.local(0).takeResults({});
        require(head.size() == 256 && head.front().commandId == "large", "the first settlement exceeded its window or lost FIFO order");
        require(service::command::ResultProjector::collectorState(head[1].success, head[1].reason) == "UNKNOWN", "a session change after writing was treated as a definite rejection");
        box.settled(head);
        const auto last = box.local(0).takeResults({});
        require(last.size() == 1 && last.front().commandId == "254", "a burst of shutdown results was dropped or reordered across settlement batches");
        box.settled(last);
    });
}

void testReceiptReasons() {
    using service::command::ResultProjector;
    for (const auto body : { R"(mqtt_device_result: {"code":0,"readback":42})",
                             R"(mqtt_device_result: {"code":0,"reason":"modbus_readback_mismatch"})",
                             R"(mqtt_device_result: {"code":0,"write_ack_missing":false})" }) {
        require(ResultProjector::collectorState(true, body) == "SUCCEEDED", "an MQTT response body replaced its confirmed result");
    }
    require(ResultProjector::collectorState(false, R"(device_negative_ack: {"code":1,"readback_mismatch":1})") == "FAILED", "a device rejection was mistaken for an internal error code");
    require(ResultProjector::collectorState(false, "write_ack_missing:s7_readback_mismatch") == "UNKNOWN", "an unconfirmed write was treated as a verified mismatch");
    require(ResultProjector::collectorState(true, "modbus_readback_mismatch") == "READBACK_MISMATCH", "a verified readback mismatch was overridden by the transport result");
    require(ResultProjector::collectorState(true, "polling_readback_timeout") == "UNKNOWN", "a missing readback was counted as successful verification");
    require(ResultProjector::collectorState(false, "s7_prepare_failed") == "REJECTED", "a failed read before the physical write became ambiguous");
    require(ResultProjector::collectorState(false, "queue_capacity_exceeded") == "REJECTED", "a refused TCP write was treated as possibly sent");
    require(ResultProjector::collectorState(false, "sl651_reconnect_required") == "REJECTED", "the unsent successor inherited the previous SL651 command's ambiguity");
    require(ResultProjector::collectorState(false, "sl651_command_result_unknown") == "UNKNOWN" && ResultProjector::collectorState(false, "connection_lost_after_send") == "UNKNOWN", "a command that may have reached the device was treated as unsent");
}

void testReceiptCapacity() {
    Fixture f;
    auto& box = f.commands;
    constexpr std::size_t queueLimit = 20000;
    std::size_t admitted{};
    for (; admitted < queueLimit; ++admitted) {
        if (!box.enqueue(0, false, command(std::to_string(admitted)), queueLimit).empty()) {
            break;
        }
    }
    require(admitted > 0 && admitted < queueLimit, "in-flight admission has no independent bound");
    f.on(0, [&] {
        auto head = box.take(0, false, 1);
        require(head.size() == 1, "full queue lost its head");
        box.complete(0, std::move(head.front()), true, "");
        auto& local = box.local(0);
        auto first = local.takeResults({});
        local.retry(std::move(first), {});
        require(box.enqueue(0, true, command("overflow"), 1) == "queue_capacity_exceeded", "failed settlement freed its reserved slot");
        const auto retry = local.takeResults(local.nextRetry().value());
        box.settled(retry);
        require(box.enqueue(0, true, command("replacement"), 1).empty(), "settled receipt did not release capacity");
    });
}

void testIndependentSettlement() {
    Fixture f;
    f.bindOther();
    auto& box = f.commands;
    const auto now = Commands::Time{};
    const auto finish = [&](std::size_t index, std::string id, std::string device) {
        auto task = command(std::move(id));
        task.deviceId = std::move(device);
        require(box.enqueue(index, true, std::move(task), 1).empty(), "independent command could not enter its device queue");
        f.on(index, [&] {
            auto tasks = box.take(index, true, 1);
            require(tasks.size() == 1, "missing device command");
            box.complete(index, std::move(tasks.front()), true, "");
        });
    };
    finish(0, "failed", "A");
    finish(0, "unrelated", "B");
    f.on(0, [&] {
        auto& local = box.local(0);
        auto mixed = local.takeResults(now);
        require(mixed.size() == 2, "initial receipt batch lost a result");
        local.retry(std::move(mixed), now);
        auto isolated = local.takeResults(now);
        require(isolated.size() == 1 && isolated.front().commandId == "failed", "failed batch did not isolate the first device");
        local.retry(std::move(isolated), now);
    });
    finish(0, "successor", "A");
    finish(1, "remote", "C");
    f.expectWake(1, *f.receipts[1]);
    f.on(1, [&] {
        auto remote = box.local(1).takeResults(now);
        require(remote.size() == 1 && remote.front().commandId == "remote", "a different Worker owned or stalled local receipts");
        box.settled(remote);
    });
    f.on(0, [&] {
        auto& local = box.local(0);
        const auto unrelated = local.takeResults(now);
        require(unrelated.size() == 1 && unrelated.front().commandId == "unrelated", "a failed device delayed another device or its own successor overtook it");
        box.settled(unrelated);
        const auto retry = local.nextRetry();
        require(retry && *retry > now && local.takeResults(*retry - std::chrono::nanoseconds(1)).empty(), "receipt retried before its deadline");
        const auto restored = local.takeResults(*retry);
        require(restored.size() == 2 && restored[0].commandId == "failed" && restored[1].commandId == "successor", "same-device retry order changed");
        box.settled(restored);
        require(!local.nextRetry() && local.takeResults(*retry).empty(), "settled receipt left an active retry");
    });
}

} // namespace

int main() {
    try {
        testPriorityAndSettlement();
        testOfflineRecoveryAndBatching();
        testIndependentSettlement();
        testReceiptCapacity();
        testReceiptReasons();
        std::cout << "protocol task tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
