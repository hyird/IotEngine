#include <array>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_pool.h>

#include "service/common/collector/protocol_task.h"
#include "service/features/collector/command/command.processor.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/command/result/result_projector.h"
#include "service/infra/worker/wake.h"
#include "service/infra/worker/work_signal.h"

namespace {

using service::collector::CollectorCommandProcessor;
using service::collector::Commands;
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
    task.sessionEpoch = 17;
    task.mqttMessageId = "switch";
    task.elements.emplace_back("state", "1");
    task.createdAtMs = 100000;
    return task;
}

// Each loop can own the next dispatch turn; only loop 0 owns the device.
class Fixture final {
  public:
    Fixture() {
        pool_.start();
        on(0, [&] {
            const auto loop = pool_.loop(0);
            consumer = std::make_shared<WakeLatch>(loop.worker());
            commands.bind(0, loop.worker(), consumer);
        });
        for (std::size_t i = 0; i < waiters_.size(); ++i) {
            on(i, [&] {
                const auto loop = pool_.loop(i);
                waiters_[i].emplace(commands.dispatch.signal, loop.worker());
            });
        }
    }

    ~Fixture() {
        stop_.request_stop();
        for (std::size_t i = 0; i < waiters_.size(); ++i) {
            if (pending_[i]) {
                pending_[i]->wait();
            }
            on(i, [&] {
                waiters_[i].reset();
            });
        }
        on(0, [&] {
            commands.unbind(0);
            consumer.reset();
        });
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

    void listen(std::size_t index) {
        pending_[index].emplace(pool_.loop(index).submit(waiters_[index]->next(stop_.token())).take_value());
    }

    void expectDispatch(std::size_t index) {
        auto& pending = pending_[index];
        require(pending->wait_for(std::chrono::seconds(2)), "the Worker that triggered the command did not acquire the next turn");
        auto turn = std::move(*pending);
        pending.reset();
        require(std::move(turn).take_value(), "command dispatch was cancelled");
        require(!pending_[1 - index] || !pending_[1 - index]->ready(), "two Workers acquired the same command turn");
    }

    Commands commands{ 2 };
    std::shared_ptr<WakeLatch> consumer;

  private:
    template <typename Operation>
    static ruvia::task<void> call(Operation& operation) {
        operation();
        co_return;
    }

    static ruvia::task<ruvia::wait_status> wait(WakeLatch& latch) {
        co_return co_await latch.wait({ .timeout_ = std::chrono::seconds(2) });
    }

    ruvia::worker_pool pool_{ { .loop_count_ = 2 } };
    ruvia::stop_source stop_;
    std::array<std::optional<service::infra::WorkSignal::Waiter>, 2> waiters_;
    std::array<std::optional<ruvia::root_task<bool>>, 2> pending_;
};

void testPriorityAndSettlement() {
    Fixture f;
    auto& box = f.commands;
    f.listen(1);
    f.expectDispatch(1);
    require(box.takeDispatchRequest(), "startup did not recover previously committed rows");
    f.listen(0);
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
        require(task.sessionEpoch == 17 && task.mqttMessageId == "switch" && task.elements == overflow.elements, "the route generation or selected control message changed in transit");
        require(!task.expired(159999) && task.expired(160000), "the last permitted send instant changed");
        processor.track(std::move(task));
        require(processor.startSend("first", 159999) && processor.startSend("first", 160001), "crossing the deadline blocked verification of an already-written command");
        processor.finish("first", true, "", "");
        processor.finish("first", false, "lost_ack", "");
        auto second = box.take(0, true, 4);
        require(second.size() == 1 && second[0].messageId == "second", "another lane overtook the high queue");
        processor.track(std::move(second[0]));
        require(!processor.startSend("second", 160000), "expired queued command reached the wire");
        processor.finish("second", false, "dispatch_deadline_expired", "");
        box.unbind(0);
        require(box.take(0, false, 1).empty(), "detached commands may be delivered on a new socket");
    });
    f.listen(1);
    f.expectDispatch(0);
    require(!box.takeDispatchRequest(), "a receipt triggered a new command claim");
    const auto results = box.takeResults();
    require(results.size() == 3 && results[0].commandId == "first" && results[0].deviceId == "motor" && results[0].success, "a late failure replaced or duplicated the confirmed result");
    require(results[1].commandId == "second" && !results[1].success && results[1].reason == "dispatch_deadline_expired", "the reason for an unsent command was discarded");
    require(results[2].commandId == "normal" && !results[2].success && results[2].reason == "engine_device_offline", "shutdown lost a queued command");
    require(box.takeResults().empty(), "failed transaction can be retried by two consumers");
    box.settled(results);
}

void testOfflineRecoveryAndBatching() {
    Fixture f;
    auto& box = f.commands;
    f.listen(0);
    f.expectDispatch(0);
    require(box.takeDispatchRequest(), "startup did not recover previously committed rows");
    f.listen(1);
    f.on(1, [&] {
        box.notifyDispatch();
        box.notifyDispatch();
    });
    f.listen(0);
    f.expectDispatch(1);
    require(box.takeDispatchRequest() && !box.takeDispatchRequest(), "duplicate wakes were not coalesced");
    auto large = command("large");
    large.payload.assign(256 * 1024, 'x');
    require(box.enqueue(0, false, std::move(large), 3).empty(), "one large legal task cannot make progress");
    require(box.enqueue(0, false, command("tail"), 3).empty(), "small task rejected behind large task");
    auto batch = box.take(0, false, 3);
    require(batch.size() == 1 && batch[0].messageId == "large", "byte-bounded handoff consumed another task");
    f.on(0, [&] {
        box.complete(std::move(batch[0]), true, "");
    });
    auto tail = box.take(0, false, 3);
    require(tail.size() == 1 && tail[0].messageId == "tail", "batch truncation dropped a following task");
    f.on(0, [&] {
        CollectorCommandProcessor processor(box, 0);
        processor.track(std::move(tail[0]));
        require(processor.startSend("tail", 100001), "valid write was blocked");
        processor.finish("tail", false, "stale_session_epoch", "");
    });
    for (int i = 0; i < 255; ++i) {
        require(box.enqueue(0, true, command(std::to_string(i)), 255).empty(), "unexpected admission failure");
    }
    f.on(0, [&] {
        box.unbind(0);
    });
    f.listen(1);
    f.expectDispatch(0);
    const auto head = box.takeResults();
    require(head.size() == 256 && head.front().commandId == "large", "the first settlement exceeded its window or lost FIFO order");
    require(service::command::ResultProjector::collectorState(head[1].success, head[1].reason) == "UNKNOWN", "a session change after writing was treated as a definite rejection");
    f.on(0, [&] {
        box.settled(head);
    });
    f.listen(0);
    f.expectDispatch(0);
    const auto last = box.takeResults();
    require(last.size() == 1 && last.front().commandId == "254", "a burst of shutdown results was dropped or reordered across settlement batches");
    box.settled(last);
}

} // namespace

int main() {
    try {
        testPriorityAndSettlement();
        testOfflineRecoveryAndBatching();
        std::cout << "protocol task tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
