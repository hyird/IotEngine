#include <array>
#include <chrono>
#include <cstddef>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_pool.h>
#include <ruvia/worker_ref.h>

#include "service/features/ingest/ingest.processor.h"
#include "service/infra/worker/wake.h"

namespace {
using service::message::ParsedDeviceMessage;
using service::telemetry::Buffer;
using service::telemetry::Receipt;
using namespace std::chrono_literals;

void require(bool value, std::string_view message) {
    if (!value) {
        throw std::runtime_error(std::string(message));
    }
}

constexpr std::size_t kMiB = 1024 * 1024;

ParsedDeviceMessage sample(std::string id, std::size_t payloadMiB = 0, std::string_view device = "first") {
    ParsedDeviceMessage result;
    result.deviceId = device;
    result.acquisitionId = std::move(id);
    if (payloadMiB) {
        // 共享原文也要逐条计费，无须为容量测试实际分配上百 MiB。
        static const auto packet = std::make_shared<const service::message::PacketBytes>(kMiB);
        result.rawPayloads.assign(payloadMiB, packet);
    }
    return result;
}

struct Fixture final {
    service::infra::WakeLatch wake{ ruvia::worker_ref::current() };
    Buffer buffer;

    Fixture() { buffer.open(wake, std::make_shared<service::telemetry::WriteDirectory>()); }
};

ruvia::task<bool> accepted(Receipt receipt, ruvia::stop_token stop = {}) {
    try {
        co_await receipt.wait(std::move(stop));
        co_return true;
    } catch (const std::runtime_error&) {
        co_return false;
    }
}

ruvia::task<void> testBudgets() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    auto polls = std::array{ sample("poll", Buffer::kPollBytes / kMiB - 1), sample("over", 1), sample("tail") };
    require(buffer.offer(polls) == 2 && buffer.rejected() == 2, "polls exceeded their budget or bypassed a rejected record");
    require(polls[1].acquisitionId == "over" && !polls[1].rawPayloads.empty() && polls[2].acquisitionId == "tail", "rejected polls were consumed");
    auto push = sample("push", 32);
    const auto receipt = buffer.submit({ &push, 1 });
    const auto charged = buffer.bytes();
    auto batch = buffer.take(10);
    require(batch.size() == 2 && batch[0].sample.acquisitionId == "poll" && batch[1].sample.acquisitionId == "push", "polls blocked a push or mixed traffic was reordered");
    require(charged == batch[0].bytes() + batch[1].bytes() && !buffer.backlog().bytes && !buffer.backlog().samples, "in-flight work was still waiting to be taken");
    batch[1].settle(true);
    co_await receipt.wait();
    require(buffer.bytes() == charged && buffer.offer({ &polls[1], 1 }) == 1, "an in-flight batch released capacity before release()");
    buffer.release();
    require(!buffer.bytes() && buffer.offer({ &polls[1], 1 }) == 0, "a finished batch leaked capacity");
}

ruvia::task<void> testInFlightPoll() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    require(!buffer.deferPoll(), "an idle worker delayed a poll");
    auto pushes = std::array{ sample("push", (Buffer::kCapacity - Buffer::kPollReserve) / kMiB - 1), sample("over", 1), sample("tail") };
    const auto receipt = buffer.submit(pushes);
    require(buffer.deferPoll() && buffer.deferred() == 1 && buffer.rejected() == 2, "pushes consumed the reserve for outstanding polls");
    require(!receipt.ready() && pushes[1].acquisitionId == "over" && pushes[2].acquisitionId == "tail", "a partial admission settled early or consumed the rejected tail");
    auto poll = sample("reply", Buffer::kPollReserve / kMiB);
    require(buffer.offer({ &poll, 1 }) == 0, "a push blocked an outstanding poll reply");
    auto batch = buffer.take(1);
    require(batch.size() == 1 && batch.front().sample.acquisitionId == "push", "a partial admission lost the admitted prefix");
    auto over = sample("over", 1);
    require(buffer.offer({ &over, 1 }) == 1 && buffer.bytes() <= Buffer::kCapacity, "in-flight pushes did not count towards the total budget");
    batch.front().settle(true);
    buffer.release();
    require(receipt.ready() && !(co_await accepted(receipt)), "a partially admitted packet was acknowledged");
    require(!buffer.deferPoll() && buffer.offer({ &over, 1 }) == 0, "polls did not resume after the push committed");
    const auto replies = buffer.take(2);
    require(replies.size() == 2 && replies.front().sample.acquisitionId == "reply" && replies.back().sample.acquisitionId == "over", "reserved replies were lost or reordered");
    buffer.release();
    require(!buffer.bytes() && buffer.rejected() == 3, "mixed traffic leaked capacity or miscounted rejections");
}

ruvia::task<void> testReceipts() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    require(buffer.submit({}).ready() && (co_await accepted({})), "an empty submission did not complete immediately");
    auto samples = std::array{ sample("1", 1), sample("2", 0, "second"), sample("3") };
    const auto receipt = buffer.submit(samples);
    const auto worker = ruvia::worker_ref::current();
    ruvia::task_group waiting(worker);
    waiting.spawn(receipt.wait());
    const auto first = buffer.backlog();
    auto head = buffer.take(3, 2048);
    require(head.size() == 1 && head.front().sample.acquisitionId == "1", "an oversized head did not get its own batch");
    head.front().settle(true);
    head.front().settle(false);
    buffer.release();
    require(buffer.backlog().samples == 2 && buffer.backlog().since == first.since && !receipt.ready(), "a partial drain restarted the window or acknowledged the packet");
    auto tail = buffer.take(3, 2048);
    require(tail.size() == 2 && tail[0].sample.acquisitionId == "2" && tail[1].sample.acquisitionId == "3", "device changes or byte limits reordered records");
    tail[1].settle(true);
    require(!receipt.ready(), "a duplicate settlement advanced the packet twice");
    tail[0].settle(true);
    buffer.release();
    co_await waiting.join();
    require(receipt.ready() && (co_await accepted(receipt)), "a finished receipt could not be read again");

    auto mixed = std::array{ sample("4"), sample("5") };
    const auto partial = buffer.submit(mixed);
    auto pair = buffer.take(2);
    require(pair.size() == 2, "a packet lost a record");
    pair.front().settle(false);
    require(!partial.ready(), "a rejection completed the receipt while another record was in progress");
    pair.back().settle(true);
    buffer.release();
    require(!(co_await accepted(partial)), "a partly rejected submission was acknowledged");
}

ruvia::task<void> testAbandonedDeliveries() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    std::array<Receipt, 3> receipts;
    for (std::size_t i = 0; i < receipts.size(); ++i) {
        auto input = sample(std::to_string(i));
        receipts[i] = buffer.submit({ &input, 1 });
    }
    auto batch = buffer.take(3);
    require(batch.size() == 3, "a queued sample was lost");
    batch.erase(batch.begin());
    require(!(co_await accepted(receipts[0])), "a dropped sample was acknowledged");
    require(!receipts[1].ready() && !receipts[2].ready() && batch[0].sample.acquisitionId == "1", "moving a delivery settled it");
    batch.front().settle(true);
    batch.clear();
    buffer.release();
    require((co_await accepted(receipts[1])) && !(co_await accepted(receipts[2])), "destruction changed a settled sample or acknowledged an abandoned one");
}

ruvia::task<void> testClose() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    auto samples = std::array{ sample("1"), sample("2") };
    const auto receipt = buffer.submit(samples);
    auto taken = buffer.take(1);
    buffer.close();
    require(!receipt.ready() && taken.size() == 1 && !buffer.backlog().samples && buffer.bytes() == taken.front().bytes(), "close did not separate queued and in-flight work");
    taken.front().settle(true);
    buffer.release();
    require(!buffer.bytes() && !(co_await accepted(receipt)), "closing acknowledged a partly discarded packet or leaked capacity");
    auto poll = sample("3");
    auto push = sample("4");
    require(buffer.offer({ &poll, 1 }) == 1 && !(co_await accepted(buffer.submit({ &push, 1 }))), "a closed buffer accepted a sample");
    require(poll.acquisitionId == "3" && push.acquisitionId == "4", "a closed buffer consumed a sample");
    buffer.open(fixture.wake, std::make_shared<service::telemetry::WriteDirectory>());
    require(buffer.offer({ &poll, 1 }) == 0, "a reopened buffer refused a poll");
    const auto next = buffer.take(2);
    require(next.size() == 1 && next.front().sample.acquisitionId == "3", "reopening replayed discarded samples");
    buffer.release();
}

ruvia::task<void> testInterruptedWait() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    auto input = sample("1");
    const auto receipt = buffer.submit({ &input, 1 });
    ruvia::stop_source stop;
    const auto worker = ruvia::worker_ref::current();
    ruvia::task_group waiting(worker);
    bool interrupted = false;
    const auto watch = [&]() -> ruvia::task<void> {
        interrupted = !(co_await accepted(receipt, stop.token()));
    };
    waiting.spawn(watch());
    stop.request_stop();
    co_await waiting.join();
    require(interrupted && !receipt.ready(), "stopping did not interrupt the wait or settled the receipt");
    auto batch = buffer.take(1);
    require(batch.size() == 1, "an interrupted wait dropped the sample");
    batch.front().settle(true);
    buffer.release();
    co_await receipt.wait();
}

ruvia::task<void> testWake() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    const auto offer = [&](std::string id) {
        auto input = sample(std::move(id));
        require(buffer.offer({ &input, 1 }) == 0, "a poll was unexpectedly refused");
    };
    const auto started = std::chrono::steady_clock::now();
    buffer.demand(4);
    offer("1");
    require(co_await fixture.wake.wait({ .timeout_ = 1s }) == ruvia::wait_status::value && buffer.backlog().since >= started, "the first poll did not start a gathering window");
    const auto first = buffer.backlog();
    offer("2");
    auto push = sample("3");
    const auto receipt = buffer.submit({ &push, 1 });
    require(co_await fixture.wake.wait({ .timeout_ = 1ms }) == ruvia::wait_status::timed_out, "an ordinary push interrupted the gathering window");
    offer("4");
    require(co_await fixture.wake.wait({ .timeout_ = 1s }) == ruvia::wait_status::value && buffer.backlog().since == first.since, "the count threshold did not wake the worker");
    auto batch = buffer.take(4);
    require(batch.size() == 4 && batch[2].sample.acquisitionId == "3" && !receipt.ready(), "a mixed batch reordered a push or acknowledged it early");
    batch[2].settle(true);
    buffer.release();
    co_await receipt.wait();
    const auto restart = std::chrono::steady_clock::now();
    buffer.demand(10, first.bytes * 2);
    offer("5");
    require(co_await fixture.wake.wait({ .timeout_ = 1s }) == ruvia::wait_status::value && buffer.backlog().since >= restart, "an empty buffer did not start a new gathering window");
    offer("6");
    require(co_await fixture.wake.wait({ .timeout_ = 1s }) == ruvia::wait_status::value, "the byte threshold did not wake the worker");
}

ruvia::task<void> testDeferred() {
    Fixture fixture;
    auto& buffer = fixture.buffer;
    auto poll = sample("poll", 1);
    require(!buffer.offer({ &poll, 1 }), "poll not admitted");
    auto input = sample("push");
    const auto receipt = buffer.submit({ &input, 1 });
    const auto initial = buffer.backlog();
    auto batch = buffer.take(2);
    for (auto& item : batch) {
        buffer.defer(std::move(item));
    }
    buffer.release();
    require(buffer.bytes() == initial.bytes && !buffer.backlog().samples && !buffer.backlog().bytes && !receipt.ready(), "delayed samples became readable, uncharged or acknowledged");
    auto other = sample("other", 0, "second");
    require(!buffer.offer({ &other, 1 }) && buffer.backlog().bytes == buffer.bytes() - initial.bytes, "a delayed delivery counted towards the ready batch");
    buffer.resume();
    require(buffer.backlog().since == initial.since && buffer.backlog().bytes == buffer.bytes(), "resuming a batch restarted its linger period");
    auto resumed = buffer.take(3);
    require(resumed.size() == 3 && resumed[0].sample.acquisitionId == "poll" && resumed[1].sample.acquisitionId == "push" && resumed[2].sample.acquisitionId == "other", "later samples overtook delayed deliveries");
    resumed[1].settle(true);
    buffer.release();
    require(!buffer.bytes() && (co_await accepted(receipt)), "delayed receipt or charge was lost");
    auto closing = sample("closing");
    const auto abandoned = buffer.submit({ &closing, 1 });
    auto last = buffer.take(1);
    buffer.defer(std::move(last.front()));
    buffer.release();
    buffer.close();
    require(!buffer.bytes() && abandoned.ready() && !(co_await accepted(abandoned)), "close did not reject a delayed sample");
}

ruvia::task<void> testIndependentRetirement() {
    const auto worker = ruvia::worker_ref::current();
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    service::infra::WakeLatch oldWake(worker), newWake(worker);
    Buffer old, next;
    old.open(oldWake, directory);
    next.open(newWake, directory);
    const std::string blocked = "busy";
    const std::string idle = "idle";
    require(old.claim(idle), "idle registration failed");
    auto unrelated = std::array{ sample("in-flight", 0, blocked), sample("queued", 0, blocked) };
    const auto receipt = old.submit(unrelated);
    auto first = old.take(1);
    ruvia::task_group waiting(worker);
    const auto move = [&](const std::string& id) -> ruvia::task<void> {
        co_await next.waitForTurn(id, {});
    };
    waiting.spawn(move(blocked));
    waiting.spawn(move(idle));
    std::vector<std::string> retired;
    const auto forget = [&](const std::string& id) {
        retired.push_back(id);
    };
    old.retireReady(forget);
    const bool independent = retired.size() == 1 && retired.front() == idle;
    first.front().settle(true);
    old.release();
    old.retireReady(forget);
    const bool blockedByQueue = retired.size() == 1;
    auto tail = old.take(1);
    tail.front().settle(true);
    old.release();
    old.retireReady(forget);
    co_await waiting.join();
    require(independent && blockedByQueue && retired.size() == 2 && retired.back() == blocked, "an unrelated queue, in-flight sample or earlier retirement blocked an idle device");
    require(next.claim(idle) && next.claim(blocked) && (co_await accepted(receipt)), "selective handoff lost an owner or its acknowledgement");
}

ruvia::task<void> testInterruptedHandoff() {
    const auto worker = ruvia::worker_ref::current();
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    service::infra::WakeLatch oldWake(worker), newWake(worker);
    const std::string device = "first";
    unsigned forgotten = 0;
    unsigned recovered = 0;
    Buffer old, next;
    old.open(oldWake, directory, {}, { .forget = [&](const std::string& id) {
                 forgotten += id == device;
             } });
    next.open(newWake, directory, {}, { .takeover = [&](const std::string& id) {
                  recovered += id == device;
              } });
    require(old.claim(device), "initial ownership failed");
    const auto cancel = [&](bool afterGrant) -> ruvia::task<void> {
        old.holdDeadline(device);
        ruvia::task_group waiting(worker);
        bool interrupted = false;
        const auto move = [&]() -> ruvia::task<void> {
            try {
                co_await next.waitForTurn(device, waiting.token());
            } catch (const std::runtime_error&) {
                interrupted = true;
            }
        };
        waiting.spawn(move());
        old.release();
        const bool held = !forgotten && !recovered && !next.claim(device);
        if (afterGrant) {
            old.finished(device, 0);
        }
        waiting.request_stop();
        co_await waiting.join();
        if (!afterGrant) {
            old.finished(device, 0);
        }
        require(held && interrupted && !next.backlog().samples, "a waiting session bypassed a held deadline or submitted after cancellation");
    };
    co_await cancel(false);
    require(!forgotten && !recovered && old.claim(device) && !next.claim(device), "cancellation discarded the original owner's timers or pending work");
    co_await cancel(true);
    require(forgotten == 1 && recovered == 1 && !old.claim(device) && next.claim(device), "disconnect after grant left the device without deadline recovery");
}

ruvia::task<void> testCompetingClaims() {
    const auto worker = ruvia::worker_ref::current();
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    service::infra::WakeLatch oldWake(worker), firstWake(worker), secondWake(worker);
    const std::string device = "first";
    std::vector<std::string> events;
    Buffer old, first, second;
    old.open(oldWake, directory, {}, { .forget = [&](const std::string&) {
                 events.emplace_back("released");
             } });
    first.open(firstWake, directory, {}, { .takeover = [&](const std::string&) {
                                              events.emplace_back("restored");
                                          },
                                           .forget = [&](const std::string&) {
                                               events.emplace_back("drained");
                                           } });
    second.open(secondWake, directory, {}, { .takeover = [&](const std::string&) {
                    events.emplace_back("final");
                } });
    auto input = sample("same");
    input.deduplicate = true;
    auto duplicate = input;
    const auto initial = old.submit({ &input, 1 });
    auto writing = old.take(1);
    old.defer(std::move(writing.front()));
    old.release();
    ruvia::task_group waiting(worker);
    const auto retry = [&]() -> ruvia::task<void> {
        co_await first.waitForTurn(device, {});
        events.emplace_back("duplicate");
        const auto receipt = first.submit({ &duplicate, 1 });
        auto batch = first.take(1);
        batch.front().settle(true);
        first.finished(device, 1);
        first.release();
        co_await receipt.wait();
    };
    waiting.spawn(retry());
    waiting.spawn(second.waitForTurn(device, {}));
    const bool deferred = events.empty() && !first.claim(device) && !second.claim(device);
    old.resume();
    auto ready = old.take(1);
    ready.front().settle(true);
    old.finished(device, 1);
    old.release();
    co_await waiting.join();
    require(deferred && (co_await accepted(initial)), "a pending policy change lost its old writer or receipt");
    require(events == std::vector<std::string>{ "released", "restored", "duplicate", "drained", "final" }, "contenders bypassed recovery or a duplicate first report delayed it");
    require(second.claim(device) && !first.claim(device) && !old.claim(device), "the last claimant was not the only writer");
}

void testInvalidation() {
    const auto worker = ruvia::worker_ref::current();
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    service::infra::WakeLatch wake(worker);
    std::vector<std::string> ids;
    std::size_t unrelated = 0;
    Buffer active, idle;
    active.open(wake, directory, {}, { .invalidate = [&](const std::string& id) {
                    ids.push_back(id);
                } });
    idle.open(wake, directory, {}, { .invalidate = [&](const std::string&) {
                  ++unrelated;
              } });
    require(active.claim("first") && active.claim("second"), "registration failed");
    directory->invalidate("absent,second");
    directory->invalidate({});
    require(ids == std::vector<std::string>{ "second", "" } && !unrelated, "device invalidation reached an idle worker or repeated the whole scope");
    active.close();
    require(idle.claim("second") && !unrelated, "a new registration inherited stale invalidations");
    directory->invalidate("second");
    require(unrelated == 1 && ids.size() == 2, "invalidation was not redirected to the new owner");
}

void testHandoff(ruvia::worker_pool& pool) {
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    const std::string device = "first";
    std::optional<ruvia::root_task<void>> next;
    const auto takeOver = [&]() -> ruvia::task<void> {
        service::infra::WakeLatch wake(ruvia::worker_ref::current());
        Buffer buffer;
        std::string reviewed;
        buffer.open(wake, directory, [&](const std::string& id) {
            reviewed = id;
        });
        buffer.review("offline");
        require(reviewed == "offline" && buffer.claim("offline"), "an unowned deadline was not handled locally");
        buffer.review(device);
        require(reviewed == "offline" && !buffer.claim(device), "a rule change took an active device away from its owner");
        co_await buffer.waitForTurn(device, {});
        require(buffer.claim(device) && reviewed == device, "handoff did not restore the deadline on the receiving Worker");
        auto after = sample("after");
        const auto confirmed = buffer.submit({ &after, 1 });
        auto received = buffer.take(1);
        require(received.size() == 1 && received.front().sample.acquisitionId == "after", "old samples crossed workers");
        received.front().settle(true);
        buffer.release();
        co_await confirmed.wait();
    };
    auto original = [&]() -> ruvia::task<void> {
        service::infra::WakeLatch wake(ruvia::worker_ref::current());
        Buffer buffer;
        unsigned reviews = 0;
        buffer.open(wake, directory, [&](const std::string& id) {
            reviews += id == device;
        });
        require(buffer.claim(device) && reviews == 1, "first connection did not initialize local deadlines");
        auto input = sample("before");
        const auto receipt = buffer.submit({ &input, 1 });
        require(co_await wake.wait({ .timeout_ = 1s }) == ruvia::wait_status::value, "first sample was not scheduled");
        auto batch = buffer.take(1);
        auto tail = sample("tail");
        require(buffer.offer({ &tail, 1 }) == 0, "old connection lost a queued sample");
        require(co_await wake.wait({ .timeout_ = 1s }) == ruvia::wait_status::value, "queued sample was not scheduled");
        next.emplace(pool.loop(1).submit(takeOver()).take_value());
        require(co_await wake.wait({ .timeout_ = 2s }) == ruvia::wait_status::value, "replacement did not notify the old worker");
        require(reviews == 2, "rule changes were not delivered to the previous owner before handoff");
        require(!buffer.claim(device), "retiring connection accepted another report");
        batch.front().settle(true);
        buffer.release();
        co_await receipt.wait();
        bool retired = false;
        const auto forget = [&](const std::string& id) {
            require(!retired && id == device, "wrong device retired or retired twice");
            retired = true;
        };
        buffer.retireReady(forget);
        require(!retired, "queued report overtaken by reconnect");
        auto other = sample("unrelated", 0, "second");
        require(buffer.offer({ &other, 1 }) == 0, "handoff stalled unrelated devices");
        auto last = buffer.take(1);
        buffer.retireReady(forget);
        require(!retired && last.front().sample.acquisitionId == "tail", "in-flight report overtaken by reconnect");
        last.front().settle(true);
        buffer.release();
        buffer.retireReady(forget);
        require(retired && buffer.backlog().samples == 1, "handoff waited for unrelated reports");
    };
    pool.loop(0).submit(original()).take_value().take_value();
    std::move(*next).take_value();
}

ruvia::task<void> run() {
    co_await testBudgets();
    co_await testInFlightPoll();
    co_await testReceipts();
    co_await testAbandonedDeliveries();
    co_await testClose();
    co_await testInterruptedWait();
    co_await testWake();
    co_await testDeferred();
    co_await testIndependentRetirement();
    co_await testInterruptedHandoff();
    co_await testCompetingClaims();
    testInvalidation();
}

} // namespace

int main() {
    try {
        ruvia::worker_pool pool({ .loop_count_ = 2 });
        pool.start();
        pool.loop(0).submit(run()).take_value().take_value();
        testHandoff(pool);
        pool.request_stop();
        pool.join();
        std::cout << "telemetry buffer tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "telemetry buffer test failed: " << error.what() << '\n';
        return 1;
    }
}
