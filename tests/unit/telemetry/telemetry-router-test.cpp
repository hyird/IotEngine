#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_pool.h>

#include "service/common/types/uuid.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"

namespace {
using service::infra::WakeLatch;
using service::message::ParsedDeviceMessage;
using service::telemetry::Delivery;
using service::telemetry::Inbox;
using service::telemetry::Receipt;
using service::telemetry::Router;

void require(bool value, std::string_view message) {
    if (!value) {
        throw std::runtime_error(std::string(message));
    }
}

ParsedDeviceMessage sample(std::string_view device, std::string id, std::size_t bytes = 0) {
    ParsedDeviceMessage result;
    result.deviceId = device;
    result.acquisitionId = std::move(id);
    if (bytes) {
        result.rawPayloads.push_back(std::make_shared<const service::message::PacketBytes>(bytes, 'x'));
    }
    return result;
}

// 一个来源 Worker 和两个归属 Worker。每个归属方的信箱与唤醒只在自己的 Worker 上操作。
class Fixture final {
  public:
    static constexpr std::size_t kOrigin = 0;

    Fixture() : pool_({ .loop_count_ = 3 }) {
        pool_.start();
        for (std::size_t owner = 0; owner < inboxes_.size(); ++owner) {
            inboxes_[owner] = std::make_shared<Inbox>();
            onOwner(owner, [&] {
                wakes_[owner].emplace(worker(owner + 1));
                inboxes_[owner]->open(worker(owner + 1), *wakes_[owner]);
            });
        }
        router.emplace(std::vector(inboxes_.begin(), inboxes_.end()));
        // 每个归属方各取一台设备。
        service::common::UuidV7State uuids;
        for (std::size_t owner = 0; owner < devices.size(); ++owner) {
            do {
                devices[owner] = service::infra::nextUuidV7(uuids);
            } while (router->ownerOf(devices[owner]) != owner);
        }
    }

    ~Fixture() {
        for (std::size_t owner = 0; owner < inboxes_.size(); ++owner) {
            onOwner(owner, [&] {
                inboxes_[owner]->close();
                wakes_[owner].reset();
            });
        }
        pool_.request_stop();
        pool_.join();
    }

    Fixture(const Fixture&) = delete;
    Fixture& operator=(const Fixture&) = delete;

    [[nodiscard]] ruvia::event_loop_ref loop(std::size_t index) const { return pool_.loop(index); }

    [[nodiscard]] ruvia::worker_ref worker(std::size_t index) const {
        const auto target = loop(index);
        return target.worker();
    }

    [[nodiscard]] Inbox& inbox(std::size_t owner) { return *inboxes_[owner]; }

    [[nodiscard]] WakeLatch& wake(std::size_t owner) { return *wakes_[owner]; }

    template <typename Operation>
    void on(std::size_t index, Operation operation) const {
        loop(index).submit(call(operation)).take_value().take_value();
    }

    template <typename Operation>
    void onOwner(std::size_t owner, Operation operation) const {
        on(owner + 1, std::move(operation));
    }

    [[nodiscard]] Receipt submit(std::span<ParsedDeviceMessage> samples) {
        Receipt receipt;
        on(kOrigin, [&] {
            receipt = router->submit(worker(kOrigin), samples);
        });
        return receipt;
    }

    [[nodiscard]] std::vector<Delivery> take(std::size_t owner, std::size_t limit = 1000) {
        std::vector<Delivery> result;
        onOwner(owner, [&] {
            result = inbox(owner).take(limit);
        });
        return result;
    }

    // 在来源 Worker 上开始等待；完成后取结果。
    [[nodiscard]] auto wait(const Receipt& receipt, ruvia::stop_token stop = {}) const {
        return loop(kOrigin).submit(accepted(receipt, worker(kOrigin), std::move(stop))).take_value();
    }

    [[nodiscard]] bool ready(const Receipt& receipt) const {
        bool result = false;
        on(kOrigin, [&] {
            result = receipt.ready();
        });
        return result;
    }

    std::optional<Router> router;
    std::array<std::string, 2> devices;

  private:
    template <typename Operation>
    static ruvia::task<void> call(Operation& operation) {
        operation();
        co_return;
    }

    static ruvia::task<bool> accepted(const Receipt& receipt, ruvia::worker_ref origin, ruvia::stop_token stop) {
        bool result = true;
        try {
            co_await receipt.wait(std::move(stop));
        } catch (const std::runtime_error&) {
            result = false;
        }
        require(origin.is_current(), "a receipt resumed outside its origin Worker");
        co_return result;
    }

    ruvia::worker_pool pool_;
    std::array<std::shared_ptr<Inbox>, 2> inboxes_;
    std::array<std::optional<WakeLatch>, 2> wakes_;
};

void testOwnership() {
    const auto owners = [](std::size_t count) {
        return Router(std::vector<std::shared_ptr<Inbox>>(count, std::make_shared<Inbox>()));
    };
    const auto first = owners(4);
    const auto second = owners(4);
    std::array<std::size_t, 4> counts{};
    service::common::UuidV7State uuids;
    for (int index = 0; index < 1000; ++index) {
        const auto id = service::infra::nextUuidV7(uuids);
        const auto owner = first.ownerOf(id);
        require(owner < counts.size() && owner == second.ownerOf(id), "device ownership is not a function of its ID");
        ++counts[owner];
    }
    for (const auto count : counts) {
        require(count > 150, "devices are not spread across the owners");
    }
    require(first.ownerOf("0197abcd-0000-7000-8000-00000000abcd") == first.ownerOf("0197ABCD-0000-7000-8000-00000000ABCD"), "UUID spelling changed the owner");
    bool rejected = false;
    try {
        (void)first.ownerOf("device");
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    require(rejected, "a malformed device ID was assigned an owner");
}

void testBudgets() {
    constexpr std::size_t size = 16U * 1024 * 1024;
    Fixture fixture;
    const auto& device = fixture.devices[0];
    auto& inbox = fixture.inbox(0);
    std::size_t polls = 0;
    auto poll = sample(device, "poll", size);
    while (polls < 100 && fixture.router->offer({ &poll, 1 }) == 0) {
        ++polls;
        poll = sample(device, "poll", size);
    }
    require(polls >= 3 && polls * size <= Inbox::kPollBytes, "the poll budget is not enforced in bytes");
    require(poll.acquisitionId == "poll" && poll.rawPayloads.front()->size() == size && inbox.rejected() == 1, "a rejected poll was consumed or not counted");
    auto small = sample(fixture.devices[1], "other");
    require(fixture.router->offer({ &small, 1 }) == 0, "one congested owner blocked another");

    // 轮询积压不占用推送的余量，推送也有自己的上限。
    std::vector<Receipt> receipts;
    auto push = sample(device, "push", size);
    while (receipts.size() < 100) {
        auto receipt = fixture.submit({ &push, 1 });
        if (!push.rawPayloads.empty()) {
            require(!fixture.wait(receipt).take_value(), "a push over the budget was accepted");
            break;
        }
        receipts.push_back(std::move(receipt));
        push = sample(device, "push", size);
    }
    require(!receipts.empty() && (polls + receipts.size()) * size <= Inbox::kCapacity, "the push budget is missing or shared with polls");
    require(push.acquisitionId == "push" && push.rawPayloads.front()->size() == size, "a rejected push was consumed");

    const auto held = inbox.bytes();
    std::size_t taken = 0;
    {
        auto deliveries = fixture.take(0);
        require(deliveries.size() == polls + receipts.size() && deliveries.front().sample.acquisitionId == "poll" && deliveries.back().sample.acquisitionId == "push", "samples were lost or reordered");
        for (auto& delivery : deliveries) {
            taken += delivery.bytes();
            delivery.settle(true);
        }
    }
    require(inbox.bytes() == held && taken == held && fixture.router->offer({ &poll, 1 }) != 0, "samples in progress released their budget early");
    fixture.onOwner(0, [&] {
        inbox.release();
    });
    require(inbox.bytes() == 0 && fixture.router->offer({ &poll, 1 }) == 0, "released budget was not available again");
}

void testInFlightPoll() {
    Fixture fixture;
    const auto& device = fixture.devices[0];
    auto& inbox = fixture.inbox(0);
    const auto defer = fixture.router->pollGate(device);
    require(!defer(), "an idle owner delayed the first poll");

    // 请求已发出，随后推送填到预留区边缘。再推一条会吃掉应答的空间。
    constexpr std::size_t size = 13U * 1024 * 1024;
    std::vector<Receipt> receipts;
    for (int index = 0; index < 8; ++index) {
        auto push = sample(device, std::to_string(index), size);
        receipts.push_back(fixture.submit({ &push, 1 }));
    }
    auto extra = sample(device, "extra", size);
    const auto refused = fixture.submit({ &extra, 1 });
    require(defer() && extra.acquisitionId == "extra" && !fixture.wait(refused).take_value(), "a push consumed the in-flight poll reserve");
    auto poll = sample(device, "reply", size);
    require(fixture.router->offer({ &poll, 1 }) == 0, "push traffic blocked the outstanding poll reply");
    auto over = sample(device, "over", size);
    require(fixture.router->offer({ &over, 1 }) != 0 && inbox.bytes() <= Inbox::kCapacity, "poll replies exceeded the shared inbox limit");

    auto pushes = fixture.take(0, receipts.size());
    require(pushes.size() == receipts.size() && fixture.router->offer({ &over, 1 }) != 0, "taking pushes released their budget before commit");
    fixture.onOwner(0, [&] {
        for (auto& delivery : pushes) {
            delivery.settle(true);
        }
        inbox.release();
    });
    for (const auto& receipt : receipts) {
        require(fixture.wait(receipt).take_value(), "an admitted push was rejected");
    }
    require(!defer() && fixture.router->offer({ &over, 1 }) == 0, "polling did not resume after committing the pushes");
    const auto replies = fixture.take(0);
    require(replies.size() == 2 && replies.front().sample.acquisitionId == "reply" && replies.back().sample.acquisitionId == "over", "reserved poll replies were lost or reordered");
    fixture.onOwner(0, [&] {
        inbox.release();
    });
    require(inbox.bytes() == 0 && inbox.rejected() == 3, "the mixed batch leaked capacity or miscounted rejections");
}

void testDrain() {
    using namespace std::chrono_literals;
    Fixture fixture;
    require(fixture.router->drain(0ms), "an idle router did not drain");
    auto poll = sample(fixture.devices[1], "poll");
    require(fixture.router->offer({ &poll, 1 }) == 0, "a poll was not accepted");
    require(!fixture.router->drain(20ms), "an uncommitted sample counted as drained");
    require(fixture.take(1).size() == 1, "the owner did not take the poll");
    require(!fixture.router->drain(20ms), "a sample still being committed counted as drained");
    fixture.onOwner(1, [&] {
        fixture.inbox(1).release();
    });
    require(fixture.router->drain(0ms), "a committed sample was still pending");
}

void testReceipts() {
    Fixture fixture;
    const auto& devices = fixture.devices;
    require(fixture.ready(fixture.submit({})) && fixture.wait({}).take_value(), "an empty submission did not complete at once");

    std::vector samples{ sample(devices[0], "1"), sample(devices[1], "2"), sample(devices[0], "3") };
    const auto receipt = fixture.submit(samples);
    auto waiting = fixture.wait(receipt);
    auto first = fixture.take(0);
    auto second = fixture.take(1);
    require(first.size() == 2 && second.size() == 1 && first[0].sample.acquisitionId == "1" && first[1].sample.acquisitionId == "3", "a submission was not split by owner in order");
    fixture.onOwner(0, [&] {
        first[0].settle(true);
        first[0].settle(true);
        first[1].settle(true);
    });
    require(!fixture.ready(receipt), "a receipt completed before every owner committed");
    fixture.onOwner(1, [&] {
        second[0].settle(true);
    });
    require(std::move(waiting).take_value() && fixture.ready(receipt) && fixture.wait(receipt).take_value(), "a committed receipt did not complete or cannot be read again");

    std::vector mixed{ sample(devices[0], "4"), sample(devices[1], "5") };
    const auto partial = fixture.submit(mixed);
    fixture.onOwner(0, [&] {
        fixture.inbox(0).take(1).front().settle(false);
    });
    require(!fixture.ready(partial), "a rejection completed the receipt while another sample was in progress");
    fixture.onOwner(1, [&] {
        fixture.inbox(1).take(1).front().settle(true);
    });
    require(!fixture.wait(partial).take_value(), "a partly rejected submission was acknowledged");
}

void testBatchAdmission() {
    Fixture fixture;
    const auto& devices = fixture.devices;
    auto& inbox = fixture.inbox(0);
    std::vector samples{ sample(devices[0], "a"), sample(devices[1], "b"), sample(devices[0], "c"), sample(devices[0], "d") };
    fixture.onOwner(0, [&] {
        inbox.close();
    });
    const auto receipt = fixture.submit(samples);
    auto accepted = fixture.take(1);
    require(accepted.size() == 1 && accepted.front().sample.acquisitionId == "b" && !fixture.ready(receipt), "a stopped owner stalled an independent submission or settled a pending receipt");
    require(inbox.rejected() == 3 && samples[0].acquisitionId == "a" && samples[2].acquisitionId == "c" && samples[3].acquisitionId == "d", "rejected tail was moved or miscounted");
    fixture.onOwner(1, [&] {
        accepted.front().settle(true);
    });
    require(!fixture.wait(receipt).take_value(), "rejected group was acknowledged");

    std::vector polls{ sample(devices[1], "oversize", 4096), sample(devices[1], "next"), sample(devices[1], "last") };
    require(fixture.router->offer(polls) == 0, "a batched poll was refused");
    fixture.onOwner(1, [&] {
        auto& target = fixture.inbox(1);
        target.release();
        const auto first = target.take(3, 2048);
        require(first.size() == 1 && first.front().sample.acquisitionId == "oversize" && target.backlog().samples == 2, "large head did not get its own transaction");
        target.release();
        const auto tail = target.take(3, 2048);
        require(tail.size() == 2 && tail.front().sample.acquisitionId == "next" && tail.back().sample.acquisitionId == "last", "byte cut reordered the rest of a batch");
        target.release();
    });
}

void testAbandonedDeliveries() {
    Fixture fixture;
    std::vector<Receipt> receipts;
    for (int index = 0; index < 3; ++index) {
        auto input = sample(fixture.devices[0], std::to_string(index));
        receipts.push_back(fixture.submit({ &input, 1 }));
    }
    auto deliveries = fixture.take(0);
    // 移动覆盖只影响被删除的一条。
    fixture.onOwner(0, [&] {
        deliveries.erase(deliveries.begin());
    });
    require(!fixture.wait(receipts[0]).take_value(), "a dropped sample was acknowledged");
    require(!fixture.ready(receipts[1]) && !fixture.ready(receipts[2]) && deliveries[0].sample.acquisitionId == "1", "moving a delivery settled it");
    fixture.onOwner(0, [&] {
        deliveries[0].settle(true);
        deliveries.clear();
    });
    require(fixture.wait(receipts[1]).take_value() && !fixture.wait(receipts[2]).take_value(), "destroying a batch changed a settled sample or acknowledged an unsettled one");
}

void testClose() {
    Fixture fixture;
    std::vector samples{ sample(fixture.devices[0], "1"), sample(fixture.devices[0], "2") };
    const auto receipt = fixture.submit(samples);
    auto waiting = fixture.wait(receipt);
    auto taken = fixture.take(0, 1);
    fixture.onOwner(0, [&] {
        fixture.inbox(0).close();
    });
    require(!fixture.ready(receipt), "closing the inbox settled a sample that is being committed");
    require(fixture.inbox(0).bytes() == taken.front().bytes(), "closing the inbox did not release just the queued samples");
    fixture.onOwner(0, [&] {
        taken.front().settle(true);
        fixture.inbox(0).release();
    });
    require(fixture.router->drain(std::chrono::milliseconds(0)), "a closed and settled inbox blocked shutdown");
    require(!std::move(waiting).take_value(), "closing the inbox acknowledged the remaining samples");
    auto poll = sample(fixture.devices[0], "3");
    auto push = sample(fixture.devices[0], "4");
    require(fixture.router->offer({ &poll, 1 }) != 0 && !fixture.wait(fixture.submit({ &push, 1 })).take_value(), "a closed inbox accepted a sample");
    require(poll.acquisitionId == "3" && push.acquisitionId == "4", "a closed inbox consumed a sample");
}

void testInterruptedWait() {
    Fixture fixture;
    auto input = sample(fixture.devices[0], "1");
    const auto receipt = fixture.submit({ &input, 1 });
    ruvia::stop_source stop;
    auto waiting = fixture.wait(receipt, stop.token());
    fixture.on(Fixture::kOrigin, [&] {
        stop.request_stop();
    });
    require(!std::move(waiting).take_value(), "stopping did not interrupt the wait");
    // 之后的结算不得触碰已结束的等待，回执仍可再次等待。
    auto deliveries = fixture.take(0);
    fixture.onOwner(0, [&] {
        deliveries.front().settle(true);
    });
    require(fixture.wait(receipt).take_value(), "an interrupted wait lost the commit result");
}

void testWake() {
    Fixture fixture;
    auto& inbox = fixture.inbox(0);
    const auto waitForWork = [](Inbox& source, WakeLatch& wake) -> ruvia::task<Inbox::Backlog> {
        (void)co_await wake.wait({ .timeout_ = std::chrono::seconds(10) });
        co_return source.backlog();
    };
    const auto offer = [&](std::string id) {
        auto input = sample(fixture.devices[0], std::move(id));
        require(fixture.router->offer({ &input, 1 }) == 0, "an idle owner rejected a poll");
    };
    const auto started = std::chrono::steady_clock::now();
    auto idle = fixture.loop(1).submit(waitForWork(inbox, fixture.wake(0))).take_value();
    offer("1");
    const auto first = std::move(idle).take_value();
    require(first.samples == 1 && first.since >= started, "the first poll did not start a gathering window");

    fixture.onOwner(0, [&] {
        inbox.demand(4);
    });
    auto gathering = fixture.loop(1).submit(waitForWork(inbox, fixture.wake(0))).take_value();
    offer("2");
    auto push = sample(fixture.devices[0], "3");
    const auto receipt = fixture.submit({ &push, 1 });
    offer("4");
    const auto full = std::move(gathering).take_value();
    require(full.samples == 4 && full.since == first.since, "a push interrupted the gathering window");
    require(fixture.take(0, 2).size() == 2, "a sample was lost");
    fixture.onOwner(0, [&] {
        const auto tail = inbox.backlog();
        require(tail.samples == 2 && tail.since == first.since, "a partial drain restarted the gathering window");
    });
    auto rest = fixture.take(0);
    require(rest.size() == 2 && rest.front().sample.acquisitionId == "3" && !fixture.ready(receipt), "a mixed batch reordered or acknowledged a push early");
    fixture.onOwner(0, [&] {
        rest.front().settle(true);
    });
    require(fixture.wait(receipt).take_value(), "a mixed batch lost its push receipt");

    const auto restart = std::chrono::steady_clock::now();
    auto next = fixture.loop(1).submit(waitForWork(inbox, fixture.wake(0))).take_value();
    auto fresh = sample(fixture.devices[0], "5");
    const auto pending = fixture.submit({ &fresh, 1 });
    const auto waiting = std::move(next).take_value();
    require(waiting.samples == 1 && waiting.since >= restart && !fixture.ready(pending), "an idle push did not start a new gathering window");
    require(std::chrono::steady_clock::now() - started < std::chrono::seconds(10), "an owner only woke by timeout");
}

ruvia::task<void> own(Inbox& inbox, WakeLatch& wake, std::size_t expected) {
    while (expected) {
        auto deliveries = inbox.take(7);
        if (deliveries.empty()) {
            (void)co_await wake.wait();
            continue;
        }
        for (auto& delivery : deliveries) {
            delivery.settle(true);
        }
        inbox.release();
        expected -= deliveries.size();
    }
}

ruvia::task<void> produce(const Router& router, ruvia::worker_ref worker, std::array<std::string, 2> devices, std::size_t rounds) {
    for (std::size_t round = 0; round < rounds; ++round) {
        std::vector samples{ sample(devices[0], std::to_string(round)), sample(devices[1], std::to_string(round)) };
        const auto receipt = router.submit(worker, samples);
        co_await receipt.wait();
    }
}

// 两个归属方并发结算同一回执，任何丢失的唤醒都会使测试超时。
void testConcurrentCommits() {
    constexpr std::size_t rounds = 200;
    constexpr std::size_t producers = 8;
    Fixture fixture;
    auto first = fixture.loop(1).submit(own(fixture.inbox(0), fixture.wake(0), rounds * producers)).take_value();
    auto second = fixture.loop(2).submit(own(fixture.inbox(1), fixture.wake(1), rounds * producers)).take_value();
    std::vector<decltype(first)> running;
    for (std::size_t index = 0; index < producers; ++index) {
        const auto loop = fixture.loop(index % 3);
        running.push_back(loop.submit(produce(*fixture.router, loop.worker(), fixture.devices, rounds)).take_value());
    }
    for (auto& producer : running) {
        std::move(producer).take_value();
    }
    std::move(first).take_value();
    std::move(second).take_value();
    require(fixture.inbox(0).bytes() == 0 && fixture.inbox(1).bytes() == 0 && fixture.inbox(0).rejected() == 0, "concurrent commits leaked their budget");
}

} // namespace

int main() {
    try {
        testOwnership();
        testBudgets();
        testInFlightPoll();
        testDrain();
        testReceipts();
        testBatchAdmission();
        testAbandonedDeliveries();
        testClose();
        testInterruptedWait();
        testWake();
        testConcurrentCommits();
        std::cout << "telemetry router tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "telemetry router test failed: " << error.what() << '\n';
        return 1;
    }
}
