#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>
#include <ruvia/worker_pool.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/sample/sample.processor.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/infra/worker/wake.h"

#include "tests/fixtures/telemetry/report.fixture.h"

namespace {
using service::message::ParsedDeviceMessage;

constexpr std::string_view kDevice = "00000000-0000-7000-8000-000000000001";
constexpr std::string_view kBroken = "00000000-0000-7000-8000-000000000002";
constexpr std::string_view kMalformed = "00000000-0000-7000-8000-000000000003";

void require(bool value, std::string_view message) {
    if (!value) {
        throw std::runtime_error(std::string(message));
    }
}

ParsedDeviceMessage sample(std::string_view device, std::string id) {
    ParsedDeviceMessage result;
    result.acquisitionId = std::move(id);
    result.deviceId = device;
    result.protocol = "Modbus";
    result.observedAtMs = result.occurredAtMs = 1000;
    result.report = test::report(R"({"values":{"a":{"value":12}}})");
    return result;
}

service::collector::RuntimeSnapshot configured() {
    service::collector::RuntimeSnapshot snapshot;
    auto& broken = snapshot.devices.emplace_back();
    broken.id = kBroken;
    broken.calculationConfig = R"({"derivedPoints":[{"id":"x","kind":"expression","expression":"p","inputs":[{"alias":"p","pointId":"absent"}]}]})";
    auto& malformed = snapshot.devices.emplace_back();
    malformed.id = kMalformed;
    malformed.calculationConfig = R"({"derivedPoints":[{"id":5}]})";
    auto& device = snapshot.devices.emplace_back();
    device.id = kDevice;
    device.calculationConfig = R"({"registers":[{"id":"a"}],"derivedPoints":[{"id":"double","kind":"expression","valueType":"number","expression":"p * 2","inputs":[{"alias":"p","pointId":"a"}]}]})";
    return snapshot;
}

ruvia::task<void> run(ruvia::worker_ref worker) {
    service::infra::WakeLatch wake(worker);
    service::telemetry::Buffer buffer;
    buffer.open(wake, std::make_shared<service::telemetry::WriteDirectory>());
    service::collector::CollectorSampleProcessor samples(buffer);

    // 一台设备的派生配置无效，不影响其他设备，也不影响它自己的原始样本。
    auto snapshot = service::collector::makeRuntimeSnapshot(configured());
    auto poll = sample(kDevice, "poll");
    snapshot->bindPlan(poll);
    auto invalid = sample(kBroken, "invalid");
    snapshot->bindPlan(invalid);
    auto malformed = sample(kMalformed, "malformed");
    snapshot->bindPlan(malformed);
    // 已解析报文尚在等待交接时，原快照可被释放，不能换用下一版的计划。
    snapshot = service::collector::makeRuntimeSnapshot({});
    samples.offer({ &poll, 1 }, 7);
    samples.offer({ &invalid, 1 }, 7);
    samples.offer({ &malformed, 1 }, 7);
    auto plain = sample(kDevice, "plain");
    snapshot->bindPlan(plain);
    samples.offer({ &plain, 1 }, 8);
    auto push = sample(kDevice, "push");
    const auto receipt = samples.submit({ &push, 1 }, 8);
    {
        auto received = buffer.take(10);
        require(received.size() == 5 && received[0].sample.acquisitionId == "poll" && received[1].sample.acquisitionId == "invalid" && received[2].sample.acquisitionId == "malformed" && received[3].sample.acquisitionId == "plain" && received[4].sample.acquisitionId == "push", "samples did not reach their owner in order");
        auto& calculated = received[0].sample;
        service::derived::Checkpoint checkpoint;
        (void)checkpoint.advance(calculated);
        const auto& calculation = calculated.report->get<"values">().at("double");
        require(calculation.get<"value">()->get<double>() == 24, "a poll reached its owner without a usable calculation plan");
        for (const auto index : { 1, 2, 3 }) {
            const auto& raw = received[index].sample;
            require(!raw.plan && raw.report->get<"values">().at("a").get<"value">()->get<double>() == 12, "invalid or removed calculation affected the raw sample");
        }
        require(calculated.sessionEpoch == 7 && received.back().sample.sessionEpoch == 8, "a sample lost its session");
        require(!calculated.deduplicate && !received[0].awaited() && received.back().sample.deduplicate && received.back().awaited(), "polls and acknowledged reports were not distinguished");
        require(!receipt.ready(), "a report was acknowledged before its commit");
        received.back().settle(true);
    }
    buffer.release();
    co_await receipt.wait();

    buffer.close();
    auto dropped = sample(kDevice, "dropped");
    samples.offer({ &dropped, 1 }, 8);
    auto refused = sample(kDevice, "refused");
    bool rejected = false;
    try {
        co_await samples.submit({ &refused, 1 }, 8).wait();
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    require(rejected && buffer.backlog().samples == 0 && buffer.rejected() == 2, "a stopped buffer accepted or lost track of incoming samples");
}

} // namespace

int main() {
    try {
        ruvia::worker_pool pool({ .loop_count_ = 1 });
        pool.start();
        const auto loop = pool.loop(0);
        loop.submit(run(loop.worker())).take_value().take_value();
        pool.request_stop();
        pool.join();
        std::cout << "collector sample tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "collector sample test failed: " << error.what() << '\n';
        return 1;
    }
}
