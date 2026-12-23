#include <cstdint>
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

namespace {
using service::message::ParsedDeviceMessage;
using service::telemetry::Inbox;

constexpr std::string_view kDevice = "00000000-0000-7000-8000-000000000001";
constexpr std::string_view kBroken = "00000000-0000-7000-8000-000000000002";

void require(bool value, std::string_view message) {
    if (!value) {
        throw std::runtime_error(std::string(message));
    }
}

ParsedDeviceMessage sample(std::string_view device, std::string id) {
    ParsedDeviceMessage result;
    result.acquisitionId = id;
    result.messageId = std::move(id);
    result.deviceId = device;
    result.protocol = "Modbus";
    result.observedAtMs = result.occurredAtMs = 1000;
    result.valuesJson = R"({"values":{"a":{"value":12}}})";
    return result;
}

service::collector::RuntimeSnapshot configured() {
    service::collector::RuntimeSnapshot snapshot;
    auto& broken = snapshot.devices.emplace_back();
    broken.id = kBroken;
    broken.calculationConfig = R"({"derivedPoints":[{"id":"x","kind":"expression","expression":"p","inputs":[{"alias":"p","pointId":"absent"}]}]})";
    auto& device = snapshot.devices.emplace_back();
    device.id = kDevice;
    device.calculationConfig = R"({"registers":[{"id":"a"}],"derivedPoints":[{"id":"double","kind":"expression","valueType":"number","expression":"p * 2","inputs":[{"alias":"p","pointId":"a"}]}]})";
    return snapshot;
}

ruvia::task<void> run(ruvia::worker_ref worker) {
    const auto inbox = std::make_shared<Inbox>();
    service::infra::WakeLatch wake(worker);
    inbox->open(worker, wake);
    const service::telemetry::Router router({ inbox });
    service::collector::CollectorSampleProcessor samples(router, worker);

    // 一台设备的派生配置无效，不影响其他设备，也不影响它自己的原始样本。
    samples.reload(configured());
    auto poll = sample(kDevice, "poll");
    samples.offer(poll, 7);
    auto invalid = sample(kBroken, "invalid");
    samples.offer(invalid, 7);
    samples.reload({});
    auto plain = sample(kDevice, "plain");
    samples.offer(plain, 8);
    auto push = sample(kDevice, "push");
    const auto receipt = samples.submit(push, 8);
    {
        auto received = inbox->take(10);
        require(received.size() == 4 && received[0].sample.acquisitionId == "poll" && received[1].sample.acquisitionId == "invalid" && received[2].sample.acquisitionId == "plain" && received[3].sample.acquisitionId == "push", "samples did not reach their owner in order");
        auto& calculated = received[0].sample;
        service::derived::Checkpoint checkpoint;
        (void)checkpoint.advance(calculated);
        const auto report = ruvia::json_value::parse(calculated.valuesJson).value();
        const auto values = report.get<ruvia::json_value>("values").take_value().value();
        const auto calculation = values.get<ruvia::json_value>("double").take_value().value().clone();
        require(calculation.get<double>("value").take_value() == 24, "a poll reached its owner without a usable calculation plan");
        require(received[1].sample.derivedJson.empty() && received[2].sample.derivedJson.empty(), "an invalid or removed calculation plan was attached");
        require(calculated.sessionEpoch == 7 && received[3].sample.sessionEpoch == 8, "a sample lost its session");
        require(!calculated.deduplicate && !received[0].awaited() && received[3].sample.deduplicate && received[3].awaited(), "polls and acknowledged reports were not distinguished");
        require(!receipt.ready(), "a report was acknowledged before its commit");
        received[3].settle(true);
    }
    co_await receipt.wait();

    inbox->close();
    auto dropped = sample(kDevice, "dropped");
    samples.offer(dropped, 8);
    auto refused = sample(kDevice, "refused");
    bool rejected = false;
    try {
        co_await samples.submit(refused, 8).wait();
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    require(rejected && inbox->backlog().samples == 0, "a report was acknowledged after its owner stopped");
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
