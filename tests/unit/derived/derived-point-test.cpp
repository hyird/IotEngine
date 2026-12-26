#include <array>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/derived/timer.processor.h"

using namespace service::derived;

void require(bool value, const char* reason) {
    if (!value) {
        throw std::runtime_error(reason);
    }
}

#include "tests/fixtures/telemetry/report.fixture.h"

namespace {
using Input = service::message::ParsedDeviceMessage;

Input sample(std::string id, std::int64_t at, std::string values, service::message::CalculationPlan plan) {
    Input input;
    input.acquisitionId = std::move(id);
    input.deviceId = "device";
    input.linkId = "link";
    input.modelId = "model";
    input.deviceCode = "code";
    input.protocol = "Modbus";
    input.connectionId = "gateway";
    input.sessionEpoch = 7;
    input.storagePolicy = "change";
    input.storageIntervalSeconds = 60;
    input.rawPayloads = { std::make_shared<const service::message::PacketBytes>(service::message::PacketBytes{ 1, 2 }) };
    input.observedAtMs = at;
    input.occurredAtMs = at + 100;
    input.report = test::report(values);
    input.plan = std::move(plan);
    return input;
}

ruvia::json_value output(const Input& input, std::string_view id) {
    return ruvia::json_value(input.report->get<"values">().at(id));
}

std::optional<double> number(const Input& input, std::string_view id) {
    const auto point = output(input, id);
    return point.get<double>("value").take_value();
}

std::string quality(const Input& input, std::string_view id) {
    const auto point = output(input, id);
    return point.get<std::string>("quality").take_value().value();
}

void testWorkerCheckpoint() {
    constexpr auto config = R"({"connection":{"password":"secret"},"registers":[{"id":"a","address":123}],"derivedPoints":[{"id":"avg","kind":"average","sourceAlias":"x","windowSeconds":2,"maxAgeSeconds":3,"custom":"secret","inputs":[{"alias":"x","pointId":"a","vendor":"secret"}]},{"id":"two","kind":"expression","expression":"v*2","inputs":[{"alias":"v","pointId":"avg"}],"maxAgeSeconds":3}]})";
    const auto plan = DerivedPointProcessor::project("device", config);
    require(plan && plan->configuration.find("secret") == std::string::npos && plan->configuration.find("registers") == std::string::npos, "the plan leaked device or vendor configuration");
    require(!DerivedPointProcessor::project("device", R"({"derivedPoints":[],"password":"secret"})"), "empty definitions generated a plan");
    Checkpoint checkpoint;
    require(!checkpoint.active() && checkpoint.encode() == "{}", "an unused checkpoint is not empty");
    auto first = sample("a", 1000, R"({"function_code":"read","values":{"a":{"value":12},"counter":{"value":18446744073709551615}}})", plan);
    require(!checkpoint.advance(first) && first.source == "push", "single-source output was not kept in its acquisition");
    const auto doubled = output(first, "two");
    require(doubled.get<double>("value").take_value() == 24 && doubled.get<std::int64_t>("sample_time_ms").take_value() == 1000, "same-frame expression lost its value or event time");
    require(ruvia::to_json(*first.report).find("18446744073709551615") != std::string::npos && ruvia::to_json(*first.report).find("\"function_code\":\"read\"") != std::string::npos && first.rawPayloads.size() == 1, "same-frame projection changed the raw observation");
    require(checkpoint.active() && checkpoint.deadline() == 3000, "first window deadline did not follow event time");
    auto next = sample("b", 2000, R"({"values":{"a":{"value":16}}})", plan);
    require(!checkpoint.advance(next) && number(next, "avg") == 14, "incremental average discarded the previous frame");
    const auto persisted = checkpoint.encode();
    auto heartbeat = sample("c", 3200, R"({"values":{}})", plan);
    heartbeat.protocol = "SL651";
    require(!checkpoint.advance(heartbeat) && persisted == checkpoint.encode(), "SL651 activity advanced a window");

    // 停报期间依次推进：窗口滑动、窗口为空、只移动截止时间，直到不再需要唤醒。
    const auto restore = [&persisted] {
        Checkpoint result;
        result.restore(persisted);
        return result;
    };
    auto restored = restore();
    require(restored.active() && restored.deadline() == 3000 && restored.encode() == persisted, "a restored checkpoint differs from the stored one");
    const auto slid = restored.expire();
    require(slid && number(*slid, "avg") == 16 && number(*slid, "two") == 32 && restored.deadline() == 4000, "restart lost samples or failed to propagate window expiration");
    require(slid->source == "derived" && slid->rawPayloads.empty() && !slid->plan && slid->observedAtMs == 3000 && slid->occurredAtMs == 3000, "a calculated sample carries raw data or the wrong time");
    require(slid->deviceId == "device" && slid->linkId == "link" && slid->modelId == "model" && slid->connectionId == "gateway" && slid->sessionEpoch == 7 && slid->storagePolicy == "change" && slid->storageIntervalSeconds == 60, "a calculated sample lost the routing or retention of its trigger");
    require(restore().expire()->acquisitionId == slid->acquisitionId, "retrying an expiry after a failed commit changed its identity");
    const auto empty = restored.expire();
    require(empty && !number(*empty, "avg") && quality(*empty, "avg") == "missing" && quality(*empty, "two") == "missing" && empty->acquisitionId != slid->acquisitionId, "an empty window kept its last value or reused an identity");
    int steps = 0;
    for (auto due = restored.deadline(); due && steps < 10; ++steps) {
        require(!restored.expire(), "a step without changes produced a sample");
        require(!restored.deadline() || *restored.deadline() > *due, "an expired deadline was not consumed");
        due = restored.deadline();
    }
    require(steps < 10, "a silent device keeps waking its window");
    auto resumed = sample("e", 9000, R"({"values":{"a":{"value":5}}})", plan);
    require(!restored.advance(resumed) && number(resumed, "two") == 10, "a window did not resume after the device was silent");

    auto changed = sample("d", 2300, R"({"values":{"a":{"value":40}}})", DerivedPointProcessor::project("device", std::string(config).replace(std::string_view(config).find("v*2"), 3, "v*3")));
    require(!checkpoint.advance(changed) && number(changed, "two") == 120, "a configuration change kept the previous window");
    auto cleared = sample("c", 2400, R"({"values":{"a":{"value":19}}})", {});
    require(!checkpoint.advance(cleared) && checkpoint.encode() == "{}" && !checkpoint.deadline(), "removing the last definition failed to retire a window");
}

void testCoarseObservations() {
    constexpr auto config = R"({"funcs":[{"funcCode":"32","dir":"UP","elements":[{"id":"a"}]}],"derivedPoints":[{"id":"avg","kind":"average","sourceAlias":"x","windowSeconds":10,"maxAgeSeconds":60,"inputs":[{"alias":"x","pointId":"a"}]},{"id":"two","kind":"expression","expression":"v*2","inputs":[{"alias":"v","pointId":"a"}],"maxAgeSeconds":60}]})";
    const auto plan = DerivedPointProcessor::project("device", config);
    Checkpoint checkpoint;
    auto first = sample("first", 60000, R"({"values":{"a":{"type":"BCD","value":"0008.00"}}})", plan);
    first.protocol = "SL651";
    require(!checkpoint.advance(first) && number(first, "two") == 16 && first.report->get<"values">().at("a").get<"value">()->view() == R"("0008.00")", "BCD calculation lost the original reading or its numeric value");
    Checkpoint restored;
    restored.restore(checkpoint.encode());
    auto next = sample("next", 60000, R"({"values":{"a":{"type":"BCD","value":"-0001.50"}}})", plan);
    next.protocol = "SL651";
    next.occurredAtMs += 1000;
    require(!restored.advance(next) && number(next, "two") == -3 && number(next, "avg") == 3.25 && restored.deadline() == 70000, "distinct observations in one minute did not share the event-time window");
    const auto expired = restored.expire();
    require(expired && !number(*expired, "avg") && quality(*expired, "avg") == "missing", "equal-time samples did not expire together");
    auto text = sample("label", 120000, R"({"values":{"a":{"type":"HEX","value":"0012"}}})", plan);
    text.protocol = "SL651";
    require(!restored.advance(text) && !number(text, "two"), "a non-BCD string became a decimal input");
    auto bad = sample("bad", 180000, R"({"values":{"a":{"type":"BCD","value":"12.30x"}}})", plan);
    bad.protocol = "SL651";
    require(!restored.advance(bad) && !number(bad, "two"), "a partial BCD number was accepted");

    // Edge 原文解码后的独立派生帧仍按观测分钟入历史，窗口则按各自的发报秒滑动。
    const auto edgePlan = DerivedPointProcessor::project("device", config, {}, "snapshot");
    auto early = sample("early", 60000, R"({"values":{"a":{"type":"BCD","value":"0004","sample_time_ms":115000}}})", edgePlan);
    auto late = sample("late", 60000, R"({"values":{"a":{"type":"BCD","value":"0008","sample_time_ms":119000}}})", edgePlan);
    early.protocol = late.protocol = "SL651";
    early.source = late.source = "edge";
    early.occurredAtMs = 115100;
    late.occurredAtMs = 121000;
    Checkpoint edge;
    const auto initial = edge.advance(early);
    require(initial && initial->observedAtMs == 60000 && number(*initial, "two") == 8 && edge.deadline() == 125000, "SL651 sending second was ahead of the calculation clock");
    const auto combined = edge.advance(late);
    require(combined && combined->observedAtMs == 60000 && number(*combined, "avg") == 6 && number(*combined, "two") == 16, "SL651 calculation lost a sample or changed the independent history timestamp");
    Checkpoint resumed;
    resumed.restore(edge.encode());
    const auto slid = resumed.expire();
    require(slid && slid->observedAtMs == 125000 && number(*slid, "avg") == 8 && resumed.deadline() == 129000, "restored SL651 samples expired at the minute instead of their sending seconds");

    auto ahead = sample("ahead", 60000, R"({"values":{"a":{"type":"BCD","value":"0004","sample_time_ms":119000}}})", plan);
    ahead.protocol = "SL651";
    ahead.occurredAtMs = 118000;
    Checkpoint skewed;
    require(!skewed.advance(ahead) && number(ahead, "two") == 8 && skewed.deadline() == 70000, "a future sending time displaced the observation minute");
}

void testWorkerMultiSource(std::string_view config, std::span<const std::string_view> sources) {
    const auto plan = DerivedPointProcessor::project("device", config, sources, "snapshot");
    require(plan != nullptr, "snapshot projection is empty");
    const auto observation = [&plan](std::string id, std::int64_t at, std::string values) {
        auto input = sample(std::move(id), at, std::move(values), plan);
        input.configurationDigest = "snapshot";
        input.source = "edge";
        return input;
    };
    auto raw = observation("a", 1000, R"({"values":{"register":{"value":12}}})");
    const auto wire = raw.report;
    Checkpoint checkpoint;
    const auto converted = checkpoint.advance(raw);
    require(converted && converted->source == "derived" && converted->modelId.empty() && raw.report == wire && converted->rawPayloads.empty() && !converted->plan, "multi-source results contaminated the raw frame or copied packet data");
    Checkpoint resumed;
    resumed.restore(checkpoint.encode());
    auto readback = sample("a1", 1500, R"({"function_code":"READBACK","values":{"switch":{"value":true}}})", {});
    readback.source = "edge";
    require(!resumed.advance(readback) && resumed.deadline() == checkpoint.deadline(), "command readback retired a pending acquisition deadline");
    auto io = observation("b", 2000, R"({"values":{"input":{"value":1}}})");
    auto retry = io;
    const auto combined = checkpoint.advance(io);
    const auto retried = resumed.advance(retry);
    require(combined && retried && combined->acquisitionId == retried->acquisitionId && combined->acquisitionId != converted->acquisitionId && ruvia::to_json(*combined->report) == ruvia::to_json(*retried->report), "retry changed the independent output identity or value");
    require(number(*combined, "combined") == 26 && checkpoint.deadline() == 6000, "cross-source input did not use the restored dependency");
    const auto due = checkpoint.expire();
    require(due && due->modelId.empty() && quality(*due, "combined") == "stale" && !number(*due, "combined"), "stale cross-source value remained live");
    require(checkpoint.deadline() == 7000 && !checkpoint.expire() && checkpoint.deadline() == 301000, "a no-output deadline was dispatched or did not advance");

    // 补传历史用独立窗口计算，结果同样只补历史。
    Checkpoint backfill;
    auto late = observation("h", 500, R"({"values":{"register":{"value":14}}})");
    late.historyOnly = true;
    const auto historical = backfill.advance(late);
    require(historical && historical->historyOnly && historical->observedAtMs == 500 && number(*historical, "converted") == 15, "a calculated backfill sample would update current values");
}

void testDeadlines() {
    using Ids = std::vector<std::string>;
    Deadlines deadlines;
    require(!deadlines.next() && deadlines.take(1000, 10).empty(), "an empty schedule is due");
    deadlines.schedule("a", 100);
    deadlines.schedule("b", 50);
    deadlines.schedule("c", 100);
    require(deadlines.next() == 50, "the earliest deadline is not next");
    deadlines.schedule("b", 200);
    deadlines.schedule("b", 200);
    require(deadlines.next() == 100 && deadlines.take(99, 10).empty(), "rescheduling kept the old deadline or a timer fired early");
    deadlines.schedule("a", std::nullopt);
    deadlines.schedule("unknown", std::nullopt);
    require(deadlines.take(100, 10) == Ids{ "c" }, "a cancelled device expired or a due one did not");
    deadlines.schedule("c", 150);
    deadlines.schedule("d", 120);
    require(deadlines.take(1000, 2) == Ids{ "d", "c" } && deadlines.next() == 200, "expiry exceeded its limit or left due order");
    require(deadlines.take(1000, 2) == Ids{ "b" } && !deadlines.next(), "a device expired twice or was lost");
    deadlines.schedule("b", 300);
    require(deadlines.next() == 300, "a taken device cannot be scheduled again");
}
} // namespace

int main() {
    try {
        using service::utils::Expression;
        testWorkerCheckpoint();
        testCoarseObservations();
        const auto configuration = ruvia::json_value::parse(R"json({"registers":[{"id":"00000000-0000-4000-8000-000000000001"}],"derivedPoints":[{"id":"00000000-0000-4000-8000-000000000002","name":"pressure","kind":"expression","valueType":"number","expression":"if(p > 100, p / 1000, p)","inputs":[{"alias":"p","pointId":"00000000-0000-4000-8000-000000000001"}],"unit":"kPa","unitMode":"conditional","unitRules":[{"condition":"p > 100","unit":"MPa"}],"maxAgeSeconds":10,"visible":true}],"pointVisibility":{"00000000-0000-4000-8000-000000000001":false}})json").value();
        require(orderDerivedPoints(configuration).size() == 1, "configuration must decode and validate");
        const auto structuralError = [](std::string_view json) -> std::optional<service::common::DerivedPointError> {
            const auto value = ruvia::json_value::parse(json).value();
            require(value.is_object(), "fixture JSON must parse");
            try {
                (void)orderDerivedPoints(value);
            } catch (const service::common::DerivedPointError& error) {
                return error;
            }
            return std::nullopt;
        };
        using Code = service::common::DerivedPointErrorCode;
        const auto cycle = structuralError(R"json({"derivedPoints":[{"id":"a","kind":"expression","inputs":[{"alias":"x","pointId":"b"}]},{"id":"b","kind":"expression","inputs":[{"alias":"y","pointId":"a"}]}]})json");
        require(cycle && cycle->code() == Code::cycle && cycle->pointId() == "a", "dependency cycle must report the revisited point");
        const auto unknown = structuralError(R"json({"registers":[{"id":"r"}],"derivedPoints":[{"id":"a","inputs":[{"alias":"x","pointId":"missing"}]}]})json");
        require(unknown && unknown->code() == Code::unknownInput && unknown->pointId() == "a", "unknown input must be typed");
        const auto downlink = structuralError(R"json({"funcs":[{"dir":"DOWN","elements":[{"id":"r"}]}],"derivedPoints":[{"id":"a","inputs":[{"alias":"x","pointId":"r"}]}]})json");
        require(downlink && downlink->code() == Code::unknownInput, "downlink elements are not inputs");
        const auto conflict = structuralError(R"json({"areas":[{"id":"a"}],"derivedPoints":[{"id":"a","inputs":[]}]})json");
        require(conflict && conflict->code() == Code::physicalIdConflict && conflict->pointId() == "a", "physical id conflict must be typed");
        const auto duplicate = structuralError(R"json({"derivedPoints":[{"id":"a"},{"id":"a"}]})json");
        require(duplicate && duplicate->code() == Code::duplicateId && duplicate->pointId() == "a", "duplicate id must be typed");
        const auto malformed = structuralError(R"json({"derivedPoints":[{"id":5}]})json");
        require(malformed && malformed->code() == Code::malformed && malformed->pointId().empty(), "malformed derived points must be typed");
        const auto mixedCatalog = ruvia::json_value::parse(R"({"registers":"vendor","points":[null,{"id":3},{"id":"p"}],"funcs":[{"dir":"DOWN","elements":[{"id":"reserved"}]},{"dir":"UP","elements":[{"id":"r"}]}],"derivedPoints":[{"id":"reserved","inputs":[{"pointId":"p"},{"pointId":"r"}]}]})").value();
        const auto mixedPoints = orderDerivedPoints(mixedCatalog);
        require(mixedPoints.size() == 1 && mixedPoints.front().id == "reserved", "unrelated protocol fields and unbound entries must not hide physical inputs");
        // 结构排序不做业务校验：字段取值由 protocol 写入时校验，这里只解码。
        const auto ordered = ruvia::json_value::parse(R"json({"points":[{"id":"p"}],"derivedPoints":[{"id":"b","kind":"sum","expression":"x","inputs":[{"alias":"x","pointId":"a"}]},{"id":"a","kind":"average","sourceAlias":"x","windowSeconds":5,"inputs":[{"alias":"x","pointId":"p"}]}]})json").value();
        const auto points = orderDerivedPoints(ordered);
        require(points.size() == 2 && points[0].id == "a" && points[1].id == "b" && points[1].kind == "sum", "dependencies must be ordered first without business validation");
        require(points[0].sourceAlias == "x" && points[0].windowSeconds == 5 && points[0].maxAgeSeconds == 300 && points[0].unitMode == "fixed" && points[0].visible, "decoded defaults changed");
        const auto deviceDerived = ruvia::json_value::parse(R"json({"derivedPoints":[{"id":"combined","kind":"expression","valueType":"number","expression":"if(io, m * 2, 0)","maxAgeSeconds":5,"inputs":[{"alias":"m","pointId":"converted"},{"alias":"io","pointId":"input"}]}]})json").value();
        const std::array sources{
            ruvia::json_value::parse(R"json({"registers":[{"id":"register"}],"derivedPoints":[{"id":"converted","kind":"expression","valueType":"number","expression":"x + 1","inputs":[{"alias":"x","pointId":"register"}]}]})json").value(),
            ruvia::json_value::parse(R"json({"points":[{"id":"input"}]})json").value(),
        };
        const auto combined = orderDerivedPoints(deviceDerived, sources);
        require(combined.size() == 2 && combined[0].id == "converted" && combined[1].id == "combined", "cross-source dependencies must be ordered before device calculations");
        const std::array<std::string_view, 2> sourceTexts{ sources[0].view(), sources[1].view() };
        testWorkerMultiSource(deviceDerived.view(), sourceTexts);
        testDeadlines();
        const std::array<std::string_view, 2> changedSources{ sources[0].view(), R"json({"points":[{"id":"input","name":"new"}]})json" };
        const auto original = DerivedPointProcessor::identity("device", deviceDerived.view(), sourceTexts, "snapshot");
        require(original == DerivedPointProcessor::identity("device", deviceDerived.view(), sourceTexts, "snapshot"), "calculation identity is not deterministic");
        require(original != DerivedPointProcessor::identity("device", deviceDerived.view(), changedSources, "snapshot") && original != DerivedPointProcessor::identity("device", deviceDerived.view(), sourceTexts, "other") && original != DerivedPointProcessor::identity("other", deviceDerived.view(), sourceTexts, "snapshot"), "changing the device, a source or its snapshot must isolate prior calculation state");
        Calculation crossSource(combined);
        State crossState;
        auto crossValues = crossSource.advance(crossState, { { "register", { 12, "", 1000, "good" } } }, 1000);
        require(!crossValues.at("combined").value && crossValues.at("combined").quality == "missing", "a missing IO source must not produce a derived value");
        crossValues = crossSource.advance(crossState, { { "input", { 1, "", 2000, "good" } } }, 2000);
        require(crossValues.at("combined").value == 26 && crossValues.at("combined").quality == "good", "IO input must recompute the value using the latest protocol input");
        crossValues = crossSource.advance(crossState, {}, 6000);
        require(!crossValues.at("combined").value && crossValues.at("combined").quality == "stale", "an expired protocol input must invalidate the cross-source value");
        crossValues = crossSource.advance(crossState, { { "register", { 14, "", 7000, "good" } } }, 7000);
        require(!crossValues.at("combined").value && crossValues.at("combined").quality == "stale", "a stale IO input must not be used after a protocol update");
        crossValues = crossSource.advance(crossState, { { "input", { 0, "", 7100, "good" } } }, 7100);
        require(crossValues.at("combined").value == 0 && crossValues.at("combined").quality == "good", "a new IO input must recover the cross-source value");
        const std::array conflictingSources{
            ruvia::json_value::parse(R"json({"registers":[{"id":"same"}]})json").value(),
            ruvia::json_value::parse(R"json({"points":[{"id":"same"}]})json").value(),
        };
        try {
            (void)orderDerivedPoints(deviceDerived, conflictingSources);
            throw std::runtime_error("ambiguous source point must be rejected");
        } catch (const service::common::DerivedPointError& error) {
            require(error.code() == Code::sourceIdConflict && error.pointId() == "same", "ambiguous source point must identify the duplicate");
        }
        const std::array caseConflictingSources{
            ruvia::json_value::parse(R"json({"registers":[{"id":"aaaaaaaa-0000-4000-8000-000000000001"}]})json").value(),
            ruvia::json_value::parse(R"json({"points":[{"id":"AAAAAAAA-0000-4000-8000-000000000001"}]})json").value(),
        };
        try {
            (void)orderDerivedPoints(ruvia::json_value::parse("{}").value(), caseConflictingSources);
            throw std::runtime_error("UUID case variants across sources must be rejected");
        } catch (const service::common::DerivedPointError& error) {
            require(error.code() == Code::sourceIdConflict, "UUID case variants must identify a source conflict");
        }
        const auto resolveX = [](std::string_view) {
            return 12.0;
        };
        require(Expression("if(x > 10, x * 2, 1 / 0)").evaluate(resolveX) == 24, "conditional must short circuit");
        require(Expression("2 + 3 * 4 == 14 && !false").evaluate({}) == 1, "precedence");
        bool failed = false;
        try {
            (void)Expression("1 / 0").evaluate({});
        } catch (const std::domain_error&) {
            failed = true;
        }
        require(failed, "division by zero must fail");
        service::common::DerivedPoint point;
        point.id = "derived";
        point.name = "压力";
        point.kind = "expression";
        point.valueType = "number";
        point.expression = "if(mode == 1, p / 1000, p)";
        point.inputs = { { "p", "pressure" }, { "mode", "mode" } };
        point.unitMode = "conditional";
        point.unit = "kPa";
        point.unitRules = { { "mode == 1", "MPa" } };
        point.maxAgeSeconds = 5;
        Calculation expression({ point });
        State state;
        auto values = expression.advance(state, { { "pressure", { 2500, "kPa", 1000, "good" } }, { "mode", { 0, "", 1000, "good" } } }, 1000);
        require(values.at("derived").value == 2500 && values.at("derived").unit == "kPa", "default unit");
        values = expression.advance(state, { { "mode", { 1, "", 2000, "good" } } }, 2000);
        require(values.at("derived").value == 2.5 && values.at("derived").unit == "MPa", "unit-only dependency must recompute value and unit atomically");
        require(ruvia::to_json(Calculation::pointValue(point, values.at("derived"))).find("\"unit\":\"MPa\"") != std::string::npos, "result must retain unit");
        require(expression.advance(state, { { "mode", { 0, "", 1000, "good" } } }, 2000).empty(), "late input must not regress result");
        values = expression.advance(state, {}, 6000);
        require(!values.at("derived").value && values.at("derived").unit.empty() && values.at("derived").quality == "stale", "stale unit must not be guessed");
        const ruvia::json_value stale(Calculation::pointValue(point, values.at("derived")));
        const auto staleValue = stale.get<ruvia::json_value>("value").take_value();
        const auto staleText = stale.get<std::string>("value_text").take_value();
        require(staleValue && staleValue->is_null() && staleText == "null", "stale results must retain null and its display text");
        point.kind = "average";
        point.sourceAlias = "p";
        point.windowSeconds = 10;
        point.maxAgeSeconds = 30;
        point.unitMode = "fixed";
        point.unitRules.clear();
        point.inputs = { { "p", "pressure" } };
        Calculation average({ point });
        State window;
        average.advance(window, { { "pressure", { 10, "kPa", 1000, "good" } } }, 1000);
        average.advance(window, { { "pressure", { 10, "kPa", 2000, "good" } } }, 2000);
        values = average.advance(window, { { "pressure", { 40, "kPa", 3000, "good" } } }, 3000);
        require(values.at("derived").value == 20, "unchanged samples still count in arithmetic mean");
        values = average.advance(window, {}, 11000);
        require(values.at("derived").value == 25, "window expires without new sample");
        values = average.advance(window, { { "pressure", { 2, "MPa", 12000, "good" } } }, 12000);
        require(values.at("derived").value == 2, "different source units must not mix in window");
        const auto restored = StateCodec::decode(StateCodec::encode(window));
        require(restored.windows.at("derived").samples == window.windows.at("derived").samples && restored.latest.at("derived").unit == "kPa", "state persistence retains window and unit");
        const auto legacyState = StateCodec::decode(R"({"latest":{"p":{"value":false,"quality":null,"unit":"V","sample_time_ms":"bad"},"q":{"value":null,"quality":"stale"}},"windows":{"derived":{"overflowUntil":50,"samples":[{"value":12,"sample_time_ms":10},{"value":null},{"value":true,"sample_time_ms":20}]}}})");
        const auto& legacyPoint = legacyState.latest.at("p");
        require(legacyPoint.value == 0 && legacyPoint.at == 0 && legacyPoint.quality == "good" && legacyPoint.unit == "V" && !legacyState.latest.at("q").value && legacyState.latest.at("q").quality == "stale", "legacy point fields must default independently");
        const auto& legacyWindow = legacyState.windows.at("derived");
        require(legacyWindow.overflowUntil == 50 && legacyWindow.samples.size() == 2 && legacyWindow.samples.front().first == 10 && legacyWindow.samples.back().first == 20 && legacyWindow.samples.back().second == 1, "legacy window samples must skip null values without losing time or overflow state");
        require(average.nextDeadline(window, 12000) == 22000, "next expiry must be event based");
        auto recovering = restored;
        recovering.windows.at("derived").overflowUntil = 13000;
        recovering.latest.at("derived").quality = "capacity_exceeded";
        recovering.latest.at("derived").value.reset();
        require(average.nextDeadline(recovering, 12000) == 13000, "window capacity recovery was deferred until the next retained sample expired");
        const auto recovered = average.advance(recovering, {}, 13000);
        require(recovered.at("derived").quality == "good" && recovered.at("derived").value == 2, "a full window failed to recover without another observation");
        for (const auto kind : { "minimum", "maximum" }) {
            point.kind = kind;
            Calculation extrema({ point });
            State samples;
            extrema.advance(samples, { { "pressure", { 10, "", 1000, "good" } } }, 1000);
            values = extrema.advance(samples, { { "pressure", { 40, "", 2000, "good" } } }, 2000);
            require(values.at("derived").value == (point.kind == "minimum" ? 10 : 40), "window extrema");
        }
        {
            service::common::DerivedPoint typed;
            typed.valueType = "number";
            typed.kind = "expression";
            typed.id = "typed";
            typed.expression = "x";
            typed.inputs = { { "x", "raw" } };
            const auto overflow = [&](std::string_view type, double value) {
                typed.dataType = type;
                try {
                    (void)convertDerivedOutput(typed, value);
                    return false;
                } catch (const std::domain_error& error) {
                    return std::string_view(error.what()) == "overflow";
                }
            };
            for (const auto& [type, bits] : std::array<std::pair<std::string_view, int>, 8>{ { { "INT8", 8 }, { "UINT8", 8 }, { "INT16", 16 }, { "UINT16", 16 }, { "INT32", 32 }, { "UINT32", 32 }, { "INT64", 64 }, { "UINT64", 64 } } }) {
                const bool unsignedType = type.starts_with("UINT");
                const double upper = std::ldexp(1.0, unsignedType ? bits : bits - 1);
                const double lower = unsignedType ? 0 : -upper;
                require(overflow(type, upper) && overflow(type, std::nextafter(lower, -std::numeric_limits<double>::infinity()) - 1), "integer bounds must reject without wrapping");
                typed.dataType = type;
                const auto scalar = convertDerivedOutput(typed, std::nextafter(upper, 0) - (bits < 64 ? 1 : 0));
                require(unsignedType ? std::holds_alternative<std::uint64_t>(scalar) : std::holds_alternative<std::int64_t>(scalar), "integer output must retain signedness");
            }
            typed.dataType = "INT16";
            require(std::get<std::int64_t>(convertDerivedOutput(typed, 1.5)) == 2 && std::get<std::int64_t>(convertDerivedOutput(typed, -1.5)) == -2, "half values round away from zero");
            typed.rounding = "truncate";
            require(std::get<std::int64_t>(convertDerivedOutput(typed, 1.9)) == 1 && std::get<std::int64_t>(convertDerivedOutput(typed, -1.9)) == -1, "truncate must round toward zero");
            typed.rounding.clear();
            require(overflow("INT16", 32767.5), "range checks must follow rounding");
            require(overflow("FLOAT32", std::numeric_limits<double>::max()) && overflow("FLOAT64", std::numeric_limits<double>::infinity()), "nonfinite conversions must overflow");
            typed.dataType = "FLOAT32";
            require(std::get<double>(convertDerivedOutput(typed, 0.1)) == static_cast<double>(0.1F), "FLOAT32 must quantize the actual value");
            require(overflow("FLOAT32", 0x1.ffffffp127) && overflow("FLOAT32", -0x1.ffffffp127), "FLOAT32 overflow midpoint must be rejected");
            typed.dataType = "FLOAT32";
            require(std::get<double>(convertDerivedOutput(typed, std::nextafter(0x1.ffffffp127, 0))) == 0x1.fffffep127, "FLOAT32 must round finite values below overflow midpoint to its maximum");
            typed.dataType = "UINT64";
            typed.expression = "18446744073709549568";
            service::common::DerivedPoint downstream = typed;
            downstream.id = "next";
            downstream.dataType = "FLOAT64";
            downstream.expression = "x";
            downstream.inputs = { { "x", "typed" } };
            State exact;
            const auto outputs = Calculation({ typed, downstream }).advance(exact, { { "raw", { 1, "", 1, "good" } } }, 1);
            const auto json = ruvia::to_json(Calculation::pointValue(typed, outputs.at("typed")));
            require(json.find("\"value\":18446744073709549568") != std::string::npos, "UINT64 JSON must be exact integer text");
            const auto restoredExact = StateCodec::decode(StateCodec::encode(exact));
            require(std::get<std::uint64_t>(*restoredExact.latest.at("typed").scalar) == 18446744073709549568ULL, "checkpoint must preserve uint64 beyond INT64_MAX");
            State boundary;
            constexpr auto maximum = (std::numeric_limits<std::uint64_t>::max)();
            boundary.latest["max"] = { static_cast<double>(maximum), "", 2, "good", maximum };
            boundary.latest["small"] = { 1, "", 3, "good", std::uint64_t{ 1 } };
            boundary.latest["boolean"] = { 0, "", 4, "good", false };
            boundary.latest["double"] = { 1, "", 5, "good", 1.0 };
            boundary.latest["missing"] = { std::nullopt, "", 6, "missing" };
            boundary.latest["signed"] = { -1, "", 7, "good", std::int64_t{ -1 } };
            const auto roundTrip = StateCodec::decode(StateCodec::encode(boundary));
            for (const auto& [key, expected] : boundary.latest) {
                require(roundTrip.latest.at(key).scalar == expected.scalar, "checkpoint changed the scalar type or precision");
            }
            typed.dataType = "INT16";
            typed.expression = "x / 2";
            downstream.inputs = { { "x", "typed" } };
            State chained;
            const auto chain = Calculation({ typed, downstream }).advance(chained, { { "raw", { 3, "", 1, "good" } } }, 1);
            require(chain.at("typed").value == 2 && chain.at("next").value == 2, "downstream must consume rounded output");
            typed.dataType = "INT8";
            State invalid;
            const auto invalidOutputs = Calculation({ typed, downstream }).advance(invalid, { { "raw", { 1000, "", 1, "good" } } }, 1);
            require(invalidOutputs.at("typed").quality == "overflow" && !invalidOutputs.at("typed").value && invalidOutputs.at("next").quality == "missing", "overflow must invalidate downstream input");
            typed.dataType = "UINT8";
            typed.rounding = "truncate";
            require(std::get<std::uint64_t>(convertDerivedOutput(typed, -0.9)) == 0, "unsigned range checks must follow truncation");
            typed.dataType = "BOOL";
            typed.rounding.clear();
            require(std::get<bool>(convertDerivedOutput(typed, -0.1)) && !std::get<bool>(convertDerivedOutput(typed, 0)), "BOOL must retain nonzero truth semantics");
            typed.dataType = "INT16";
            typed.kind = "average";
            typed.sourceAlias = "x";
            typed.windowSeconds = 10;
            State roundedWindow;
            const auto windowResult = Calculation({ typed }).advance(roundedWindow, { { "raw", { 1.5, "", 1, "good" } } }, 1);
            require(windowResult.at("typed").value == 2 && std::holds_alternative<std::int64_t>(*windowResult.at("typed").scalar), "window outputs must use the same typed conversion");
            typed.kind = "expression";
            typed.dataType = "FLOAT64";
            typed.expression = "1e308 * 2";
            State nonfinite;
            require(Calculation({ typed }).advance(nonfinite, { { "raw", { 1, "", 1, "good" } } }, 1).at("typed").quality == "overflow", "nonfinite expression result must retain overflow quality");
            typed.expression = "sqrt(-1)";
            State domain;
            require(Calculation({ typed }).advance(domain, { { "raw", { 1, "", 1, "good" } } }, 1).at("typed").quality == "invalid", "domain errors must remain invalid");
        }
        std::cout << "派生公式、窗口、条件单位和数据有效性检查通过\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
