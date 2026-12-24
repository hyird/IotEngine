#include <algorithm>
#include <cstdint>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/features/telemetry/state/state.processor.h"

#include "tests/fixtures/telemetry/frame.fixture.h"

namespace {
using service::telemetry::DeviceState;
using service::telemetry::FramePtr;
using service::telemetry::Retention;
using service::telemetry::SnapshotBatch;
namespace persistence = service::telemetry::persistence;

RUVIA_MODEL(Snapshot, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(latest, ruvia::model_array<persistence::SourceFrame>), RUVIA_REQUIRED_FIELD(anchors, ruvia::model_map<std::int64_t>), RUVIA_REQUIRED_FIELD(recent, persistence::ReplayWindow), RUVIA_REQUIRED_FIELD(last_report_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(online_until_ms, std::int64_t), RUVIA_REQUIRED_FIELD(derived, ruvia::json_value), RUVIA_OPTIONAL_FIELD(derived_due_ms, std::int64_t), RUVIA_OPTIONAL_FIELD(sync_sources, ruvia::json_value));

constexpr Retention kReport{ .everyReport = true, .onlineWindowMs = 300 };
constexpr Retention kChange{ .everyReport = false, .onlineWindowMs = 300 };

void require(bool value, std::string_view message) {
    if (!value) {
        throw std::runtime_error(std::string(message));
    }
}

std::string single(std::string_view value) {
    return R"({"values":{"a":{"value":)" + std::string(value) + "}}}";
}

struct Fixture final {
    test::Decoder decode;
    DeviceState state;

    bool observe(std::int64_t at, std::string values, const Retention& retention) {
        return state.observe(decode("id-" + std::to_string(at), at, std::move(values)), retention);
    }

    [[nodiscard]] std::string_view value(std::string_view id) const { return state.points.find(id)->second.value(); }
};

void testChangePolicy() {
    Fixture device;
    require(device.observe(1000, single("1"), kReport) && device.observe(2000, single("1"), kReport), "report policy dropped an unchanged report");
    // 切换策略后，之前的 report 样本就是比较基线。
    require(!device.observe(3000, single("1"), kChange), "a reported value was not the baseline of later changes");
    require(device.observe(4000, single("2"), kChange) && !device.observe(5000, single("2"), kChange), "change policy missed a change or repeated it");
    require(device.state.points.find("a")->second.frame->at == 5000, "a filtered report did not refresh the current value");

    // 按字面比较，不经浮点。
    std::string previous = "2";
    for (const auto* next : { "1", "1.0", "true", R"("true")", R"("1")", "9007199254740992", "9007199254740993", "null", "0", "false", R"("")" }) {
        const auto at = device.state.reported;
        require(device.observe(at + 1, single(next), kChange), "change was not detected: " + previous + " -> " + next);
        require(!device.observe(at + 2, single(next), kChange), "an unchanged literal was stored again: " + std::string(next));
        previous = next;
    }
}

void testWholeFrame() {
    Fixture device;
    (void)device.observe(1000, R"({"values":{"a":{"value":1},"b":{"value":2}}})", kChange);
    require(!device.observe(2000, R"({"values":{"b":{"value":2}}})", kChange), "a subset without changes was stored");
    require(device.observe(3000, R"({"values":{"a":{"value":1},"b":{"value":3}}})", kChange), "one changed point did not store its frame");
    require(device.observe(4000, R"({"values":{"a":{"value":1},"b":{"value":3},"c":{"value":null}}})", kChange), "a new point was not treated as a change");
    require(device.value("a") == "1" && device.value("b") == "3" && device.value("c") == "null", "partial reports lost earlier points");
}

void testInterval() {
    const auto every = [](bool report, std::int64_t seconds) {
        return Retention{ .everyReport = report, .intervalSeconds = seconds, .onlineWindowMs = 300 };
    };
    Fixture device;
    require(device.observe(100'000, single("1"), every(true, 0)) && device.observe(101'000, single("2"), every(true, 0)), "an unlimited interval filtered a report");
    require(!device.observe(110'999, single("3"), every(true, 10)), "enabling an interval forgot the last stored report");
    require(device.value("a") == "3", "an interval filtered the realtime value");
    require(device.observe(111'000, single("4"), every(true, 10)), "a report exactly one interval later was filtered");
    require(!device.observe(125'000, single("4"), every(false, 10)), "interval stored an unchanged value under the change policy");
    require(device.observe(126'000, single("5"), every(false, 10)), "an unchanged report moved the storage anchor");
    // 乱序样本既不能越过间隔，也不能让锚点倒退。
    require(!device.observe(90'000, single("6"), every(true, 10)), "a late report bypassed the interval");
    require(device.observe(115'000, single("6"), every(true, 0)) && !device.observe(135'999, single("7"), every(true, 10)), "a late stored report moved the anchor backwards");
}

void testStreams() {
    constexpr Retention hourly{ .everyReport = true, .intervalSeconds = 3600, .onlineWindowMs = 300 };
    test::Decoder decode;
    DeviceState state;
    const auto observe = [&](std::int64_t at, std::string_view model, std::string_view source) {
        auto input = test::sample("id", at, single("1"));
        input.modelId = model;
        input.source = source;
        return state.observe(decode(input), hourly);
    };
    constexpr std::string_view first = "00000000-0000-7000-8000-00000000000a";
    constexpr std::string_view second = "00000000-0000-7000-8000-00000000000b";
    require(observe(1000, first, "push") && observe(2000, second, "push") && observe(3000, {}, "push") && observe(4000, first, "derived"), "storage streams share one anchor");
    require(!observe(5000, first, "push") && !observe(5000, second, "push") && !observe(5000, {}, "push") && !observe(5000, second, "derived"), "a storage stream lost its anchor");
    require(observe(3'601'000, first, "push") && !observe(3'601'000, second, "push"), "an anchor followed another stream");
}

void testOrdering() {
    test::Decoder decode;
    const auto frame = [&decode](std::string id, std::int64_t at, std::int64_t received, std::string_view value) {
        auto input = test::sample(std::move(id), at, single(value));
        input.occurredAtMs = received;
        return decode(input);
    };
    const std::vector<FramePtr> frames{ frame("a", 2000, 2001, "1"), frame("b", 1000, 9000, "2"), frame("a", 2000, 2002, "3"), frame("b", 2000, 2002, "4") };
    DeviceState state;
    require(state.observe(frames[0], kReport) && state.observe(frames[1], kReport), "a late report was not kept as history");
    require(state.points.at("a").value() == "1" && state.reported == 2000 && state.until == 2300, "a late report replaced a newer value or the activity time");
    (void)state.observe(frames[2], kReport);
    require(state.points.at("a").value() == "3", "the later received of two simultaneous samples lost");
    (void)state.observe(frame("a", 2000, 2002, "9"), kReport);
    require(state.points.at("a").value() == "3", "a replay with the same key replaced the value");

    // 合并结果与到达顺序无关，重启重放才能得到同一状态。
    std::vector<std::size_t> order{ 0, 1, 2, 3 };
    do {
        DeviceState replay;
        for (const auto index : order) {
            (void)replay.observe(frames[index], kReport);
        }
        require(replay.points.at("a").value() == "4" && replay.reported == 2000 && replay.until == 2300 && replay.anchors.at("device") == 2000, "merging depends on arrival order");
    } while (std::ranges::next_permutation(order).found);
}

void testSimultaneousArrival() {
    // 重投的多条上报在同一毫秒到达，先后只能由到达顺序决定，与标识大小无关。
    Fixture device;
    std::vector<FramePtr> stored;
    for (const auto* value : { "3", "1", "2" }) {
        auto input = test::sample(value, 1000, single(value));
        device.state.sequence(input);
        stored.push_back(device.decode(input));
        (void)device.state.observe(stored.back(), kReport);
    }
    require(device.value("a") == "2" && device.state.reported == 1000, "the last of several reports in one millisecond lost");
    DeviceState replay;
    for (const auto& frame : { stored[1], stored[2], stored[0] }) {
        (void)replay.observe(frame, kReport);
    }
    require(replay.points.at("a").value() == "2", "the arrival order was not kept with the frames");
}

void testActivity() {
    Fixture device;
    (void)device.observe(1000, single("1"), kReport);
    require(!device.observe(2000, R"({"values":{}})", kReport), "a report without points was stored");
    require(device.state.reported == 2000 && device.state.until == 2300 && device.value("a") == "1" && device.state.anchors.at("device") == 1000, "activity changed values or anchors, or did not refresh the activity time");
    (void)device.observe(1500, R"({"values":{}})", kReport);
    require(device.state.reported == 2000, "late activity moved the activity time backwards");
    auto derived = test::sample("d", 5000, single("2"));
    derived.source = "derived";
    (void)device.state.observe(device.decode(derived), kReport);
    require(device.state.reported == 2000 && device.value("a") == "2", "a calculated sample refreshed the activity time or was not merged");

    constexpr auto max = (std::numeric_limits<std::int64_t>::max)();
    (void)device.observe(max - 10, single("3"), { .onlineWindowMs = 1000 });
    require(device.state.reported == max - 10 && device.state.until == max, "the online window overflowed");
}

void testDeduplication() {
    DeviceState state;
    const auto id = [](int index) {
        return ruvia::uuid{ "00000000-0000-7000-8000-00000000" + std::to_string(1000 + index) };
    };
    state.remember({ id(0) });
    require(!state.processed(ruvia::uuid{ "ffffffff-ffff-7000-8000-000000001000" }), "different acquisitions with a shared UUID suffix were merged");
    for (int index = 1; index <= 256; ++index) {
        state.remember({ id(index), 1000, 1000 + index });
    }
    require(!state.processed(id(0)), "the oldest acquisition survived window rollover");
    for (int index = 1; index <= 256; ++index) {
        require(state.processed(id(index)), "a recent acquisition was evicted out of order");
    }
}

void testSnapshotRoundTrip() {
    constexpr std::string_view id = "00000000-0000-7000-8000-000000000001";
    constexpr std::string_view second = "00000000-0000-7000-8000-000000000002";
    Fixture device;
    const auto original = test::sample("first-\"frame", 1000, R"({"values":{
        "wide":{"value":18446744073709551615},"replace":{"value":"old"},
        "stale":{"value":null,"derived":true,"quality":"stale"},"decimal":{"value":1.2300e+20},
        "nested":{"value":[1,{"k":"],\""}]},"flag":{"value":false}}})");
    (void)device.state.observe(device.decode(original), kReport);
    SnapshotBatch batch;
    batch.add(id, device.state, std::nullopt);

    auto update = test::sample("next", 1000, R"({"values":{"replace":{"value":"new"},"other":{"value":null}}})");
    device.state.sequence(update);
    (void)device.state.observe(device.decode(update), kReport);
    device.state.remember({ ruvia::uuid{ id } });
    device.state.remember({ ruvia::uuid{ second }, update.observedAtMs, update.occurredAtMs });
    batch.add(second, device.state, ruvia::json_value::parse(R"({"sync":1.50})").value());
    const auto rows = ruvia::parse_json<ruvia::model_array<Snapshot>>(batch.finish()).value();
    require(rows.size() == 2 && rows[0].get<"device_id">() == ruvia::uuid{ id } && rows[1].get<"device_id">() == ruvia::uuid{ second }, "snapshot batch mixed devices");
    const auto restore = [&device](std::string_view deviceId, const Snapshot& row) {
        DeviceState restored;
        for (const auto& source : row.get<"latest">()) {
            persistence::restoreSource(restored, deviceId, source, device.decode.layouts);
        }
        return restored;
    };
    const auto full = restore(id, rows[0]);
    require(full.points.at("replace").value() == R"("old")" && full.points.at("wide").value() == "18446744073709551615" && full.points.at("stale").quality() == "stale", "a later report changed a completed snapshot");
    const auto partial = restore(second, rows[1]);
    require(partial.points.size() == device.state.points.size(), "partial snapshot lost a point");
    for (const auto& [key, expected] : device.state.points) {
        const auto& actual = partial.points.at(key);
        require(actual.value() == expected.value() && actual.quality() == expected.quality() && actual.frame->id == expected.frame->id && actual.frame->receivedAt == expected.frame->receivedAt && actual.ordinal == expected.ordinal, "a partial snapshot changed the value, quality or source of " + key);
    }
    const auto& window = rows[1].get<"recent">();
    require(window.get<"received">() == 1001 && window.get<"at">() == 1000 && window.get<"after">() == 1000, "same-time replay cursor was confused with the deduplication cursor");
    const auto& ids = window.get<"ids">();
    require(ids && ids->size() == 1 && (*ids)[0] == ruvia::uuid{ id }, "snapshot did not retain the non-replayable prefix");
    const auto& sync = rows[1].get<"sync_sources">();
    require(sync && sync->view() == R"({"sync":1.50})", "snapshot changed a sync candidate");
}

void testSnapshotFrameLimit() {
    constexpr std::string_view id = "00000000-0000-7000-8000-000000000001";
    Fixture device;
    device.state.snapshotSaved(id, 1000);
    for (std::size_t index = 0; index < service::telemetry::kSnapshotFrameLimit; ++index) {
        require(!device.state.snapshotDue(1000), "high-rate device saved before its replay budget was used");
        auto input = test::sample(std::to_string(index), 1000, single("1"));
        device.state.sequence(input);
        (void)device.state.observe(device.decode(input), kReport);
    }
    require(device.state.snapshotDue(1000), "frames at the same timestamp escaped the replay limit");
    device.state.snapshotSaved(id, 1000);
    require(!device.state.snapshotDue(1000), "a committed snapshot did not reset its replay budget");
}

void testSnapshotSchedule() {
    using service::telemetry::kSnapshotIntervalMs;
    using service::telemetry::nextSnapshot;
    for (const std::string_view id : { "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000ff" }) {
        for (std::int64_t now = 1'700'000'000'000; now < 1'700'000'030'000; now += 777) {
            const auto next = nextSnapshot(id, now);
            require(next > now && next <= now + kSnapshotIntervalMs + 1000, "a snapshot is due immediately or later than its bound");
            require(nextSnapshot(id, next) == next + 30'000, "periodic snapshots drifted from the 30-second device phase");
        }
    }
}

} // namespace

int main() {
    try {
        testChangePolicy();
        testWholeFrame();
        testInterval();
        testStreams();
        testOrdering();
        testSimultaneousArrival();
        testActivity();
        testDeduplication();
        testSnapshotRoundTrip();
        testSnapshotFrameLimit();
        testSnapshotSchedule();
        std::cout << "telemetry state tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "telemetry state test failed: " << error.what() << '\n';
        return 1;
    }
}
