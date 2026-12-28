#include <cstdint>
#include <iostream>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/telemetry/frame.message.h"
#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/features/telemetry/frame/frame.processor.h"
#include "service/modules/device/history/history.service.h"

#include "tests/fixtures/telemetry/frame.fixture.h"

namespace {
namespace telemetry = service::telemetry;
namespace wire = service::message::telemetry;

void require(bool value, std::string_view message) {
    if (!value) {
        throw std::runtime_error(std::string(message));
    }
}

template <typename Operation>
bool fails(Operation&& operation) {
    try {
        operation();
    } catch (const std::exception&) {
        return true;
    }
    return false;
}

void testLatestPoints() {
    const auto point = [](std::string_view raw, std::string_view type) {
        auto frame = std::make_shared<wire::Frame>();
        frame->append(raw);
        wire::LatestPoint result;
        result.configuredType = type;
        result.reading = { std::move(frame), 0 };
        return result;
    };
    const auto shows = [](const wire::LatestPoint& value, std::string_view text, std::string_view json) {
        const auto shown = wire::latestPointText(value);
        const auto exported = wire::latestPointValue(value);
        return shown.view() == text && exported.view() == json;
    };
    require(shows(point("false", "BOOL"), "0", "0") && shows(point("true", "BOOL"), "1", "1"), "BOOL was not shown as 0/1");
    require(shows(point(R"("true")", "BOOL"), "1", R"("1")"), "textual BOOL was not shown as 0/1");
    require(shows(point(R"("f\u0061lse")", "BOOL"), "0", R"("0")"), "escaped textual BOOL was not decoded as a string");
    require(shows(point(R"("\u0031")", "BOOL"), "1", R"("\u0031")") && shows(point("1.00", "BOOL"), "1.00", "1.00"), "BOOL coercion rewrote a numeric token");
    require(shows(point("18446744073709551615", "UINT64"), "18446744073709551615", "18446744073709551615"), "open access changed numeric precision or type");
    require(shows(point(R"("0001")", "STRING"), "0001", R"("0001")"), "text was converted");
    require(shows(point(R"([1,true,{"n":42}])", "JSON"), R"([1,true,{"n":42}])", R"([1,true,{"n":42}])"), "compound point was converted");
    const wire::LatestPoint missing;
    const auto cleared = point("null", "BOOL");
    require(shows(missing, "-", "null") && shows(cleared, "-", "null"), "missing points must display '-' but produce JSON null externally");
}

void testLayoutIdentity() {
    test::Decoder decode;
    const auto base = test::sample("1", 1000, R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3"},"b":{"value":true}}})");
    const auto first = decode(base);
    require(ruvia::uuid::try_parse(first->layout->id).has_value(), "layout identity cannot be stored as a UUID");
    auto next = base;
    next.report = test::report(R"({"function_code":"3","values":{"a":{"value":"x","name":"流量","unit":"m3"},"b":{"value":null}}})");
    require(decode(next)->layout == first->layout, "a value change produced another layout");
    std::vector<telemetry::LayoutPtr> otherDevice;
    require(telemetry::decodeFrame(base, decode.layouts, otherDevice)->layout == first->layout, "devices with equal content do not share a layout");
    require(test::Decoder{}(base)->layout->id == first->layout->id, "layout identity depends on the Worker that saw it first");
    require(decode.layouts.find(first->layout->id) == first->layout && !decode.layouts.find("unknown"), "layout is not addressable by its identity");

    std::vector<service::message::ParsedDeviceMessage> variants;
    for (const auto* values : {
             R"({"function_code":"3","values":{"a":{"value":1,"name":"水位","unit":"m3"},"b":{"value":true}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"L"},"b":{"value":true}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3"}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3"},"b":{"value":true},"c":{"value":1}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3"},"c":{"value":true}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3","dataType":"UINT16"},"b":{"value":true}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3","visible":false},"b":{"value":true}}})",
             R"({"function_code":"3","values":{"a":{"value":1,"name":"流量","unit":"m3","type":"JPEG"},"b":{"value":true}}})",
             R"({"function_code":"4","values":{"a":{"value":1,"name":"流量","unit":"m3"},"b":{"value":true}}})" }) {
        variants.push_back(base);
        variants.back().report = test::report(values);
    }
    variants.push_back(base);
    variants.back().source = "derived";
    variants.push_back(base);
    variants.back().protocol = "S7";
    variants.push_back(base);
    variants.back().modelId = "00000000-0000-7000-8000-000000000002";

    // 同一设备交替上报全部变体，超过近期布局的保留数量后仍须命中各自的布局。
    std::set<std::string> ids{ first->layout->id };
    for (int round = 0; round < 2; ++round) {
        for (const auto& variant : variants) {
            const auto frame = decode(variant);
            ids.insert(frame->layout->id);
            require(frame->layout->id == test::Decoder{}(variant)->layout->id, "a recently used layout matched different content");
            require(frame->size() == frame->layout->points.size(), "frame and layout disagree on the point count");
        }
    }
    require(ids.size() == variants.size() + 1, "a configuration change reused the previous layout");
}

void testLayoutLifetime() {
    test::Decoder decode;
    const auto input = test::sample("1", 1000, R"({"values":{"a":{"value":42}}})");
    const auto active = decode(input);
    telemetry::HistoryBatch writing(decode.layouts);
    writing.require(active->layout);
    std::weak_ptr<const telemetry::FrameLayout> unused;
    std::string old;
    auto changing = input;
    for (unsigned i = 0; i < 4096; ++i) {
        changing.source = std::to_string(i);
        const auto frame = decode(changing);
        if (!i) {
            unused = frame->layout;
            old = frame->layout->id;
        }
    }
    require(unused.expired() && !decode.layouts.find(old), "unused layouts were kept indefinitely");
    require(decode.layouts.find(active->layout->id) == active->layout && decode(input)->layout == active->layout, "an in-flight frame lost its shared layout");
    writing.committed();
    telemetry::HistoryBatch later(decode.layouts);
    later.require(active->layout);
    require(!later.hasNewLayouts(), "eviction lost an in-flight layout commit");
    changing.source = "0";
    const auto recovered = decode(changing);
    require(recovered->layout->id == old && test::reading(recovered, "a").value() == "42", "an evicted layout changed identity or point order");
}

void testLiterals() {
    test::Decoder decode;
    const auto frame = decode("1", 1000, R"({"values":{
        "wide":{"value":18446744073709551615},"decimal":{"value":0.10000000149011612},"scale":{"value":1.0},
        "exponent":{"value":1.2300e+20},"code":{"value":"0012"},"flag":{"value":false},"nested":{"value":[1,{"k":"],"}]},"tail":{"value":-0}}})");
    for (const auto& [id, token] : { std::pair<std::string_view, std::string_view>{ "wide", "18446744073709551615" }, { "decimal", "0.10000000149011612" }, { "scale", "1.0" }, { "exponent", "1.2300e+20" }, { "code", R"("0012")" }, { "flag", "false" }, { "nested", R"([1,{"k":"],"}])" }, { "tail", "-0" } }) {
        const auto reading = test::reading(frame, id);
        require(reading && reading.value() == token && reading.quality() == "good", "a point value changed its literal or position: " + std::string(id));
    }
    require(frame->qualityMap().empty(), "ordinary values stored a redundant quality");

    const auto history = [&frame](std::string_view id) {
        const auto point = wire::framePoint(test::reading(frame, id));
        return std::pair(std::string(point.get<"value">()->view()), std::string(point.get<"value_type">().view()));
    };
    require(history("wide") == std::pair<std::string, std::string>{ "18446744073709551615", "number" } && history("flag") == std::pair<std::string, std::string>{ "0", "boolean" } && history("code") == std::pair<std::string, std::string>{ R"("0012")", "string" }, "history point changed its value or type");
}

void testQuality() {
    test::Decoder decode;
    const auto missing = decode("1", 1000, R"({"values":{"nil":{"value":null},"absent":{"unit":"C"},"set":{"value":0}}})");
    require(test::reading(missing, "nil").quality() == "missing" && test::reading(missing, "absent").quality() == "missing" && test::reading(missing, "absent").missing() && test::reading(missing, "set").quality() == "good", "an absent value was not reported as missing");
    const auto absent = wire::framePoint(test::reading(missing, "nil"));
    require(!absent.get<"value">(), "missing history point carries a value");

    auto image = test::sample("2", 1000, R"({"function_code":"36","values":{"image":{"dataType":"JPEG","value":"INVALID_JPEG"},"binary":{"dataType":"HEX","value":"INVALID_JPEG"}}})");
    image.protocol = "SL651";
    const auto edge = decode(image);
    const auto type = [](const telemetry::Reading& reading) {
        return wire::valueType(reading.point(), reading.value());
    };
    require(test::reading(edge, "image").quality() == "invalid" && type(test::reading(edge, "image")) == "media", "SL651 invalid image lost its quality");
    require(test::reading(edge, "binary").quality() == "good" && type(test::reading(edge, "binary")) == "string", "SL651 HEX value was treated as an image");
    const auto direct = decode("3", 1000, R"({"values":{"image":{"type":"JPEG","value":"INVALID_JPEG"}}})");
    require(test::reading(direct, "image").quality() == "invalid", "direct protocol invalid image lost its quality");

    const auto derived = decode("4", 1000, R"({"values":{"stale":{"value":null,"derived":true,"quality":"stale"},"claimed":{"value":1,"quality":"stale"}}})");
    require(test::reading(derived, "stale").quality() == "stale" && test::reading(derived, "claimed").quality() == "good", "calculated quality was lost or a collected point declared its own quality");
}

void testRejectedReports() {
    test::Decoder decode;
    for (const auto* values : { "", "[]", "{}", R"({"values":[]})", R"({"values":{"a":1}})", "{\"values\":{\"a\":{\"value\":\"\xFF\"}}}" }) {
        require(fails([&] {
                    (void)decode("1", 1000, values);
                }),
                "a malformed report became a frame");
    }
    const auto heartbeat = decode("1", 1000, R"({"function_code":"2F","values":{ }})");
    require(heartbeat->size() == 0 && heartbeat->valuesJson() == "[]", "a report without points produced readings");
}

void testRestore() {
    test::Decoder decode;
    const auto frame = decode("1", 1000, R"({"values":{"text":{"value":"a,\"]b"},"stale":{"value":null,"derived":true,"quality":"stale"},"wide":{"value":9007199254740993},"object":{"value":{"x":[1.50,null]}}}})");
    const auto restore = [&frame](std::string_view values, std::string_view quality) {
        wire::Frame result;
        result.layout = frame->layout;
        result.restore(values, quality);
        return result;
    };
    const auto restored = restore(frame->valuesJson(), ruvia::to_json(frame->qualityMap()));
    require(restored.size() == frame->size() && restored.valuesJson() == frame->valuesJson(), "stored readings did not round trip");
    for (std::uint32_t ordinal = 0; ordinal < frame->size(); ++ordinal) {
        require(restored.value(ordinal) == frame->value(ordinal) && restored.quality(ordinal) == frame->quality(ordinal), "stored reading changed its value or quality");
    }
    // jsonb 以自己的空白格式返回。
    const auto spaced = restore(R"(["a", null, 1, {"x": [1.50, null]}])", {});
    require(spaced.value(0) == R"("a")" && spaced.value(2) == "1" && spaced.quality(1) == "missing", "database formatting shifted the readings");
    for (const auto* values : { "[]", "[1,2,3]", "[1,2,3,4,5]", "[1,2,3,4] trailing" }) {
        require(fails([&] {
                    (void)restore(values, {});
                }),
                "readings that do not fit the layout were accepted");
    }
    wire::Frame empty;
    empty.layout = std::make_shared<wire::FrameLayout>();
    require(fails([&] {
                empty.restore("{}", {});
            }),
            "an object was accepted as a frame with no readings");
}

void testObservedTime() {
    using service::message::effectiveObservedAt;
    require(effectiveObservedAt(4'000, 1'000) == 1'000, "a device clock in the future poisoned telemetry ordering");
    require(effectiveObservedAt(900, 1'000) == 900, "a valid device time was replaced by the receive time");
    require(effectiveObservedAt(0, 1'000) == 1'000, "a missing device time was not replaced by the receive time");
}

void testHistoryTimeBoundsAndPacketHex() {
    using service::device::DeviceHistoryService;

    const auto whole = DeviceHistoryService::tryParseUtcBound("2026-02-01T00:13:00Z");
    const auto micros = DeviceHistoryService::tryParseUtcBound("2026-02-01T00:13:00.123001Z");
    const auto offset = DeviceHistoryService::tryParseUtcBound("2026-02-01T08:13:00.123001+08:00");
    require(whole.has_value() && micros.has_value() && offset.has_value(), "standard RFC 3339 timestamps were not parsed");
    require(*micros == *offset, "timezone offset timestamp did not normalize to identical UTC microseconds");
    require((*micros - *whole).count() == 123'001, "subsecond precision was lost");

    for (const std::string_view fallback : {
             std::string_view{ "0000-01-01T00:00:00Z" },
             std::string_view{ "2026-02-01T00:13:00.1234567Z" },
             std::string_view{ "2026-02-01T00:13:00.Z" },
             std::string_view{ "2026-02-01 00:13:00" },
             std::string_view{ "2026-02-01" },
             std::string_view{ "bad" },
         }) {
        require(!DeviceHistoryService::tryParseUtcBound(fallback).has_value(), "edge or invalid timestamp bypassed PostgreSQL fallback: " + std::string(fallback));
    }

    require(!DeviceHistoryService::encodeRawPacketsHexJson("{}").has_value(), "empty bytea[] did not fall back to shared/legacy packets");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"({"\\x01030aFf"})") == std::optional<std::string>{ R"(["01030AFF"])" }, "single bytea packet hex mismatch");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"({"\\x"})") == std::optional<std::string>{ R"([""])" }, "empty bytea element mismatch");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"({"\\xfe","\\x000a"})") == std::optional<std::string>{ R"(["FE","000A"])" }, "multi-part bytea packet hex mismatch");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"([2:3]={"\\x01","\\xab"})") == std::optional<std::string>{ R"(["01","AB"])" }, "custom array bounds bytea hex mismatch");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"({{"\\x01"},{"\\x02"}})") == std::optional<std::string>{ R"(["01","02"])" }, "nested bytea array flatten mismatch");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"({"\\x0a",NULL})") == std::optional<std::string>{ R"(["0A",null])" }, "NULL bytea element mismatch");
    require(DeviceHistoryService::encodeRawPacketsHexJson(R"({"\\001\\377\\\\A"})") == std::optional<std::string>{ R"(["01FF5C41"])" }, "escape-format bytea hex mismatch");
    for (const std::string_view malformed : { std::string_view{ "" }, std::string_view{ "[2:3]" }, std::string_view{ R"({"\\x0"})" } }) {
        require(fails([&] {
                    (void)DeviceHistoryService::encodeRawPacketsHexJson(malformed);
                }),
                "malformed bytea[] literal was accepted");
    }
}

} // namespace

int main() {
    try {
        testLatestPoints();
        testLayoutIdentity();
        testLayoutLifetime();
        testLiterals();
        testQuality();
        testRejectedReports();
        testRestore();
        testObservedTime();
        testHistoryTimeBoundsAndPacketHex();
        std::cout << "telemetry frame tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "telemetry frame test failed: " << error.what() << '\n';
        return 1;
    }
}
