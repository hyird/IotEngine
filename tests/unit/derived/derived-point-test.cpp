#include <array>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string_view>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/derived/derived.processor.h"

using namespace service::derived;

void require(bool value, const char* reason) {
    if (!value) {
        throw std::runtime_error(reason);
    }
}

int main() {
    try {
        using service::utils::Expression;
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
        const auto prepared = DerivedPointProcessor::prepare("device", deviceDerived.view(), sourceTexts);
        require(prepared && prepared->calculation.definitions().size() == 2 && prepared->inputIds.contains("input"), "device calculation must prepare all source definitions");
        const std::array<std::string_view, 2> changedSources{ sources[0].view(), R"json({"points":[{"id":"input","name":"new"}]})json" };
        const auto changed = DerivedPointProcessor::prepare("device", deviceDerived.view(), changedSources);
        require(changed && changed->stateKey != prepared->stateKey, "changing a source must isolate prior calculation state");
        const auto historicalInput = [](std::string id, std::string values, std::int64_t at) {
            service::message::ParsedDeviceMessage value;
            value.messageId = value.acquisitionId = std::move(id);
            value.observedAtMs = at;
            value.occurredAtMs = 900000; // transport time must not expire historical inputs
            value.valuesJson = std::move(values);
            value.configurationDigest = "snapshot";
            return value;
        };
        std::vector<service::message::ParsedDeviceMessage> historical{
            historicalInput("a", R"({"values":{"register":{"value":12}}})", 1000),
            historicalInput("c", R"({"values":{"input":{"value":1}}})", 3000),
        };
        auto replayed = DerivedPointProcessor::replayHistory(*prepared, historical);
        require(replayed.back().observedAtMs == 3000 && replayed.back().valuesJson.find("\"value\":26") != std::string::npos, "historical calculation uses event time, not reception time");
        const auto stableId = replayed.back().messageId;
        historical.insert(historical.begin() + 1, historicalInput("b", R"({"values":{"register":{"value":14}}})", 2000));
        replayed = DerivedPointProcessor::replayHistory(*prepared, historical);
        require(replayed.back().messageId == stableId && replayed.back().valuesJson.find("\"value\":30") != std::string::npos, "late input must repair later chained cross-source results with stable identities");
        require(replayed.back().historyOnly, "historical recomputation cannot update current values or alerts");
        const auto repeatedHistory = DerivedPointProcessor::replayHistory(*prepared, historical);
        require(repeatedHistory.size() == replayed.size() && repeatedHistory.back().valuesJson == replayed.back().valuesJson, "history recomputation is independent of prior Redis state and process lifetime");
        State checkpointState;
        const std::vector<service::message::ParsedDeviceMessage> firstPage{ historical.front() };
        const auto firstHistory = DerivedPointProcessor::replayHistory(*prepared, firstPage, &checkpointState);
        auto persistedState = StateCodec::decode(StateCodec::encode(checkpointState));
        const std::vector<service::message::ParsedDeviceMessage> nextPage(historical.begin() + 1, historical.end());
        const auto incrementalHistory = DerivedPointProcessor::replayHistory(*prepared, nextPage, &persistedState, &firstPage.back());
        require(firstHistory.size() + incrementalHistory.size() == repeatedHistory.size() && incrementalHistory.back().valuesJson == repeatedHistory.back().valuesJson && incrementalHistory.back().messageId == repeatedHistory.back().messageId, "durable incremental calculation must match an ordered journal replay after restart");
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
        require(Calculation::pointJson(point, values.at("derived")).find("\"unit\":\"MPa\"") != std::string::npos, "result must retain unit");
        require(expression.advance(state, { { "mode", { 0, "", 1000, "good" } } }, 2000).empty(), "late input must not regress result");
        values = expression.advance(state, {}, 6000);
        require(!values.at("derived").value && values.at("derived").unit.empty() && values.at("derived").quality == "stale", "stale unit must not be guessed");
        const auto stale = Calculation::pointValue(point, values.at("derived"));
        const auto staleValue = stale.get<ruvia::json_value>("value").take_value();
        const auto staleText = stale.get<ruvia::model_string>("value_text").take_value();
        require(staleValue && staleValue->is_null() && staleText && staleText->view() == "null", "stale results must retain null and its display text");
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
            const auto json = Calculation::pointJson(typed, outputs.at("typed"));
            require(json.find("\"value\":18446744073709549568") != std::string::npos, "UINT64 JSON must be exact integer text");
            const auto restoredExact = StateCodec::decode(StateCodec::encode(exact));
            require(std::get<std::uint64_t>(*restoredExact.latest.at("typed").scalar) == 18446744073709549568ULL, "Redis state must preserve uint64 beyond INT64_MAX");
            State boundary;
            constexpr auto maximum = (std::numeric_limits<std::uint64_t>::max)();
            boundary.latest["max"] = { static_cast<double>(maximum), "", 2, "good", maximum };
            boundary.latest["small"] = { 1, "", 3, "good", std::uint64_t{ 1 } };
            boundary.latest["boolean"] = { 0, "", 4, "good", false };
            boundary.latest["double"] = { 1, "", 5, "good", 1.0 };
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
