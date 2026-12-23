#include <initializer_list>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/features/alert/alert.processor.h"
#include "service/middleware/live/live.collection.h"
#include "service/modules/alert/alert.types.h"

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void expectInvalidConditions(std::string_view raw, const char* message) {
    require(!ruvia::parse_json<service::alert::AlertConditions>(raw), message);
}

void requireRecordPage() {
    using service::middleware::LiveCollection;
    LiveCollection records(true);
    const std::string first = R"({"id":"b","detail":{"value":9007199254740993,"text":"[\"x\"]"}})";
    const std::string second = R"({"id":"a","detail":null})";
    const auto rows = [](const std::initializer_list<std::pair<std::string, std::string_view>> items) {
        std::vector<LiveCollection::Row> result;
        for (const auto& [id, json] : items) {
            result.push_back({ id, ruvia::json_value::parse(std::string(json)).value() });
        }
        return result;
    };
    const auto payload = records.assignPage(rows({ { "b", first }, { "a", second } }), 9223372036854775807LL, LiveCollection::Pagination{ 2, 2 });
    const auto envelope = ruvia::json_value::parse(payload).value();
    const auto page = envelope.get<ruvia::json_value>("data").take_value().value();
    const auto list = page.get<ruvia::json_value>("list").take_value().value();
    require(list.view() == "[" + first + "," + second + "]", "record page lost row order or JSON precision");
    require(page.get<std::int64_t>("totalPages").take_value() == 4611686018427387904LL, "record page count overflowed");
    require(records.answer({ "b" }, rows({ { "b", first } })).outcome == LiveCollection::Outcome::Unchanged, "unchanged record emitted a delta");
    const std::string changed = R"({"id":"a","value":9007199254740993})";
    const auto delta = records.answer({ "a" }, rows({ { "a", changed } }));
    require(delta.outcome == LiveCollection::Outcome::Delta && delta.payload.find(changed) != std::string::npos, "record delta lost JSON precision");
    require(records.answer({ "a" }, rows({ { "a", changed } })).outcome == LiveCollection::Outcome::Unchanged, "delivered delta was not cached");
    require(records.answer({ "a" }, {}).outcome == LiveCollection::Outcome::Snapshot, "removed record did not request a replacement page");

    const auto emptyPayload = records.assignPage({}, 3, LiveCollection::Pagination{ 4, 2 });
    const auto emptyEnvelope = ruvia::json_value::parse(emptyPayload).value();
    const auto emptyPage = emptyEnvelope.get<ruvia::json_value>("data").take_value().value();
    const auto emptyList = emptyPage.get<ruvia::json_value>("list").take_value().value();
    require(emptyList.view() == "[]" && emptyPage.get<std::int64_t>("total").take_value() == 3, "past-end page lost total");
    require(!records.contains("a") && !records.contains("b"), "empty page retained stale records");

    LiveCollection devices;
    const auto devicePayload = devices.assignPage(rows({ { "a", second } }), 1);
    const auto deviceEnvelope = ruvia::json_value::parse(devicePayload).value();
    const auto data = deviceEnvelope.get<ruvia::json_value>("data").take_value().value();
    require(data.get<std::int64_t>("total").take_value() == 1 && !data.get<std::int64_t>("page").take_value(), "unpaged list acquired pagination metadata");
}

void requireLocalConditions() {
    using service::alert::Conditions;
    using service::alert::PointValues;
    const Conditions precise(R"([{"type":"threshold","elementKey":"counter","operator":">","value":9007199254740992}])", true);
    require(precise.evaluate({ { "counter", "9007199254740993" } }, {}, 0, 0).matched, "integer threshold rounded to binary64");
    require(!precise.evaluate({ { "counter", "not numeric" } }, {}, 0, 0).matched, "bad input became numeric");
    const Conditions bit(R"([{"type":"threshold","elementKey":"mask","operator":"==","value":"1","bitIndex":62}])", true);
    require(bit.evaluate({ { "mask", "4611686018427387904" } }, {}, 0, 0).matched, "high bit lost");
    require(!bit.evaluate({ { "mask", "9223372036854775808" } }, {}, 0, 0).matched, "out-of-range integer accepted");
    const Conditions rise(R"([{"type":"rate_of_change","elementKey":"temperature","changeDirection":"rise","changeRate":"50"}])", true);
    const PointValues current{ { "temperature", "-5" } };
    require(rise.evaluate(current, { { "temperature", "-10" } }, 0, 0).matched, "negative baseline lost rate direction");
    require(!rise.evaluate(current, { { "temperature", "0" } }, 0, 0).matched, "zero rate denominator matched");
    require(!rise.evaluate(current, {}, 0, 0).matched, "missing rate baseline matched");
    require(rise.evaluate({ { "temperature", "0.3" } }, { { "temperature", "0.2" } }, 0, 0).matched, "decimal rate boundary rounded down");
    require(!rise.evaluate({ { "temperature", "0.29999999999999999999" } }, { { "temperature", "0.2" } }, 0, 0).matched, "decimal rate below boundary rounded up");
    const Conditions both(R"([{"type":"offline","duration":1},{"type":"offline","duration":"4"}])", true);
    const auto first = both.evaluate({}, {}, 100, 1100);
    require(!first.matched && first.offlineReached && first.nextOfflineAtMs == 4100, "later offline condition was not armed");
    const auto delayed = both.evaluate({}, {}, 4000, 4100);
    require(!delayed.offlineReached && delayed.nextOfflineAtMs == 5000, "new activity did not defer an old wake");
    const auto final = both.evaluate({}, {}, 4000, 8000);
    require(final.matched && final.nextOfflineAtMs == 0, "expired conditions retained a periodic wake");
    const Conditions either(R"([{"type":"threshold","elementKey":"alarm","operator":"==","value":true},{"type":"offline"}])", false);
    const auto matched = either.evaluate({ { "alarm", "true" } }, {}, 100, 200);
    require(matched.matched && matched.nextOfflineAtMs == 300100, "short-circuit dropped an offline boundary");
}

int main() {
    try {
        requireRecordPage();
        requireLocalConditions();
        const auto rule = ruvia::parse_json<service::alert::RuleInput>(R"({"name":"alarm","device_id":"00000000-0000-7000-8000-000000000001","conditions":[{"type":"offline"}],"remark":"note","silence_duration":19})").value();
        require(rule.get<"remark">().view() == "note", "alert remark was not preserved");
        require(rule.get<"silenceDuration">() == 19, "alert silence duration was not preserved");

        const auto mixed = ruvia::parse_json<service::alert::TemplateInput>(R"({
            "name":"alarm","applicable_protocols":["Modbus"],
            "conditions":[
                {"type":"threshold","elementKey":"temperature","operator":">","value":"12.5"},
                {"type":"offline","duration":300},
                {"type":"rate_of_change","elementKey":"flow","changeRate":"15","changeDirection":"rise"},
                {"elementKey":"a,]\"b","operator":"==","value":"quoted\\value","extra":{"nested":[{},[1,2]]},"type":"threshold"},
                {"type":"threshold","elementKey":"status","operator":"!=","value":false,"bitIndex":"62"},
                {"type":"threshold","elementKey":"counter","operator":">=","value":9007199254740993},
                {"type":"rate_of_change","elementKey":"count","changeRate":""},
                {"type":"offline","duration":"86400"}
            ]
        })")
                               .value();
        const auto encoded = ruvia::to_json(mixed.get<"conditions">());
        require(encoded.find(R"("extra")") == std::string::npos, "unvalidated condition fields were stored");
        const auto roundTrip = ruvia::parse_json<service::alert::AlertConditions>(encoded).value();
        require(roundTrip.size() == 8, "mixed condition list lost entries");
        require(roundTrip[0].get<service::alert::ThresholdCondition>().get<"value">().view() == R"("12.5")", "quoted threshold changed type");
        require(roundTrip[1].get<service::alert::OfflineCondition>().get<"duration">().value().view() == "300", "offline duration changed type");
        require(roundTrip[2].get<service::alert::RateOfChangeCondition>().get<"changeDirection">().value().view() == "rise", "rate direction changed");
        require(roundTrip[3].get<service::alert::ThresholdCondition>().get<"elementKey">().view() == "a,]\"b", "escaped element key changed");
        require(roundTrip[4].get<service::alert::ThresholdCondition>().get<"value">().is_boolean(), "boolean comparison changed type");
        require(roundTrip[5].get<service::alert::ThresholdCondition>().get<"value">().view() == "9007199254740993", "threshold lost precision");
        require(roundTrip[6].get<service::alert::RateOfChangeCondition>().get<"changeRate">().value().view() == R"("")", "empty rate did not retain zero-rate semantics");
        require(roundTrip[7].get<service::alert::OfflineCondition>().get<"duration">().value().view() == R"("86400")", "quoted duration changed type");

        require(!ruvia::parse_json<service::alert::TemplateInput>(R"({"name":"alarm","conditions":[ ]})"), "empty spaced array was accepted");
        require(!ruvia::parse_json<service::alert::RuleInput>(R"({"name":"alarm","device_id":"00000000-0000-7000-8000-000000000001","conditions":[]})"), "empty rule conditions were accepted");
        expectInvalidConditions(R"([{"type":"offline"},])", "trailing comma was accepted");
        expectInvalidConditions(R"([{"type":"offline"}] {})", "trailing JSON was accepted");
        expectInvalidConditions(R"({"type":"offline"})", "non-array conditions were accepted");
        expectInvalidConditions(
            R"([{"type":"threshold","elementKey":"temperature","operator":">","value":"abc"}])",
            "alert rule accepted a non-numeric threshold for a numeric operator"
        );
        expectInvalidConditions(
            R"([{"type":"rate_of_change","elementKey":"flow","changeRate":"abc"}])",
            "alert rule accepted a non-numeric rate-of-change threshold"
        );
        expectInvalidConditions(
            R"([{"type":"threshold","elementKey":"status","operator":"==","value":"1","bitIndex":"bad"}])",
            "alert rule accepted a malformed bitIndex"
        );
        expectInvalidConditions(R"([{"type":"threshold","operator":">","value":"1"}])", "alert rule accepted a condition without elementKey");
        expectInvalidConditions(R"([{"type":"offline","type":"threshold"}])", "duplicate discriminator was accepted");
        expectInvalidConditions(R"([{"type":"offline " }])", "noncanonical condition type was accepted");
        expectInvalidConditions(R"([{"type":"offline","duration":"00000000001"}])", "overlong duration was accepted");
        expectInvalidConditions(R"([{"type":"offline","duration":86401}])", "excessive offline duration was accepted");
        expectInvalidConditions(R"([{"type":"offline","duration":0}])", "zero offline duration was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":" a","operator":"==","value":1}])", "padded key was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":"a","operator":" >","value":1}])", "padded comparison was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":"a","operator":">","value":"1\t"}])", "padded threshold was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":"a","operator":"==","value":{}}])", "object threshold was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":"a","operator":"==","value":"a\u0000b"}])", "NUL in a JSONB value was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":"a","operator":"==","value":1,"bitIndex":"01"}])", "zero-padded bit index was accepted");
        expectInvalidConditions(R"([{"type":"threshold","elementKey":"a","operator":"==","value":1,"bitIndex":""}])", "empty bit index was accepted");
        expectInvalidConditions(R"([{"type":"rate_of_change","elementKey":"a","bitIndex":63}])", "out-of-range bit index was accepted");
        expectInvalidConditions(R"([{"type":"rate_of_change","elementKey":"a","changeDirection":"rise "}])", "padded direction was accepted");
        expectInvalidConditions(R"([{"type":"rate_of_change","elementKey":"a","changeRate":-1}])", "negative rate was accepted");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "alert runtime test failed: " << error.what() << '\n';
        return 1;
    }
}
