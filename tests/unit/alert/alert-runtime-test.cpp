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

#include "tests/fixtures/database/database.fixture.h"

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

int main() {
    try {
        requireRecordPage();
        const auto sql = service::alert::AlertEvaluator::evaluationTailForTest();
        require(sql.find("^[0-9]{1,10}$") != std::string::npos, "offline duration must be guarded before casting");
        require(sql.find("^-?[0-9]+([.][0-9]+)?$") != std::string::npos, "numeric conditions must be guarded before casting");
        require(sql.find("^([0-9]|[1-5][0-9]|6[0-2])$") != std::string::npos, "bit index must be bounded before shifting");
        require(sql.find("int8shr") != std::string::npos, "bit conditions must use the parsed index");
        require(sql.find("CASE WHEN") != std::string::npos, "numeric casts must retain guarded CASE expressions");
        const auto refreshSql = test::compileDatabaseStatement([](auto& database) {
            return service::alert::metadata::detail::refreshQuery(database);
        },
                                                               ruvia::db_parameter_mode::literal);
        require(refreshSql.sql.find("^[0-9]{1,10}$") != std::string::npos, "metadata refresh must guard offline duration");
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
        expectInvalidConditions(R"([{"type":"offline","duration":"00000000001"}])", "duration outside the SQL guard was accepted");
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
