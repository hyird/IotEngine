#include <iostream>
#include <stdexcept>
#include <string>

#include "service/features/alert/alert.processor.h"
#include "service/middleware/live/live.collection.h"
#include "service/modules/alert/alert.types.h"

#include "tests/fixtures/database/database.fixture.h"

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void validateInput(std::string_view raw) {
    const auto conditions = ruvia::json_value::parse(raw);
    service::alert::alertRequest::validateConditions(conditions.value());
}

void expectInvalidConditions(std::string_view raw, const char* message) {
    bool rejected = false;
    try {
        validateInput(raw);
    } catch (const std::exception&) {
        rejected = true;
    }
    require(rejected, message);
}

void requireRecordPage() {
    using service::middleware::LiveCollection;
    LiveCollection records(true);
    const std::string first = R"({"id":"b","detail":{"value":9007199254740993,"text":"[\"x\"]"}})";
    const std::string second = R"({"id":"a","detail":null})";
    const auto payload = records.assignPage({ { "b", first }, { "a", second } }, 9223372036854775807LL, LiveCollection::Pagination{ 2, 2 });
    const auto envelope = ruvia::json_value::parse(payload).value();
    const auto page = envelope.get<ruvia::json_value>("data").take_value().value();
    const auto list = page.get<ruvia::json_value>("list").take_value().value();
    require(list.view() == "[" + first + "," + second + "]", "record page lost row order or JSON precision");
    require(page.get<std::int64_t>("totalPages").take_value() == 4611686018427387904LL, "record page count overflowed");
    require(records.answer({ "b" }, { { "b", first } }).outcome == LiveCollection::Outcome::Unchanged, "unchanged record emitted a delta");
    require(records.answer({ "a" }, {}).outcome == LiveCollection::Outcome::Snapshot, "removed record did not request a replacement page");

    const auto emptyPayload = records.assignPage({}, 3, LiveCollection::Pagination{ 4, 2 });
    const auto emptyEnvelope = ruvia::json_value::parse(emptyPayload).value();
    const auto emptyPage = emptyEnvelope.get<ruvia::json_value>("data").take_value().value();
    const auto emptyList = emptyPage.get<ruvia::json_value>("list").take_value().value();
    require(emptyList.view() == "[]" && emptyPage.get<std::int64_t>("total").take_value() == 3, "past-end page lost total");
    require(!records.contains("a") && !records.contains("b"), "empty page retained stale records");

    LiveCollection devices;
    const auto devicePayload = devices.assignPage({ { "a", second } }, 1);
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

        validateInput(
            R"([{"type":"threshold","elementKey":"temperature","operator":">","value":"12.5"}])"
        );
        validateInput(
            R"([{"type":"offline","duration":300}])"
        );
        validateInput(
            R"([{"type":"rate_of_change","elementKey":"flow","changeRate":"15","changeDirection":"rise"}])"
        );
        validateInput(
            R"([{"type":"threshold","elementKey":"a,]\"b","operator":"==","value":"quoted\\value","extra":{"nested":[{},[1,2]]}},{"type":"offline","duration":60}])"
        );
        expectInvalidConditions("[ ]", "empty spaced array was accepted");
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
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "alert runtime test failed: " << error.what() << '\n';
        return 1;
    }
}
