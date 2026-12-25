#include <iostream>
#include <stdexcept>
#include <string>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/modules/protocol/expression/expression.service.h"

namespace {
void require(bool value, const char* reason) {
    if (!value) {
        throw std::runtime_error(reason);
    }
}

std::int64_t validate(std::string_view raw) {
    const auto body = ruvia::parse_json<service::protocol::ExpressionValidateBody>(raw).value();
    const auto result = service::protocol::ProtocolExpressionService::validateExpression(body);
    require(result.has_value(), "valid expression rejected");
    return result->get<"requiredFunctionLevel">();
}

std::int64_t testedLevel(std::string_view raw) {
    const auto body = ruvia::parse_json<service::protocol::ExpressionTestBody>(raw).value();
    const auto result = service::protocol::ProtocolExpressionService::testExpression(body);
    require(result.has_value(), "valid test expression rejected");
    return result->get<"requiredFunctionLevel">();
}

std::string rejection(std::string_view raw) {
    const auto body = ruvia::parse_json<service::protocol::ExpressionValidateBody>(raw).value();
    const auto result = service::protocol::ProtocolExpressionService::validateExpression(body);
    require(!result.has_value(), "invalid expression accepted");
    require(result.error().code == 16004 && result.error().status == 400, "expression rejection used the wrong error code");
    return result.error().message;
}
} // namespace

int main() {
    try {
        require(validate(R"json({"expression":"if(p > 100, p / 1000, q)","variables":["p","q","unused"]})json") == 1, "basic formula must need level 1");
        // 只编译不求值：除零等运行时错误不影响校验结果。
        require(validate(R"json({"expression":"p / 0","variables":["p"]})json") == 1, "division by zero must not be evaluated");
        require(validate(R"json({"expression":"round(scale(p, 4, 20, 0, 100), 2)","variables":["p"]})json") == 2, "extended formula must need level 2");
        require(validate(R"json({"expression":"ln(0)","variables":[]})json") == 2, "domain errors must not be evaluated during validation");
        require(testedLevel(R"json({"expression":"p * 2","inputs":[{"alias":"p","value":3}],"unit":"","unitRules":[{"condition":"bit(p, 0) == 1","unit":"odd"}]})json") == 2, "unit conditions must count toward the tested function level");
        require(testedLevel(R"json({"expression":"round(p)","inputs":[{"alias":"p","value":3}],"unit":"","unitRules":[]})json") == 1, "round(x) must stay level 1");
        require(!rejection(R"json({"expression":"p +","variables":["p"]})json").empty(), "syntax error message empty");
        require(!rejection(R"json({"expression":"pow(p)","variables":["p"]})json").empty(), "wrong arity accepted");
        require(rejection(R"({"expression":"p + unknown","variables":["p"]})") == "未提供变量测试值：unknown", "unbound variable message changed");
        std::cout << "protocol expression validation passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
