#include "service/modules/protocol/expression/expression.service.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <functional>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/http/http.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/utils/expression.h"

namespace service::protocol {

service::common::Result<ExpressionTestResult> ProtocolExpressionService::testExpression(const ExpressionTestBody& body) {
    try {
        std::map<std::string, double, std::less<>> inputs;
        for (const auto& input : body.get<"inputs">()) {
            const std::string alias(input.get<"alias">().view());
            const double value = input.get<"value">();
            const utils::Expression variable(alias);
            if (variable.variables().size() != 1 || variable.variables().front() != alias ||
                !std::isfinite(value) || !inputs.emplace(alias, value).second) {
                throw std::invalid_argument("变量名无效、重复或测试值不是有限数值");
            }
        }
        const auto compile = [&](std::string_view text) {
            utils::Expression expression(text);
            for (const auto& alias : expression.variables()) {
                if (!inputs.contains(alias)) {
                    throw std::invalid_argument("未提供变量测试值：" + alias);
                }
            }
            return expression;
        };
        const auto expression = compile(body.get<"expression">().view());
        std::vector<utils::Expression> conditions;
        conditions.reserve(body.get<"unitRules">().size());
        for (const auto& rule : body.get<"unitRules">()) {
            conditions.push_back(compile(rule.get<"condition">().view()));
        }
        const auto resolve = [&](std::string_view alias) {
            return inputs.find(alias)->second;
        };
        const auto value = expression.evaluate(resolve);
        std::string unit(body.get<"unit">().view());
        std::int64_t matched{};
        for (std::size_t i = 0; i < conditions.size(); ++i) {
            if (conditions[i].evaluate(resolve) != 0) {
                unit = body.get<"unitRules">()[i].get<"unit">().view();
                matched = static_cast<std::int64_t>(i + 1);
                break;
            }
        }
        auto level = expression.requiredFunctionLevel();
        for (const auto& condition : conditions) {
            level = (std::max)(level, condition.requiredFunctionLevel());
        }
        ExpressionTestResult result;
        result.set<"value">(value).set<"unit">(unit).set<"matchedRule">(matched).set<"requiredFunctionLevel">(static_cast<std::int64_t>(level));
        return result;
    } catch (const std::invalid_argument& error) {
        return common::err(kInvalidConfigErrorCode, error.what(), 400);
    } catch (const std::domain_error& error) {
        return common::err(kInvalidConfigErrorCode, error.what(), 400);
    }
}

service::common::Result<ExpressionValidateResult> ProtocolExpressionService::validateExpression(const ExpressionValidateBody& body) {
    try {
        const utils::Expression expression(body.get<"expression">().view());
        const auto& variables = body.get<"variables">();
        for (const auto& alias : expression.variables()) {
            if (std::none_of(variables.begin(), variables.end(), [&](const auto& name) {
                    return name.view() == alias;
                })) {
                throw std::invalid_argument("未提供变量测试值：" + alias);
            }
        }
        ExpressionValidateResult result;
        result.set<"requiredFunctionLevel">(static_cast<std::int64_t>(expression.requiredFunctionLevel()));
        return result;
    } catch (const std::invalid_argument& error) {
        return common::err(kInvalidConfigErrorCode, error.what(), 400);
    } catch (const std::domain_error& error) {
        return common::err(kInvalidConfigErrorCode, error.what(), 400);
    }
}

} // namespace service::protocol
